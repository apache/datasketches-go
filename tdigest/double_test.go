/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package tdigest

import (
	"cmp"
	"math"
	"math/rand"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/apache/datasketches-go/internal/quantiles"
)

func TestNewDouble(t *testing.T) {
	t.Run("Default K", func(t *testing.T) {
		sketch, err := NewDouble(DefaultK)
		assert.NoError(t, err)
		assert.NotNil(t, sketch)
		assert.Equal(t, uint16(DefaultK), sketch.K())
		assert.True(t, sketch.IsEmpty())
	})

	t.Run("Custom K", func(t *testing.T) {
		sketch, err := NewDouble(100)
		assert.NoError(t, err)
		assert.NotNil(t, sketch)
		assert.Equal(t, uint16(100), sketch.K())
	})

	t.Run("Minimum Valid K", func(t *testing.T) {
		sketch, err := NewDouble(10)
		assert.NoError(t, err)
		assert.NotNil(t, sketch)
		assert.Equal(t, uint16(10), sketch.K())
	})

	t.Run("Small K With Fudge", func(t *testing.T) {
		sketch, err := NewDouble(20)
		assert.NoError(t, err)
		assert.NotNil(t, sketch)
		assert.Equal(t, uint16(20), sketch.K())
	})

	t.Run("Invalid K Too Small", func(t *testing.T) {
		_, err := NewDouble(9)
		assert.ErrorIs(t, err, ErrInvalidK)
	})

	t.Run("Invalid K Zero", func(t *testing.T) {
		_, err := NewDouble(0)
		assert.ErrorIs(t, err, ErrInvalidK)
	})
}

func TestDouble_Update(t *testing.T) {
	t.Run("Single Value", func(t *testing.T) {
		sketch, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		err = sketch.Update(1.0)
		assert.NoError(t, err)
		assert.False(t, sketch.IsEmpty())
		assert.Equal(t, uint64(1), sketch.TotalWeight())
	})

	t.Run("Multiple Values", func(t *testing.T) {
		sketch, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		for i := 0; i < 100; i++ {
			err = sketch.Update(float64(i))
			assert.NoError(t, err)
		}
		assert.Equal(t, uint64(100), sketch.TotalWeight())
	})

	t.Run("NaN Returns Error", func(t *testing.T) {
		sketch, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		err = sketch.Update(math.NaN())
		assert.ErrorIs(t, err, ErrNaN)
		assert.True(t, sketch.IsEmpty())
		assert.Equal(t, uint64(0), sketch.TotalWeight())
	})

	t.Run("Positive Infinity Returns Error", func(t *testing.T) {
		sketch, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		err = sketch.Update(math.Inf(1))
		assert.ErrorIs(t, err, ErrInfinity)
		assert.True(t, sketch.IsEmpty())
		assert.Equal(t, uint64(0), sketch.TotalWeight())
	})

	t.Run("Negative Infinity Returns Error", func(t *testing.T) {
		sketch, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		err = sketch.Update(math.Inf(-1))
		assert.ErrorIs(t, err, ErrInfinity)
		assert.True(t, sketch.IsEmpty())
		assert.Equal(t, uint64(0), sketch.TotalWeight())
	})

	t.Run("Triggers Compression", func(t *testing.T) {
		sketch, err := NewDouble(10)
		assert.NoError(t, err)

		// Add enough values to trigger compression
		for i := 0; i < 500; i++ {
			err = sketch.Update(float64(i))
			assert.NoError(t, err)
		}
		assert.Equal(t, uint64(500), sketch.TotalWeight())
	})

	t.Run("Min Max Tracking", func(t *testing.T) {
		sketch, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		err = sketch.Update(5.0)
		assert.NoError(t, err)
		err = sketch.Update(1.0)
		assert.NoError(t, err)
		err = sketch.Update(10.0)
		assert.NoError(t, err)

		minVal, err := sketch.MinValue()
		assert.NoError(t, err)
		assert.Equal(t, 1.0, minVal)

		maxVal, err := sketch.MaxValue()
		assert.NoError(t, err)
		assert.Equal(t, 10.0, maxVal)
	})
}

func TestDouble_Merge(t *testing.T) {
	t.Run("Merge Empty Into Non-Empty", func(t *testing.T) {
		sk1, err := NewDouble(DefaultK)
		assert.NoError(t, err)
		sk2, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		for i := 0; i < 50; i++ {
			err = sk1.Update(float64(i))
			assert.NoError(t, err)
		}

		err = sk1.Merge(sk2)
		assert.NoError(t, err)
		assert.Equal(t, uint64(50), sk1.TotalWeight())

		minVal, err := sk1.MinValue()
		assert.NoError(t, err)
		assert.Equal(t, 0.0, minVal)
		maxVal, err := sk1.MaxValue()
		assert.NoError(t, err)
		assert.Equal(t, 49.0, maxVal)
	})

	t.Run("Merge Non-Empty Into Empty", func(t *testing.T) {
		sk1, err := NewDouble(DefaultK)
		assert.NoError(t, err)
		sk2, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		for i := 0; i < 50; i++ {
			err = sk2.Update(float64(i))
			assert.NoError(t, err)
		}

		err = sk1.Merge(sk2)
		assert.NoError(t, err)
		assert.Equal(t, uint64(50), sk1.TotalWeight())
	})

	t.Run("Merge Two Empty", func(t *testing.T) {
		sk1, err := NewDouble(DefaultK)
		assert.NoError(t, err)
		sk2, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		err = sk1.Merge(sk2)
		assert.NoError(t, err)
		assert.True(t, sk1.IsEmpty())
	})

	t.Run("Merge Small", func(t *testing.T) {
		sk1, err := NewDouble(10)
		assert.NoError(t, err)
		err = sk1.Update(1.0)
		assert.NoError(t, err)
		err = sk1.Update(2.0)
		assert.NoError(t, err)

		sk2, err := NewDouble(10)
		assert.NoError(t, err)
		err = sk2.Update(2.0)
		assert.NoError(t, err)
		err = sk2.Update(3.0)
		assert.NoError(t, err)

		err = sk1.Merge(sk2)
		assert.NoError(t, err)

		minVal, err := sk1.MinValue()
		assert.NoError(t, err)
		assert.Equal(t, 1.0, minVal)

		maxVal, err := sk1.MaxValue()
		assert.NoError(t, err)
		assert.Equal(t, 3.0, maxVal)

		assert.Equal(t, uint64(4), sk1.TotalWeight())

		rank, err := sk1.Rank(0.99)
		assert.NoError(t, err)
		assert.Equal(t, float64(0), rank)

		rank, err = sk1.Rank(1)
		assert.NoError(t, err)
		assert.Equal(t, 0.125, rank)

		rank, err = sk1.Rank(2)
		assert.NoError(t, err)
		assert.Equal(t, 0.5, rank)

		rank, err = sk1.Rank(3)
		assert.NoError(t, err)
		assert.Equal(t, 0.875, rank)

		rank, err = sk1.Rank(3.01)
		assert.NoError(t, err)
		assert.Equal(t, 1.0, rank)
	})

	t.Run("Merge preserves deserialized min max with weighted tails", func(t *testing.T) {
		other, err := newDoubleFromInternalStates(false, DefaultK, -1, 21,
			[]doublePrecisionCentroid{{mean: 0, weight: 4}, {mean: 10, weight: 4}, {mean: 20, weight: 4}},
			12, nil)
		assert.NoError(t, err)

		empty, err := NewDouble(DefaultK)
		assert.NoError(t, err)
		assert.NoError(t, empty.Merge(other))
		minVal, err := empty.MinValue()
		assert.NoError(t, err)
		assert.Equal(t, -1.0, minVal)
		maxVal, err := empty.MaxValue()
		assert.NoError(t, err)
		assert.Equal(t, 21.0, maxVal)

		left, err := newDoubleFromInternalStates(false, DefaultK, 5, 15,
			[]doublePrecisionCentroid{{mean: 6, weight: 4}, {mean: 10, weight: 4}, {mean: 14, weight: 4}},
			12, nil)
		assert.NoError(t, err)
		assert.NoError(t, left.Merge(other))
		minVal, err = left.MinValue()
		assert.NoError(t, err)
		assert.Equal(t, -1.0, minVal)
		maxVal, err = left.MaxValue()
		assert.NoError(t, err)
		assert.Equal(t, 21.0, maxVal)
	})

	t.Run("Merge Large", func(t *testing.T) {
		sk1, err := NewDouble(DefaultK)
		assert.NoError(t, err)
		sk2, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		n := 10000
		for i := 0; i < n/2; i++ {
			err = sk1.Update(float64(i))
			assert.NoError(t, err)
			err = sk2.Update(float64(n)/2.0 + float64(i))
			assert.NoError(t, err)
		}

		err = sk1.Merge(sk2)
		assert.NoError(t, err)

		assert.Equal(t, uint64(n), sk1.TotalWeight())

		minVal, err := sk1.MinValue()
		assert.NoError(t, err)
		assert.Equal(t, float64(0), minVal)

		maxVal, err := sk1.MaxValue()
		assert.NoError(t, err)
		assert.Equal(t, float64(n-1), maxVal)

		rank, err := sk1.Rank(0)
		assert.NoError(t, err)
		assert.InDelta(t, 0, rank, 0.0001)

		rank, err = sk1.Rank(float64(n) / 4.0)
		assert.NoError(t, err)
		assert.InDelta(t, 0.25, rank, 0.0001)

		rank, err = sk1.Rank(float64(n) / 2.0)
		assert.NoError(t, err)
		assert.InDelta(t, 0.5, rank, 0.0001)

		rank, err = sk1.Rank(float64(n*3) / 4.0)
		assert.NoError(t, err)
		assert.InDelta(t, 0.75, rank, 0.0001)

		rank, err = sk1.Rank(float64(n))
		assert.NoError(t, err)
		assert.Equal(t, float64(1), rank)
	})
}

func TestDouble_IsEmpty(t *testing.T) {
	t.Run("Empty", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)
		assert.True(t, sk.IsEmpty())
	})

	t.Run("Not Empty", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		err = sk.Update(1.0)
		assert.NoError(t, err)
		assert.False(t, sk.IsEmpty())
	})
}

func TestDouble_MinValue(t *testing.T) {
	t.Run("Empty", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		_, err = sk.MinValue()
		assert.ErrorIs(t, err, ErrEmpty)
	})

	t.Run("Single Value", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		err = sk.Update(42.0)
		assert.NoError(t, err)
		minVal, err := sk.MinValue()
		assert.NoError(t, err)
		assert.Equal(t, 42.0, minVal)
	})

	t.Run("Multiple Values", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		err = sk.Update(5.0)
		assert.NoError(t, err)
		err = sk.Update(1.0)
		assert.NoError(t, err)
		err = sk.Update(10.0)
		assert.NoError(t, err)

		minVal, err := sk.MinValue()
		assert.NoError(t, err)
		assert.Equal(t, 1.0, minVal)
	})
}

func TestDouble_MaxValue(t *testing.T) {
	t.Run("Empty", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		_, err = sk.MaxValue()
		assert.ErrorIs(t, err, ErrEmpty)
	})

	t.Run("Single Value", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		err = sk.Update(42.0)
		assert.NoError(t, err)
		maxVal, err := sk.MaxValue()
		assert.NoError(t, err)
		assert.Equal(t, 42.0, maxVal)
	})

	t.Run("Multiple Values", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		err = sk.Update(5.0)
		assert.NoError(t, err)
		err = sk.Update(1.0)
		assert.NoError(t, err)
		err = sk.Update(10.0)
		assert.NoError(t, err)

		maxVal, err := sk.MaxValue()
		assert.NoError(t, err)
		assert.Equal(t, 10.0, maxVal)
	})
}

func TestDouble_TotalWeight(t *testing.T) {
	t.Run("Empty", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)
		assert.Equal(t, uint64(0), sk.TotalWeight())
	})

	t.Run("After Updates", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		for i := 0; i < 100; i++ {
			err = sk.Update(float64(i))
			assert.NoError(t, err)
		}
		assert.Equal(t, uint64(100), sk.TotalWeight())
	})

	t.Run("After Merge", func(t *testing.T) {
		sk1, err := NewDouble(DefaultK)
		assert.NoError(t, err)
		sk2, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		for i := 0; i < 50; i++ {
			err = sk1.Update(float64(i))
			assert.NoError(t, err)
			err = sk2.Update(float64(i + 50))
			assert.NoError(t, err)
		}

		err = sk1.Merge(sk2)
		assert.NoError(t, err)
		assert.Equal(t, uint64(100), sk1.TotalWeight())
	})
}

func TestDouble_Rank(t *testing.T) {
	t.Run("Finite weighted distance preserves rounding", func(t *testing.T) {
		sk, err := newDoubleFromInternalStates(false, DefaultK, 0, 3,
			[]doublePrecisionCentroid{{mean: 0, weight: 7}, {mean: 3, weight: 7}},
			14, nil)
		assert.NoError(t, err)

		rank, err := sk.Rank(1)
		assert.NoError(t, err)
		assert.Equal(t, 5.0/12.0, rank)
	})

	t.Run("Span exceeds float64 range", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)
		assert.NoError(t, sk.Update(-math.MaxFloat64))
		assert.NoError(t, sk.Update(math.MaxFloat64))

		rank, err := sk.Rank(0)
		assert.NoError(t, err)
		assert.Equal(t, 0.5, rank)

		rank, err = sk.Rank(math.MaxFloat64 / 2)
		assert.NoError(t, err)
		assert.Equal(t, 0.625, rank)
	})

	t.Run("Right tail spans opposite signs", func(t *testing.T) {
		sk, err := newDoubleFromInternalStates(false, DefaultK, -math.MaxFloat64, math.MaxFloat64,
			[]doublePrecisionCentroid{{mean: -math.MaxFloat64, weight: 4}, {mean: -math.MaxFloat64 / 2, weight: 4}},
			8, nil)
		assert.NoError(t, err)

		rank, err := sk.Rank(math.MaxFloat64 / 4)
		assert.NoError(t, err)
		assert.Equal(t, 0.8125, rank)
	})

	t.Run("Weighted distance exceeds float64 range", func(t *testing.T) {
		sk, err := newDoubleFromInternalStates(false, DefaultK, 0, math.MaxFloat64,
			[]doublePrecisionCentroid{{mean: 0, weight: 4}, {mean: math.MaxFloat64, weight: 4}},
			8, nil)
		assert.NoError(t, err)

		rank, err := sk.Rank(math.MaxFloat64 / 2)
		assert.NoError(t, err)
		assert.Equal(t, 0.5, rank)
	})

	t.Run("Empty", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		_, err = sk.Rank(0.5)
		assert.ErrorIs(t, err, ErrEmpty)
	})

	t.Run("NaN Value", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		err = sk.Update(1.0)
		assert.NoError(t, err)
		_, err = sk.Rank(math.NaN())
		assert.ErrorIs(t, err, ErrNaN)
	})

	t.Run("Single Value", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		err = sk.Update(5.0)
		assert.NoError(t, err)

		rank, err := sk.Rank(5.0)
		assert.NoError(t, err)
		assert.Equal(t, 0.5, rank)
	})

	t.Run("Value Below Min", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		err = sk.Update(10.0)
		assert.NoError(t, err)
		err = sk.Update(20.0)
		assert.NoError(t, err)

		rank, err := sk.Rank(5.0)
		assert.NoError(t, err)
		assert.Equal(t, 0.0, rank)
	})

	t.Run("Value Above Max", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		err = sk.Update(10.0)
		assert.NoError(t, err)
		err = sk.Update(20.0)
		assert.NoError(t, err)

		rank, err := sk.Rank(25.0)
		assert.NoError(t, err)
		assert.Equal(t, 1.0, rank)
	})

	t.Run("Uniform Distribution", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		for i := 1; i <= 100; i++ {
			err = sk.Update(float64(i))
			assert.NoError(t, err)
		}

		rank, err := sk.Rank(50.0)
		assert.NoError(t, err)
		assert.InDelta(t, 0.5, rank, 0.1)

		rank, err = sk.Rank(25.0)
		assert.NoError(t, err)
		assert.InDelta(t, 0.25, rank, 0.1)

		rank, err = sk.Rank(75.0)
		assert.NoError(t, err)
		assert.InDelta(t, 0.75, rank, 0.1)
	})

	t.Run("At Min Value", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		err = sk.Update(1.0)
		assert.NoError(t, err)
		err = sk.Update(2.0)
		assert.NoError(t, err)
		err = sk.Update(3.0)
		assert.NoError(t, err)

		rank, err := sk.Rank(1.0)
		assert.NoError(t, err)
		assert.Greater(t, rank, 0.0)
		assert.Less(t, rank, 0.5)
	})

	t.Run("At Max Value", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		err = sk.Update(1.0)
		assert.NoError(t, err)
		err = sk.Update(2.0)
		assert.NoError(t, err)
		err = sk.Update(3.0)
		assert.NoError(t, err)

		rank, err := sk.Rank(3.0)
		assert.NoError(t, err)
		assert.Greater(t, rank, 0.5)
		assert.LessOrEqual(t, rank, 1.0)
	})

	t.Run("Two Values", func(t *testing.T) {
		sk, err := NewDouble(100)
		assert.NoError(t, err)

		err = sk.Update(1.0)
		assert.NoError(t, err)
		err = sk.Update(2.0)
		assert.NoError(t, err)

		rank, err := sk.Rank(0.99)
		assert.NoError(t, err)
		assert.Equal(t, float64(0), rank)

		rank, err = sk.Rank(1)
		assert.NoError(t, err)
		assert.Equal(t, 0.25, rank)

		rank, err = sk.Rank(1.25)
		assert.NoError(t, err)
		assert.Equal(t, 0.375, rank)

		rank, err = sk.Rank(1.5)
		assert.NoError(t, err)
		assert.Equal(t, 0.5, rank)

		rank, err = sk.Rank(1.75)
		assert.NoError(t, err)
		assert.Equal(t, 0.625, rank)

		rank, err = sk.Rank(2)
		assert.NoError(t, err)
		assert.Equal(t, 0.75, rank)

		rank, err = sk.Rank(2.01)
		assert.NoError(t, err)
		assert.Equal(t, 1.0, rank)
	})

	t.Run("Repeated Values", func(t *testing.T) {
		sk, err := NewDouble(100)
		assert.NoError(t, err)

		err = sk.Update(1.0)
		assert.NoError(t, err)
		err = sk.Update(1.0)
		assert.NoError(t, err)
		err = sk.Update(1.0)
		assert.NoError(t, err)
		err = sk.Update(1.0)
		assert.NoError(t, err)

		rank, err := sk.Rank(0.99)
		assert.NoError(t, err)
		assert.Equal(t, float64(0), rank)

		rank, err = sk.Rank(1)
		assert.NoError(t, err)
		assert.Equal(t, 0.5, rank)

		rank, err = sk.Rank(1.01)
		assert.NoError(t, err)
		assert.Equal(t, 1.0, rank)
	})

	t.Run("Repeated Block", func(t *testing.T) {
		sk, err := NewDouble(100)
		assert.NoError(t, err)

		err = sk.Update(1.0)
		assert.NoError(t, err)
		err = sk.Update(2.0)
		assert.NoError(t, err)
		err = sk.Update(2.0)
		assert.NoError(t, err)
		err = sk.Update(3.0)
		assert.NoError(t, err)

		rank, err := sk.Rank(0.99)
		assert.NoError(t, err)
		assert.Equal(t, float64(0), rank)

		rank, err = sk.Rank(1)
		assert.NoError(t, err)
		assert.Equal(t, 0.125, rank)

		rank, err = sk.Rank(2)
		assert.NoError(t, err)
		assert.Equal(t, 0.5, rank)

		rank, err = sk.Rank(3)
		assert.NoError(t, err)
		assert.Equal(t, 0.875, rank)

		rank, err = sk.Rank(3.01)
		assert.NoError(t, err)
		assert.Equal(t, 1.0, rank)
	})

	t.Run("Equal Means With Different Weights", func(t *testing.T) {
		tests := []struct {
			centroids []doublePrecisionCentroid
			weight    uint64
			want      float64
		}{
			{[]doublePrecisionCentroid{{5, 1000}, {5, 1}}, 1001, 0.5},
			{[]doublePrecisionCentroid{{5, 1}, {5, 1000}}, 1001, 0.5},
			{[]doublePrecisionCentroid{{0, 3}, {5, 900}, {5, 100}, {5, 1}, {10, 10}}, 1014, 503.5 / 1014},
		}
		for _, tt := range tests {
			sk, err := newDoubleFromInternalStates(false, DefaultK, tt.centroids[0].mean,
				tt.centroids[len(tt.centroids)-1].mean, tt.centroids, tt.weight, nil)
			assert.NoError(t, err)

			rank, err := sk.Rank(5)
			assert.NoError(t, err)
			assert.Equal(t, tt.want, rank)
		}
	})
}

func TestDouble_Quantile(t *testing.T) {
	t.Run("NaN Rank", func(t *testing.T) {
		for _, count := range []int{1, 2, 100} {
			sk, err := NewDouble(DefaultK)
			assert.NoError(t, err)
			for i := 0; i < count; i++ {
				assert.NoError(t, sk.Update(float64(i)))
			}
			_, err = sk.Quantile(math.NaN())
			assert.ErrorIs(t, err, ErrInvalidRank, "buffered count=%d", count)
			sk.compress()
			_, err = sk.Quantile(math.NaN())
			assert.ErrorIs(t, err, ErrInvalidRank, "compressed count=%d", count)
		}
	})

	t.Run("Empty", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		_, err = sk.Quantile(0.5)
		assert.ErrorIs(t, err, ErrEmpty)
	})

	t.Run("Invalid Rank Below Zero", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		err = sk.Update(1.0)
		assert.NoError(t, err)
		_, err = sk.Quantile(-0.1)
		assert.ErrorIs(t, err, ErrInvalidRank)
	})

	t.Run("Invalid Rank Above One", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		err = sk.Update(1.0)
		assert.NoError(t, err)
		_, err = sk.Quantile(1.1)
		assert.ErrorIs(t, err, ErrInvalidRank)
	})

	t.Run("Single Value", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		err = sk.Update(42.0)
		assert.NoError(t, err)

		q, err := sk.Quantile(0.0)
		assert.NoError(t, err)
		assert.Equal(t, 42.0, q)

		q, err = sk.Quantile(0.5)
		assert.NoError(t, err)
		assert.Equal(t, 42.0, q)

		q, err = sk.Quantile(1.0)
		assert.NoError(t, err)
		assert.Equal(t, 42.0, q)
	})

	t.Run("Rank Zero Returns Min", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		for i := 1; i <= 100; i++ {
			err = sk.Update(float64(i))
			assert.NoError(t, err)
		}

		q, err := sk.Quantile(0.0)
		assert.NoError(t, err)
		assert.Equal(t, 1.0, q)
	})

	t.Run("Rank One Returns Max", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		for i := 1; i <= 100; i++ {
			err = sk.Update(float64(i))
			assert.NoError(t, err)
		}

		q, err := sk.Quantile(1.0)
		assert.NoError(t, err)
		assert.Equal(t, 100.0, q)
	})

	t.Run("Median Of Uniform Distribution", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		for i := 1; i <= 100; i++ {
			err = sk.Update(float64(i))
			assert.NoError(t, err)
		}

		q, err := sk.Quantile(0.5)
		assert.NoError(t, err)
		assert.InDelta(t, 50.0, q, 5.0)
	})

	t.Run("Quartiles", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		for i := 1; i <= 100; i++ {
			err = sk.Update(float64(i))
			assert.NoError(t, err)
		}

		q25, err := sk.Quantile(0.25)
		assert.NoError(t, err)
		assert.InDelta(t, 25.0, q25, 5.0)

		q75, err := sk.Quantile(0.75)
		assert.NoError(t, err)
		assert.InDelta(t, 75.0, q75, 5.0)
	})

	t.Run("Multiple Centroids", func(t *testing.T) {
		sk, err := NewDouble(50)
		assert.NoError(t, err)

		for i := 0; i < 1000; i++ {
			err = sk.Update(float64(i))
			assert.NoError(t, err)
		}

		q, err := sk.Quantile(0.5)
		assert.NoError(t, err)
		assert.InDelta(t, 500.0, q, 100.0)
	})
}

func TestDouble_PMF(t *testing.T) {
	t.Run("Empty", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		_, err = sk.PMF([]float64{0.5})
		assert.ErrorIs(t, err, ErrEmpty)
	})

	t.Run("Invalid Split Points NaN", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		err = sk.Update(1.0)
		assert.NoError(t, err)
		_, err = sk.PMF([]float64{math.NaN()})
		assert.ErrorIs(t, err, quantiles.ErrNanInSplitPoints)
	})

	t.Run("Invalid Split Points Not Increasing", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		err = sk.Update(1.0)
		assert.NoError(t, err)
		_, err = sk.PMF([]float64{5.0, 3.0})
		assert.ErrorIs(t, err, quantiles.ErrInvalidSplitPoints)
	})

	t.Run("Single Split Point", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		for i := 1; i <= 100; i++ {
			err = sk.Update(float64(i))
			assert.NoError(t, err)
		}

		pmf, err := sk.PMF([]float64{50.0})
		assert.NoError(t, err)
		assert.Len(t, pmf, 2)

		// Sum of PMF should be 1
		sum := 0.0
		for _, p := range pmf {
			sum += p
		}
		assert.InDelta(t, 1.0, sum, 0.001)
	})

	t.Run("Multiple Split Points", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		for i := 1; i <= 100; i++ {
			err = sk.Update(float64(i))
			assert.NoError(t, err)
		}

		pmf, err := sk.PMF([]float64{25.0, 50.0, 75.0})
		assert.NoError(t, err)
		assert.Len(t, pmf, 4)

		// Sum of PMF should be 1
		sum := 0.0
		for _, p := range pmf {
			sum += p
		}
		assert.InDelta(t, 1.0, sum, 0.001)
	})
}

func TestDouble_CDF(t *testing.T) {
	t.Run("Empty", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		_, err = sk.CDF([]float64{0.5})
		assert.ErrorIs(t, err, ErrEmpty)
	})

	t.Run("Invalid Split Points NaN", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		err = sk.Update(1.0)
		assert.NoError(t, err)
		_, err = sk.CDF([]float64{math.NaN()})
		assert.ErrorIs(t, err, quantiles.ErrNanInSplitPoints)
	})

	t.Run("Invalid Split Points Not Increasing", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		err = sk.Update(1.0)
		assert.NoError(t, err)
		_, err = sk.CDF([]float64{5.0, 3.0})
		assert.ErrorIs(t, err, quantiles.ErrInvalidSplitPoints)
	})

	t.Run("Single Split Point", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		for i := 1; i <= 100; i++ {
			err = sk.Update(float64(i))
			assert.NoError(t, err)
		}

		cdf, err := sk.CDF([]float64{50.0})
		assert.NoError(t, err)
		assert.Len(t, cdf, 2)
		assert.InDelta(t, 0.5, cdf[0], 0.1)
		assert.Equal(t, 1.0, cdf[1])
	})

	t.Run("Multiple Split Points", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		for i := 1; i <= 100; i++ {
			err = sk.Update(float64(i))
			assert.NoError(t, err)
		}

		cdf, err := sk.CDF([]float64{25.0, 50.0, 75.0})
		assert.NoError(t, err)
		assert.Len(t, cdf, 4)

		// CDF should be monotonically increasing
		for i := 1; i < len(cdf); i++ {
			assert.GreaterOrEqual(t, cdf[i], cdf[i-1])
		}

		// Last value should be 1
		assert.Equal(t, 1.0, cdf[len(cdf)-1])
	})

	t.Run("CDF Values In Range", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		for i := 1; i <= 100; i++ {
			err = sk.Update(float64(i))
			assert.NoError(t, err)
		}

		cdf, err := sk.CDF([]float64{25.0, 50.0, 75.0})
		assert.NoError(t, err)

		for _, v := range cdf {
			assert.GreaterOrEqual(t, v, 0.0)
			assert.LessOrEqual(t, v, 1.0)
		}
	})
}

func TestDouble_CDFMatchesRank(t *testing.T) {
	const n = 20_000
	tests := []struct {
		name  string
		n     int
		value func(rng *rand.Rand) float64
	}{
		{"Single Value", 1, func(*rand.Rand) float64 { return 1 }},
		{"Buffered Only", 100, func(rng *rand.Rand) float64 { return rng.Float64() }},
		{"Uniform", n, func(rng *rand.Rand) float64 { return rng.Float64() }},
		{"Skewed", n, func(rng *rand.Rand) float64 { return math.Exp(3 * rng.NormFloat64()) }},
		{"Duplicates", n, func(rng *rand.Rand) float64 { return float64(rng.Intn(20)) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rng := rand.New(rand.NewSource(1))
			sk, err := NewDouble(DefaultK)
			assert.NoError(t, err)
			for i := 0; i < tt.n; i++ {
				assert.NoError(t, sk.Update(tt.value(rng)))
			}

			// Outside the range, on the extremes, on every centroid mean, and between them.
			points := []float64{sk.min - 1, sk.min, sk.max, sk.max + 1}
			var prev float64
			for c := range sk.All() {
				points = append(points, c.Mean, (prev+c.Mean)/2)
				prev = c.Mean
			}
			slices.Sort(points)
			points = slices.Compact(points)

			cdf, err := sk.CDF(points)
			assert.NoError(t, err)
			assert.Len(t, cdf, len(points)+1)
			for i, p := range points {
				rank, err := sk.Rank(p)
				assert.NoError(t, err)
				assert.Equal(t, math.Float64bits(rank), math.Float64bits(cdf[i]), "split point %v", p)
			}
			assert.Equal(t, 1.0, cdf[len(points)])
		})
	}
}

func TestDouble_String(t *testing.T) {
	t.Run("Empty Without Centroids", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		result := sk.String(false)
		assert.Contains(t, result, "### t-Digest summary:")
		assert.Contains(t, result, "Nominal k")
		assert.Contains(t, result, "Centroids          : 0")
		assert.Contains(t, result, "Buffered           : 0")
		assert.Contains(t, result, "### End t-Digest summary")
		assert.NotContains(t, result, "Centroids:")
	})

	t.Run("Non-Empty Without Centroids", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		for i := 0; i < 10; i++ {
			err = sk.Update(float64(i))
			assert.NoError(t, err)
		}

		result := sk.String(false)
		assert.Contains(t, result, "### t-Digest summary:")
		assert.Contains(t, result, "Total Weight       : 10")
		assert.Contains(t, result, "Min")
		assert.Contains(t, result, "Max")
		assert.NotContains(t, result, "Centroids:")
	})

	t.Run("With Centroids", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		for i := 0; i < 10; i++ {
			err = sk.Update(float64(i))
			assert.NoError(t, err)
		}

		result := sk.String(true)
		assert.Contains(t, result, "### t-Digest summary:")
		assert.Contains(t, result, "Buffer:")
	})
}

func TestDouble_SerializedSizeBytes(t *testing.T) {
	t.Run("Empty Without Buffer", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		size := sk.SerializedSizeBytes(false)
		assert.Greater(t, size, 0)
	})

	t.Run("Empty With Buffer", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		sizeWithBuffer := sk.SerializedSizeBytes(true)
		sizeWithoutBuffer := sk.SerializedSizeBytes(false)
		assert.GreaterOrEqual(t, sizeWithBuffer, sizeWithoutBuffer)
	})

	t.Run("Single Value", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		err = sk.Update(42.0)
		assert.NoError(t, err)
		size := sk.SerializedSizeBytes(false)
		assert.Greater(t, size, 0)
	})

	t.Run("Multiple Values Without Buffer", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		for i := 0; i < 100; i++ {
			err = sk.Update(float64(i))
			assert.NoError(t, err)
		}

		size := sk.SerializedSizeBytes(false)
		assert.Greater(t, size, 0)
	})

	t.Run("Multiple Values With Buffer", func(t *testing.T) {
		sk, err := NewDouble(DefaultK)
		assert.NoError(t, err)

		for i := 0; i < 100; i++ {
			err = sk.Update(float64(i))
			assert.NoError(t, err)
		}

		// With buffer: preamble(16) + min/max(16) + centroids(0) + buffer(8*100) = 832
		sizeWithBuffer := sk.SerializedSizeBytes(true)
		assert.Equal(t, 832, sizeWithBuffer)

		// Without buffer compresses first: preamble(16) + min/max(16) + centroids(16*100) = 1632
		sizeWithoutBuffer := sk.SerializedSizeBytes(false)
		assert.Equal(t, 1632, sizeWithoutBuffer)
	})
}

func TestDouble_QuantileIsMonotonic(t *testing.T) {
	distributions := map[string]func(r *rand.Rand) float64{
		"gaussian":  func(r *rand.Rand) float64 { return r.NormFloat64() },
		"uniform":   func(r *rand.Rand) float64 { return r.Float64() * 1000 },
		"lognormal": func(r *rand.Rand) float64 { return math.Exp(r.NormFloat64()) },
	}

	for name, next := range distributions {
		t.Run(name, func(t *testing.T) {
			r := rand.New(rand.NewSource(1))
			for _, k := range []uint16{10, 20, 50, 100, 200} {
				for trial := 0; trial < 40; trial++ {
					sketch, err := NewDouble(k)
					assert.NoError(t, err)
					n := 100 + r.Intn(50000)
					for i := 0; i < n; i++ {
						assert.NoError(t, sketch.Update(next(r)))
					}

					previousRank := 0.0
					previousQuantile, err := sketch.Quantile(0)
					assert.NoError(t, err)
					for i := 1; i <= 1000; i++ {
						rank := float64(i) / 1000.0
						quantile, err := sketch.Quantile(rank)
						assert.NoError(t, err)
						assert.GreaterOrEqualf(t, quantile, previousQuantile,
							"k=%d n=%d: Quantile(%v)=%v is below Quantile(%v)=%v",
							k, n, rank, quantile, previousRank, previousQuantile)
						previousRank = rank
						previousQuantile = quantile
					}
				}
			}
		})
	}
}

func TestDouble_QuantileIsWithinMinAndMax(t *testing.T) {
	t.Run("From updates", func(t *testing.T) {
		r := rand.New(rand.NewSource(2))
		for trial := 0; trial < 100; trial++ {
			sketch, err := NewDouble(DefaultK)
			assert.NoError(t, err)
			n := 10 + r.Intn(20000)
			for i := 0; i < n; i++ {
				assert.NoError(t, sketch.Update(r.NormFloat64()))
			}
			minValue, err := sketch.MinValue()
			assert.NoError(t, err)
			maxValue, err := sketch.MaxValue()
			assert.NoError(t, err)
			for i := 0; i <= 1000; i++ {
				quantile, err := sketch.Quantile(float64(i) / 1000.0)
				assert.NoError(t, err)
				assert.GreaterOrEqual(t, quantile, minValue)
				assert.LessOrEqual(t, quantile, maxValue)
			}
		}
	})

	// Update and Merge always leave both tail centroids as singletons, so the
	// tail branches of Quantile are only reachable through deserialization.
	t.Run("Decoded with heavy tail centroids", func(t *testing.T) {
		sketch, err := newDoubleFromInternalStates(false, DefaultK, 0, 40,
			[]doublePrecisionCentroid{{mean: 10, weight: 100}, {mean: 20, weight: 100}, {mean: 30, weight: 100}},
			300, nil)
		assert.NoError(t, err)
		bytes, err := EncodeDouble(sketch, false)
		assert.NoError(t, err)
		decoded, err := DecodeDouble(bytes)
		assert.NoError(t, err)

		quantile, err := decoded.Quantile(0.9)
		assert.NoError(t, err)
		assert.InDelta(t, 34.081632653061224, quantile, 1e-12)

		for i := 0; i <= 1000; i++ {
			quantile, err := decoded.Quantile(float64(i) / 1000.0)
			assert.NoError(t, err)
			assert.GreaterOrEqual(t, quantile, 0.0)
			assert.LessOrEqual(t, quantile, 40.0)
		}
	})
}

func TestDouble_QuantileLastWeightTwoReturnsMax(t *testing.T) {
	// weight == centroidsWeight-1 and lastWeight == 2 is 0/0 without the guard.
	sketch, err := newDoubleFromInternalStates(false, DefaultK, 0, 20,
		[]doublePrecisionCentroid{{mean: 0, weight: 10}, {mean: 10, weight: 2}},
		12, nil)
	assert.NoError(t, err)

	quantile, err := sketch.Quantile(11.0 / 12.0)
	assert.NoError(t, err)
	assert.False(t, math.IsNaN(quantile))
	assert.Equal(t, 20.0, quantile)
}

func TestDouble_QuantileWithHeavyTails(t *testing.T) {
	quantile := func(t *testing.T, minValue, maxValue float64, centroids []doublePrecisionCentroid, rank float64) float64 {
		var total uint64
		for _, c := range centroids {
			total += c.weight
		}
		sketch, err := newDoubleFromInternalStates(false, DefaultK, minValue, maxValue, centroids, total, nil)
		assert.NoError(t, err)
		q, err := sketch.Quantile(rank)
		assert.NoError(t, err)
		return q
	}

	t.Run("Ordinary values keep the original formula", func(t *testing.T) {
		assert.Equal(t, 5.0, quantile(t, 1, 25, []doublePrecisionCentroid{{7, 8}, {13, 8}, {19, 8}}, 3.0/24.0))
		assert.Equal(t, 14.0, quantile(t, 3, 15, []doublePrecisionCentroid{{6, 8}, {9, 8}, {12, 8}}, 22.0/24.0))
	})

	t.Run("Opposite extremes", func(t *testing.T) {
		const m = math.MaxFloat64
		assert.InEpsilon(t, -m/3, quantile(t, -m, m, []doublePrecisionCentroid{{m / 3, 6}, {m / 2, 4}, {0.9 * m, 6}}, 2.0/16.0), 1e-15)
		assert.InEpsilon(t, m/3, quantile(t, -m, m, []doublePrecisionCentroid{{-0.9 * m, 6}, {-m / 2, 4}, {-m / 3, 6}}, 14.0/16.0), 1e-15)
	})

	t.Run("Total weight above 2^53", func(t *testing.T) {
		const m = math.MaxFloat64
		assert.Equal(t, 1.0, quantile(t, 0, 1, []doublePrecisionCentroid{{0.25, 1 << 60}, {0.75, 3}}, 1))
		assert.Equal(t, m, quantile(t, 0, m, []doublePrecisionCentroid{{m / 2, 1 << 60}, {0.9 * m, 3}}, 1))
	})
}

func TestDoublePrecisionCentroid_AddOverflowIsPortable(t *testing.T) {
	c := doublePrecisionCentroid{mean: -math.MaxFloat64, weight: 2}
	c.add(doublePrecisionCentroid{mean: math.MaxFloat64 / 2, weight: 4})
	assert.Equal(t, doublePrecisionCentroid{mean: 0, weight: 6}, c)
}

func TestDouble_All(t *testing.T) {
	t.Run("Empty", func(t *testing.T) {
		d, err := NewDouble(100)
		assert.NoError(t, err)

		assert.Empty(t, slices.Collect(d.All()))
	})

	t.Run("Single Value", func(t *testing.T) {
		d, err := NewDouble(100)
		assert.NoError(t, err)
		assert.NoError(t, d.Update(42))

		assert.Equal(t, []Centroid[float64]{{Mean: 42, Weight: 1}}, slices.Collect(d.All()))
	})

	t.Run("Buffered Values", func(t *testing.T) {
		d, err := NewDouble(100)
		assert.NoError(t, err)
		for i := 9; i >= 0; i-- {
			assert.NoError(t, d.Update(float64(i)))
		}

		want := make([]Centroid[float64], 10)
		for i := range want {
			want[i] = Centroid[float64]{Mean: float64(i), Weight: 1}
		}
		assert.Equal(t, want, slices.Collect(d.All()))

		assert.Len(t, d.buffer, 10, "the sketch itself is not compressed")
		assert.Empty(t, d.centroids)
	})

	t.Run("Many Values", func(t *testing.T) {
		d, err := NewDouble(100)
		assert.NoError(t, err)
		const n = 10000
		for i := 0; i < n; i++ {
			assert.NoError(t, d.Update(float64(i)))
		}

		centroids := slices.Collect(d.All())
		assert.Less(t, len(centroids), n)
		assert.True(t, slices.IsSortedFunc(centroids, func(a, b Centroid[float64]) int { return cmp.Compare(a.Mean, b.Mean) }))
		var total uint64
		for _, c := range centroids {
			total += c.Weight
		}
		assert.Equal(t, d.TotalWeight(), total)
		minValue, err := d.MinValue()
		assert.NoError(t, err)
		maxValue, err := d.MaxValue()
		assert.NoError(t, err)
		assert.GreaterOrEqual(t, centroids[0].Mean, minValue)
		assert.LessOrEqual(t, centroids[len(centroids)-1].Mean, maxValue)

		_, err = d.Quantile(0.5) // compresses the sketch itself
		assert.NoError(t, err)
		assert.Equal(t, centroids, slices.Collect(d.All()))
	})

	t.Run("Stops Early", func(t *testing.T) {
		d, err := NewDouble(100)
		assert.NoError(t, err)
		for i := 0; i < 10; i++ {
			assert.NoError(t, d.Update(float64(i)))
		}

		count := 0
		for range d.All() {
			count++
			break
		}
		assert.Equal(t, 1, count)
	})
}
