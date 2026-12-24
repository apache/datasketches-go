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

package tuple

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/datasketches-go/theta"
)

func TestNewUpdateSketch(t *testing.T) {
	t.Run("Default And Empty", func(t *testing.T) {
		sketch, err := NewUpdateSketch[*int32Summary, int32](newInt32Summary)
		assert.NoError(t, err)

		assert.True(t, sketch.IsEmpty())
		assert.False(t, sketch.IsEstimationMode())
		assert.Equal(t, 1.0, sketch.Theta())
		assert.Equal(t, 0.0, sketch.Estimate())
		lb, err := sketch.LowerBound(1)
		assert.NoError(t, err)
		assert.Equal(t, 0.0, lb)
		ub, err := sketch.UpperBound(1)
		assert.NoError(t, err)
		assert.Equal(t, 0.0, ub)
		assert.True(t, sketch.IsOrdered())
	})

	t.Run("With Options", func(t *testing.T) {
		sketch, err := NewUpdateSketch[*int32Summary, int32](
			newInt32Summary,
			WithUpdateSketchLgK(10),
			WithUpdateSketchResizeFactor(theta.ResizeX2),
			WithUpdateSketchP(0.5),
			WithUpdateSketchSeed(12345),
		)
		assert.NoError(t, err)
		assert.NotNil(t, sketch)
		assert.Equal(t, uint8(10), sketch.LgK())
		assert.Equal(t, theta.ResizeX2, sketch.ResizeFactor())
		assert.Equal(t, float32(0.5), sketch.table.p)
		assert.Equal(t, uint64(12345), sketch.table.seed)
	})

	t.Run("Non Empty No Retained Keys", func(t *testing.T) {
		sketch, err := NewUpdateSketch[*int32Summary, int32](
			newInt32Summary, WithUpdateSketchP(0.001),
		)
		assert.NoError(t, err)
		assertUpdate(t, sketch.UpdateInt64(1, 1))

		assert.Zero(t, sketch.NumRetained())
		assert.False(t, sketch.IsEmpty())
		assert.True(t, sketch.IsEstimationMode())
		assert.Equal(t, 0.0, sketch.Estimate())
		lb, err := sketch.LowerBound(1)
		assert.NoError(t, err)
		assert.Equal(t, 0.0, lb)
		ub, err := sketch.UpperBound(1)
		assert.NoError(t, err)
		assert.Greater(t, ub, 0.0)

		sketch.Reset()
		assert.True(t, sketch.IsEmpty())
		assert.False(t, sketch.IsEstimationMode())
		assert.Equal(t, 0.0, sketch.Estimate())
		lb, err = sketch.LowerBound(1)
		assert.NoError(t, err)
		assert.Equal(t, 0.0, lb)
		ub, err = sketch.UpperBound(1)
		assert.NoError(t, err)
		assert.Equal(t, 0.0, ub)
	})

	t.Run("Invalid LgK", func(t *testing.T) {
		_, err := NewUpdateSketch[*int32Summary, int32](
			newInt32Summary, WithUpdateSketchLgK(3),
		)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "lg_k must not be less than")

		_, err = NewUpdateSketch[*int32Summary, int32](
			newInt32Summary, WithUpdateSketchLgK(30),
		)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "lg_k must not be greater than")
	})

	t.Run("Invalid P", func(t *testing.T) {
		_, err := NewUpdateSketch[*int32Summary, int32](
			newInt32Summary, WithUpdateSketchP(0.0),
		)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "sampling probability must be between 0 and 1")

		_, err = NewUpdateSketch[*int32Summary, int32](
			newInt32Summary, WithUpdateSketchP(1.5),
		)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "sampling probability must be between 0 and 1")
	})
}

func TestUpdateSketch_Theta64(t *testing.T) {
	sketch, err := NewUpdateSketch[*int32Summary, int32](
		newInt32Summary, WithUpdateSketchLgK(5),
	)
	assert.NoError(t, err)

	initialTheta := sketch.Theta64()
	assert.Equal(t, theta.MaxTheta, initialTheta)

	// Insert many values to trigger rebuild
	for i := 0; i < 100; i++ {
		_ = sketch.UpdateInt64(int64(i), 1)
	}

	assert.Less(t, sketch.Theta64(), initialTheta)
}

func TestUpdateSketch_SeedHash(t *testing.T) {
	sketch, err := NewUpdateSketch[*int32Summary, int32](
		newInt32Summary, WithUpdateSketchSeed(12345),
	)
	assert.NoError(t, err)

	seedHash, err := sketch.SeedHash()
	assert.NoError(t, err)
	assert.NotZero(t, seedHash)
}

func TestUpdateSketch_UpdateUint32(t *testing.T) {
	t.Run("Without SummaryUpdateFunc", func(t *testing.T) {
		sketch, err := NewUpdateSketch[*int32Summary, int32](newInt32Summary)
		assert.NoError(t, err)

		err = sketch.UpdateUint32(100, 10)
		assert.NoError(t, err)
		assert.False(t, sketch.IsEmpty())
		assert.Equal(t, uint32(1), sketch.NumRetained())
		for _, summary := range sketch.All() {
			assert.Equal(t, int32(10), summary.value)
		}

		// using the same key
		err = sketch.UpdateUint32(100, 20)
		assert.NoError(t, err)
		assert.Equal(t, uint32(1), sketch.NumRetained())
		for _, summary := range sketch.All() {
			assert.Equal(t, int32(30), summary.value)
		}
	})

	t.Run("With SummaryUpdateFunc", func(t *testing.T) {
		updateFunc := func(s int32ValueSummary, v int32) int32ValueSummary {
			s.value += v
			return s
		}
		sketch, err := NewUpdateSketchWithSummaryUpdateFunc[int32ValueSummary, int32](
			newInt32ValueSummary, updateFunc,
		)
		assert.NoError(t, err)

		err = sketch.UpdateUint32(1, 10)
		assert.NoError(t, err)
		assert.Equal(t, uint32(1), sketch.NumRetained())
		for _, summary := range sketch.All() {
			assert.Equal(t, int32(10), summary.value)
		}

		// same key should update
		err = sketch.UpdateInt64(1, 20)
		assert.NoError(t, err)
		assert.Equal(t, uint32(1), sketch.NumRetained())
		for _, summary := range sketch.All() {
			assert.Equal(t, int32(30), summary.value)
		}
	})
}

func TestUpdateSketch_UpdateInt64(t *testing.T) {
	t.Run("Without SummaryUpdateFunc", func(t *testing.T) {
		sketch, err := NewUpdateSketch[*int32Summary, int32](newInt32Summary)
		assert.NoError(t, err)

		err = sketch.UpdateInt64(-100, 10)
		assert.NoError(t, err)
		assert.False(t, sketch.IsEmpty())
		assert.Equal(t, uint32(1), sketch.NumRetained())
		for _, summary := range sketch.All() {
			assert.Equal(t, int32(10), summary.value)
		}

		// using the same key.
		err = sketch.UpdateInt64(-100, 20)
		assert.NoError(t, err)
		assert.Equal(t, uint32(1), sketch.NumRetained())
		for _, summary := range sketch.All() {
			assert.Equal(t, int32(30), summary.value)
		}
	})

	t.Run("With SummaryUpdateFunc", func(t *testing.T) {
		updateFunc := func(s int32ValueSummary, v int32) int32ValueSummary {
			s.value += v
			return s
		}
		sketch, err := NewUpdateSketchWithSummaryUpdateFunc[int32ValueSummary, int32](
			newInt32ValueSummary, updateFunc,
		)
		assert.NoError(t, err)

		err = sketch.UpdateInt64(1, 10)
		assert.NoError(t, err)
		assert.Equal(t, uint32(1), sketch.NumRetained())
		for _, summary := range sketch.All() {
			assert.Equal(t, int32(10), summary.value)
		}

		// same key should update
		err = sketch.UpdateInt64(1, 20)
		assert.NoError(t, err)
		assert.Equal(t, uint32(1), sketch.NumRetained())
		for _, summary := range sketch.All() {
			assert.Equal(t, int32(30), summary.value)
		}
	})
}

func TestUpdateSketch_UpdateInt32(t *testing.T) {
	t.Run("Without SummaryUpdateFunc", func(t *testing.T) {
		sketch, err := NewUpdateSketch[*int32Summary, int32](newInt32Summary)
		assert.NoError(t, err)

		err = sketch.UpdateInt32(42, 10)
		assert.NoError(t, err)
		assert.False(t, sketch.IsEmpty())
		assert.Equal(t, uint32(1), sketch.NumRetained())
		for _, summary := range sketch.All() {
			assert.Equal(t, int32(10), summary.value)
		}

		// using the same key
		err = sketch.UpdateInt32(42, 20)
		assert.NoError(t, err)
		assert.Equal(t, uint32(1), sketch.NumRetained())
		for _, summary := range sketch.All() {
			assert.Equal(t, int32(30), summary.value)
		}
	})

	t.Run("With SummaryUpdateFunc", func(t *testing.T) {
		updateFunc := func(s int32ValueSummary, v int32) int32ValueSummary {
			s.value += v
			return s
		}
		sketch, err := NewUpdateSketchWithSummaryUpdateFunc[int32ValueSummary, int32](
			newInt32ValueSummary, updateFunc,
		)
		assert.NoError(t, err)

		err = sketch.UpdateInt32(42, 10)
		assert.NoError(t, err)
		assert.Equal(t, uint32(1), sketch.NumRetained())
		for _, summary := range sketch.All() {
			assert.Equal(t, int32(10), summary.value)
		}

		err = sketch.UpdateInt32(42, 20)
		assert.NoError(t, err)
		assert.Equal(t, uint32(1), sketch.NumRetained())
		for _, summary := range sketch.All() {
			assert.Equal(t, int32(30), summary.value)
		}
	})
}

func TestUpdateSketch_UpdateString(t *testing.T) {
	t.Run("Without SummaryUpdateFunc", func(t *testing.T) {
		sketch, err := NewUpdateSketch[*int32Summary, int32](newInt32Summary)
		assert.NoError(t, err)

		err = sketch.UpdateString("", 10)
		assert.ErrorIs(t, err, ErrUpdateEmptyString)

		err = sketch.UpdateString("hello", 10)
		assert.NoError(t, err)
		assert.False(t, sketch.IsEmpty())
		assert.Equal(t, uint32(1), sketch.NumRetained())
		for _, summary := range sketch.All() {
			assert.Equal(t, int32(10), summary.value)
		}

		// using the same key
		err = sketch.UpdateString("hello", 20)
		assert.NoError(t, err)
		assert.Equal(t, uint32(1), sketch.NumRetained())
		for _, summary := range sketch.All() {
			assert.Equal(t, int32(30), summary.value)
		}
	})

	t.Run("With SummaryUpdateFunc", func(t *testing.T) {
		updateFunc := func(s int32ValueSummary, v int32) int32ValueSummary {
			s.value += v
			return s
		}
		sketch, err := NewUpdateSketchWithSummaryUpdateFunc[int32ValueSummary, int32](
			newInt32ValueSummary, updateFunc,
		)
		assert.NoError(t, err)

		err = sketch.UpdateString("hello", 10)
		assert.NoError(t, err)
		assert.Equal(t, uint32(1), sketch.NumRetained())
		for _, summary := range sketch.All() {
			assert.Equal(t, int32(10), summary.value)
		}

		err = sketch.UpdateString("hello", 20)
		assert.NoError(t, err)
		assert.Equal(t, uint32(1), sketch.NumRetained())
		for _, summary := range sketch.All() {
			assert.Equal(t, int32(30), summary.value)
		}
	})
}

func TestUpdateSketch_UpdateBytes(t *testing.T) {
	t.Run("Without SummaryUpdateFunc", func(t *testing.T) {
		sketch, err := NewUpdateSketch[*int32Summary, int32](newInt32Summary)
		assert.NoError(t, err)

		err = sketch.UpdateBytes([]byte{1, 2, 3}, 10)
		assert.NoError(t, err)
		assert.Equal(t, uint32(1), sketch.NumRetained())
		for _, summary := range sketch.All() {
			assert.Equal(t, int32(10), summary.value)
		}

		// using the same key
		err = sketch.UpdateBytes([]byte{1, 2, 3}, 20)
		assert.NoError(t, err)
		assert.Equal(t, uint32(1), sketch.NumRetained())
		for _, summary := range sketch.All() {
			assert.Equal(t, int32(30), summary.value)
		}
	})

	t.Run("With SummaryUpdateFunc", func(t *testing.T) {
		updateFunc := func(s int32ValueSummary, v int32) int32ValueSummary {
			s.value += v
			return s
		}
		sketch, err := NewUpdateSketchWithSummaryUpdateFunc[int32ValueSummary, int32](
			newInt32ValueSummary, updateFunc,
		)
		assert.NoError(t, err)

		err = sketch.UpdateBytes([]byte{1, 2, 3}, 10)
		assert.NoError(t, err)
		assert.Equal(t, uint32(1), sketch.NumRetained())
		for _, summary := range sketch.All() {
			assert.Equal(t, int32(10), summary.value)
		}

		err = sketch.UpdateBytes([]byte{1, 2, 3}, 20)
		assert.NoError(t, err)
		assert.Equal(t, uint32(1), sketch.NumRetained())
		for _, summary := range sketch.All() {
			assert.Equal(t, int32(30), summary.value)
		}
	})
}

func TestUpdateSketch_UpdateArrayOfStringsSummary(t *testing.T) {
	newArrayOfStringsSummary := func() *ArrayOfStringsSummary {
		return &ArrayOfStringsSummary{}
	}

	sketch, err := NewUpdateSketch[*ArrayOfStringsSummary, []string](newArrayOfStringsSummary)
	assert.NoError(t, err)

	updateByStringSliceHash := func(key []string, value []string) error {
		hash := GenerateHashKeyFromStrings(key)
		assert.NotZero(t, hash)

		sketch.table.isEmpty = false

		index, err := sketch.table.Find(hash)
		if err != nil {
			if err == ErrKeyNotFound {
				sketch.insertOrUpdate(index, hash, value, true)
				return nil
			}
			return err
		}

		sketch.insertOrUpdate(index, hash, value, false)
		return nil
	}

	key1 := []string{"alpha", "beta"}
	value1 := []string{"first", "value"}
	hash1 := GenerateHashKeyFromStrings(key1)

	err = updateByStringSliceHash(key1, value1)
	assert.NoError(t, err)
	assert.False(t, sketch.IsEmpty())
	assert.Equal(t, uint32(1), sketch.NumRetained())

	retained := make(map[uint64][]string)
	for hash, summary := range sketch.All() {
		retained[hash] = append([]string(nil), summary.values...)
	}
	assert.Equal(t, map[uint64][]string{
		hash1: value1,
	}, retained)

	value2 := []string{"updated", "value"}
	err = updateByStringSliceHash(key1, value2)
	assert.NoError(t, err)
	assert.Equal(t, uint32(1), sketch.NumRetained())

	retained = make(map[uint64][]string)
	for hash, summary := range sketch.All() {
		retained[hash] = append([]string(nil), summary.values...)
	}
	assert.Equal(t, map[uint64][]string{
		hash1: value2,
	}, retained)

	key2 := []string{"gamma", "delta"}
	value3 := []string{"third", "value"}
	hash2 := GenerateHashKeyFromStrings(key2)

	err = updateByStringSliceHash(key2, value3)
	assert.NoError(t, err)
	assert.Equal(t, uint32(2), sketch.NumRetained())

	retained = make(map[uint64][]string)
	for hash, summary := range sketch.All() {
		retained[hash] = append([]string(nil), summary.values...)
	}
	assert.Equal(t, map[uint64][]string{
		hash1: value2,
		hash2: value3,
	}, retained)
}

func TestUpdateSketch_ArrayOfStringsSummaryDoesNotAliasCaller(t *testing.T) {
	sketch, err := NewUpdateSketch[*ArrayOfStringsSummary, []string](NewArrayOfStringsSummaryFunc)
	assert.NoError(t, err)

	buf := make([]string, 1)

	buf[0] = "first"
	assert.NoError(t, sketch.UpdateUint64(GenerateHashKeyFromStrings([]string{"key1"}), buf))

	buf[0] = "second"
	assert.NoError(t, sketch.UpdateUint64(GenerateHashKeyFromStrings([]string{"key2"}), buf))

	assert.Equal(t, uint32(2), sketch.NumRetained())

	var got [][]string
	for _, summary := range sketch.All() {
		got = append(got, summary.values)
	}

	assert.ElementsMatch(t, [][]string{{"first"}, {"second"}}, got,
		"each summary must own its values; sharing the caller's buffer would make both read %q", buf)

	buf[0] = "mutated"
	assert.ElementsMatch(t, [][]string{{"first"}, {"second"}}, got,
		"mutating the caller's slice after Update must not reach a retained summary")
}

func TestUpdateSketch_UpdateFloat64(t *testing.T) {
	t.Run("Without SummaryUpdateFunc", func(t *testing.T) {
		sketch, err := NewUpdateSketch[*int32Summary, int32](newInt32Summary)
		assert.NoError(t, err)

		err = sketch.UpdateFloat64(3.14, 10)
		assert.NoError(t, err)
		assert.Equal(t, uint32(1), sketch.NumRetained())
		for _, summary := range sketch.All() {
			assert.Equal(t, int32(10), summary.value)
		}

		// using the same key
		err = sketch.UpdateFloat64(3.14, 20)
		assert.NoError(t, err)
		assert.Equal(t, uint32(1), sketch.NumRetained())
		for _, summary := range sketch.All() {
			assert.Equal(t, int32(30), summary.value)
		}
	})

	t.Run("With SummaryUpdateFunc", func(t *testing.T) {
		updateFunc := func(s int32ValueSummary, v int32) int32ValueSummary {
			s.value += v
			return s
		}
		sketch, err := NewUpdateSketchWithSummaryUpdateFunc[int32ValueSummary, int32](
			newInt32ValueSummary, updateFunc,
		)
		assert.NoError(t, err)

		err = sketch.UpdateFloat64(3.14, 10)
		assert.NoError(t, err)
		assert.Equal(t, uint32(1), sketch.NumRetained())
		for _, summary := range sketch.All() {
			assert.Equal(t, int32(10), summary.value)
		}

		err = sketch.UpdateFloat64(3.14, 20)
		assert.NoError(t, err)
		assert.Equal(t, uint32(1), sketch.NumRetained())
		for _, summary := range sketch.All() {
			assert.Equal(t, int32(30), summary.value)
		}
	})
}

func TestUpdateSketch_UpdateFloat32(t *testing.T) {
	t.Run("Without SummaryUpdateFunc", func(t *testing.T) {
		sketch, err := NewUpdateSketch[*int32Summary, int32](newInt32Summary)
		assert.NoError(t, err)

		err = sketch.UpdateFloat32(3.14, 10)
		assert.NoError(t, err)
		assert.Equal(t, uint32(1), sketch.NumRetained())
		for _, summary := range sketch.All() {
			assert.Equal(t, int32(10), summary.value)
		}

		// using the same key
		err = sketch.UpdateFloat32(3.14, 20)
		assert.NoError(t, err)
		assert.Equal(t, uint32(1), sketch.NumRetained())
		for _, summary := range sketch.All() {
			assert.Equal(t, int32(30), summary.value)
		}
	})

	t.Run("With SummaryUpdateFunc", func(t *testing.T) {
		updateFunc := func(s int32ValueSummary, v int32) int32ValueSummary {
			s.value += v
			return s
		}
		sketch, err := NewUpdateSketchWithSummaryUpdateFunc[int32ValueSummary, int32](
			newInt32ValueSummary, updateFunc,
		)
		assert.NoError(t, err)

		err = sketch.UpdateFloat32(3.14, 10)
		assert.NoError(t, err)
		assert.Equal(t, uint32(1), sketch.NumRetained())
		for _, summary := range sketch.All() {
			assert.Equal(t, int32(10), summary.value)
		}

		err = sketch.UpdateFloat32(3.14, 20)
		assert.NoError(t, err)
		assert.Equal(t, uint32(1), sketch.NumRetained())
		for _, summary := range sketch.All() {
			assert.Equal(t, int32(30), summary.value)
		}
	})
}

func TestUpdateSketch_Estimate(t *testing.T) {
	sketch, err := NewUpdateSketch[*int32Summary, int32](newInt32Summary)
	assert.NoError(t, err)

	assert.Equal(t, 0.0, sketch.Estimate())

	err = sketch.UpdateInt64(1, 10)
	assert.NoError(t, err)
	assert.Equal(t, 1.0, sketch.Estimate())
}

func TestUpdateSketch_LowerBound(t *testing.T) {
	t.Run("Exact Mode", func(t *testing.T) {
		sketch, err := NewUpdateSketch[*int32Summary, int32](newInt32Summary)
		assert.NoError(t, err)

		for i := 0; i < 10; i++ {
			_ = sketch.UpdateInt64(int64(i), 1)
		}

		lb, err := sketch.LowerBound(1)
		assert.NoError(t, err)
		assert.Equal(t, float64(sketch.NumRetained()), lb)

		for _, stdDevs := range []uint8{1, 2, 3} {
			lb, err = sketch.LowerBound(stdDevs)
			assert.NoError(t, err)
			assert.Equal(t, float64(sketch.NumRetained()), lb)
		}
	})

	t.Run("Estimation Mode", func(t *testing.T) {
		sketch, err := NewUpdateSketch[*int32Summary, int32](
			newInt32Summary, WithUpdateSketchLgK(5),
		)
		assert.NoError(t, err)

		// Add enough items to trigger estimation mode
		for i := 0; i < 100; i++ {
			_ = sketch.UpdateInt64(int64(i), 1)
		}

		assert.True(t, sketch.IsEstimationMode())

		estimate := sketch.Estimate()
		lb, err := sketch.LowerBound(1)
		assert.NoError(t, err)
		assert.LessOrEqual(t, lb, estimate)

		lb1, err := sketch.LowerBound(1)
		assert.NoError(t, err)
		lb2, err := sketch.LowerBound(2)
		assert.NoError(t, err)
		lb3, err := sketch.LowerBound(3)
		assert.NoError(t, err)

		assert.GreaterOrEqual(t, lb1, lb2)
		assert.GreaterOrEqual(t, lb2, lb3)
	})

	t.Run("Invalid NumStdDevs", func(t *testing.T) {
		sketch, err := NewUpdateSketch[*int32Summary, int32](
			newInt32Summary, WithUpdateSketchLgK(5),
		)
		assert.NoError(t, err)

		// Add enough items to trigger estimation mode
		for i := 0; i < 100; i++ {
			_ = sketch.UpdateInt64(int64(i), 1)
		}

		_, err = sketch.LowerBound(0)
		assert.ErrorContains(t, err, "numStdDevs must be 1, 2 or 3")

		_, err = sketch.LowerBound(4)
		assert.ErrorContains(t, err, "numStdDevs must be 1, 2 or 3")
	})
}

func TestUpdateSketch_UpperBound(t *testing.T) {
	t.Run("Exact Mode", func(t *testing.T) {
		sketch, err := NewUpdateSketch[*int32Summary, int32](newInt32Summary)
		assert.NoError(t, err)

		ub, err := sketch.UpperBound(1)
		assert.NoError(t, err)
		assert.Equal(t, 0.0, ub)

		for i := 0; i < 10; i++ {
			_ = sketch.UpdateInt64(int64(i), 1)
		}

		ub, err = sketch.UpperBound(1)
		assert.NoError(t, err)
		assert.Equal(t, float64(sketch.NumRetained()), ub)

		for _, stdDevs := range []uint8{1, 2, 3} {
			ub, err = sketch.UpperBound(stdDevs)
			assert.NoError(t, err)
			assert.Equal(t, float64(sketch.NumRetained()), ub)
		}
	})

	t.Run("Estimation Mode", func(t *testing.T) {
		sketch, err := NewUpdateSketch[*int32Summary, int32](
			newInt32Summary, WithUpdateSketchLgK(5),
		)
		assert.NoError(t, err)

		// Add enough items to trigger estimation mode
		for i := 0; i < 100; i++ {
			_ = sketch.UpdateInt64(int64(i), 1)
		}

		assert.True(t, sketch.IsEstimationMode())

		estimate := sketch.Estimate()
		ub, err := sketch.UpperBound(1)
		assert.NoError(t, err)
		assert.GreaterOrEqual(t, ub, estimate)

		// Higher standard deviations should give higher upper bounds
		ub1, err := sketch.UpperBound(1)
		assert.NoError(t, err)
		ub2, err := sketch.UpperBound(2)
		assert.NoError(t, err)
		ub3, err := sketch.UpperBound(3)
		assert.NoError(t, err)

		assert.LessOrEqual(t, ub1, ub2)
		assert.LessOrEqual(t, ub2, ub3)
	})

	t.Run("Invalid NumStdDevs", func(t *testing.T) {
		sketch, err := NewUpdateSketch[*int32Summary, int32](
			newInt32Summary, WithUpdateSketchLgK(5),
		)
		assert.NoError(t, err)

		// Add enough items to trigger estimation mode
		for i := 0; i < 100; i++ {
			_ = sketch.UpdateInt64(int64(i), 1)
		}

		_, err = sketch.UpperBound(0)
		assert.ErrorContains(t, err, "numStdDevs must be 1, 2 or 3")

		_, err = sketch.UpperBound(4)
		assert.ErrorContains(t, err, "numStdDevs must be 1, 2 or 3")
	})
}

func TestUpdateSketch_IsEstimationMode(t *testing.T) {
	t.Run("Exact Mode", func(t *testing.T) {
		sketch, err := NewUpdateSketch[*int32Summary, int32](newInt32Summary)
		assert.NoError(t, err)
		assert.False(t, sketch.IsEstimationMode())
		assert.Equal(t, theta.MaxTheta, sketch.Theta64())

		for i := 0; i < 10; i++ {
			_ = sketch.UpdateInt64(int64(i), 1)
		}
		assert.False(t, sketch.IsEstimationMode())
		assert.Equal(t, theta.MaxTheta, sketch.Theta64())
	})

	t.Run("Estimation Mode", func(t *testing.T) {
		sketch, err := NewUpdateSketch[*int32Summary, int32](newInt32Summary, WithUpdateSketchLgK(5))
		assert.NoError(t, err)
		assert.False(t, sketch.IsEstimationMode())

		// Add enough items to trigger estimation mode
		for i := 0; i < 100; i++ {
			_ = sketch.UpdateInt64(int64(i), 1)
		}

		assert.True(t, sketch.IsEstimationMode())
	})
}

func TestUpdateSketch_Theta(t *testing.T) {
	sketch, err := NewUpdateSketch[*int32Summary, int32](
		newInt32Summary, WithUpdateSketchLgK(5),
	)
	assert.NoError(t, err)
	assert.Equal(t, 1.0, sketch.Theta())

	// Add enough items to trigger rebuild
	for i := 0; i < 100; i++ {
		_ = sketch.UpdateInt64(int64(i), 1)
	}

	theta := sketch.Theta()
	assert.Less(t, theta, 1.0)
}

func TestUpdateSketch_All(t *testing.T) {
	sketch, err := NewUpdateSketch[*int32Summary, int32](newInt32Summary)
	assert.NoError(t, err)

	count := 0
	for range sketch.All() {
		count++
	}
	assert.Equal(t, 0, count)

	values := []int64{1, 2, 3, 4, 5}
	for _, v := range values {
		_ = sketch.UpdateInt64(v, int32(v*10))
	}
	count = 0
	for range sketch.All() {
		count++
	}
	assert.Equal(t, len(values), count)

	seen := make(map[uint64]bool)
	for hash, summary := range sketch.All() {
		seen[hash] = true
		assert.NotZero(t, hash)
		assert.NotNil(t, summary)
	}
	assert.Equal(t, len(values), len(seen))

	// Test early break
	count = 0
	for range sketch.All() {
		count++
		if count == 2 {
			break
		}
	}
	assert.Equal(t, 2, count)
}

func TestUpdateSketch_String(t *testing.T) {
	t.Run("Without Items", func(t *testing.T) {
		sketch, err := NewUpdateSketch[*int32Summary, int32](
			newInt32Summary, WithUpdateSketchLgK(8),
		)
		assert.NoError(t, err)

		for i := 0; i < 10; i++ {
			_ = sketch.UpdateInt64(int64(i), 1)
		}

		result := sketch.String(false)

		assert.Contains(t, result, "### Tuple sketch summary:")
		assert.Contains(t, result, "num retained hashes : 10")
		assert.Contains(t, result, "empty?               : false")
		assert.Contains(t, result, "ordered?             : false")
		assert.Contains(t, result, "estimation mode?     : false")
		assert.Contains(t, result, "lg nominal size      : 8")
		assert.Contains(t, result, "### End sketch summary")

		assert.NotContains(t, result, "### Retained entries")
	})

	t.Run("With Items", func(t *testing.T) {
		sketch, err := NewUpdateSketch[*int32Summary, int32](newInt32Summary)
		assert.NoError(t, err)

		_ = sketch.UpdateInt64(100, 10)
		_ = sketch.UpdateInt64(200, 20)

		result := sketch.String(true)

		assert.Contains(t, result, "### Tuple sketch summary:")
		assert.Contains(t, result, "num retained hashes : 2")
		assert.Contains(t, result, "### End sketch summary")

		assert.Contains(t, result, "### Retained entries")
		assert.Contains(t, result, "### End retained entries")
	})
}

func TestUpdateSketch_SingleItem(t *testing.T) {
	sketch, err := NewUpdateSketch[*int32Summary, int32](newInt32Summary)
	assert.NoError(t, err)
	assert.NoError(t, sketch.UpdateInt64(1, 10))

	assert.False(t, sketch.IsEmpty())
	assert.False(t, sketch.IsEstimationMode())
	assert.Equal(t, 1.0, sketch.Theta())
	assert.Equal(t, 1.0, sketch.Estimate())
	lb, err := sketch.LowerBound(1)
	assert.NoError(t, err)
	assert.Equal(t, 1.0, lb)
	ub, err := sketch.UpperBound(1)
	assert.NoError(t, err)
	assert.Equal(t, 1.0, ub)
	assert.True(t, sketch.IsOrdered())
}

func TestUpdateSketch_ResizeExact(t *testing.T) {
	sketch, err := NewUpdateSketch[*int32Summary, int32](newInt32Summary)
	assert.NoError(t, err)

	for i := 0; i < 2000; i++ {
		assert.NoError(t, sketch.UpdateInt64(int64(i), 1))
	}

	assert.False(t, sketch.IsEmpty())
	assert.False(t, sketch.IsEstimationMode())
	assert.Equal(t, 1.0, sketch.Theta())
	assert.Equal(t, 2000.0, sketch.Estimate())
	lb, err := sketch.LowerBound(1)
	assert.NoError(t, err)
	assert.Equal(t, 2000.0, lb)
	ub, err := sketch.UpperBound(1)
	assert.NoError(t, err)
	assert.Equal(t, 2000.0, ub)
	assert.False(t, sketch.IsOrdered())

	sketch.Reset()
	assert.True(t, sketch.IsEmpty())
	assert.False(t, sketch.IsEstimationMode())
	assert.Equal(t, 0.0, sketch.Estimate())
	lb, err = sketch.LowerBound(1)
	assert.NoError(t, err)
	assert.Equal(t, 0.0, lb)
	ub, err = sketch.UpperBound(1)
	assert.NoError(t, err)
	assert.Equal(t, 0.0, ub)
	assert.True(t, sketch.IsOrdered())
}

func TestUpdateSketch_Estimation(t *testing.T) {
	lgK := uint8(5)
	sketch, err := NewUpdateSketch[*int32Summary, int32](
		newInt32Summary,
		WithUpdateSketchLgK(lgK),
		WithUpdateSketchResizeFactor(theta.ResizeX2),
	)
	assert.NoError(t, err)

	n := 200
	for i := 0; i < n; i++ {
		assertUpdate(t, sketch.UpdateString(fmt.Sprintf("key%d", i), 1))
	}

	assert.False(t, sketch.IsEmpty())
	assert.True(t, sketch.IsEstimationMode())
	assert.Less(t, sketch.Theta(), 1.0)

	estimate := sketch.Estimate()
	lb, err := sketch.LowerBound(1)
	assert.NoError(t, err)
	assert.LessOrEqual(t, lb, estimate)
	ub, err := sketch.UpperBound(1)
	assert.NoError(t, err)
	assert.GreaterOrEqual(t, ub, estimate)

	k := uint32(1) << lgK
	assert.GreaterOrEqual(t, sketch.NumRetained(), k)

	sketch.Trim()
	assert.Equal(t, k, sketch.NumRetained())
}

func TestUpdateSketch_FloatSummaryWithDifferentKeyTypes(t *testing.T) {
	sketch, err := NewUpdateSketch[*float64Summary, float64](newFloat64Summary)
	assert.NoError(t, err)

	err = sketch.UpdateInt64(100, 1.0)
	assert.NoError(t, err)

	err = sketch.UpdateUint32(200, 2.0)
	assert.NoError(t, err)

	err = sketch.UpdateInt32(42, 3.0)
	assert.NoError(t, err)

	err = sketch.UpdateString("hello", 4.0)
	assert.NoError(t, err)

	err = sketch.UpdateBytes([]byte{1, 2, 3}, 5.0)
	assert.NoError(t, err)

	err = sketch.UpdateFloat64(3.14159, 6.0)
	assert.NoError(t, err)

	err = sketch.UpdateFloat32(2.718, 7.0)
	assert.NoError(t, err)

	assert.Equal(t, uint32(7), sketch.NumRetained())
	assert.Equal(t, 7.0, sketch.Estimate())

	total := 0.0
	for _, summary := range sketch.All() {
		total += summary.value
	}
	assert.Equal(t, 28.0, total) // 1+2+3+4+5+6+7 = 28
}

func TestUpdateSketch_Filter(t *testing.T) {
	t.Run("Empty Sketch", func(t *testing.T) {
		sketch, err := NewUpdateSketch[*int32Summary, int32](newInt32Summary)
		assert.NoError(t, err)

		got, err := sketch.Filter(func(summary *int32Summary) bool {
			return true
		})
		assert.NoError(t, err)

		assert.True(t, got.IsEmpty())
		assert.True(t, got.IsOrdered())
		assert.Empty(t, sketch.NumRetained())
	})

	t.Run("Exact Mode", func(t *testing.T) {
		sketch, err := NewUpdateSketch[*int32Summary, int32](newInt32Summary)
		assert.NoError(t, err)
		err = sketch.UpdateInt64(1, 1)
		assert.NoError(t, err)
		err = sketch.UpdateInt64(1, 1)
		assert.NoError(t, err)
		err = sketch.UpdateInt64(2, 1)
		assert.NoError(t, err)
		err = sketch.UpdateInt64(2, 1)
		assert.NoError(t, err)
		err = sketch.UpdateInt64(3, 1)
		assert.NoError(t, err)

		got, err := sketch.Filter(func(summary *int32Summary) bool {
			return summary.value > 1
		})
		assert.NoError(t, err)

		assert.False(t, got.IsEmpty())
		assert.False(t, got.IsOrdered())
		assert.False(t, got.IsEstimationMode())
		assert.Equal(t, uint32(2), got.NumRetained())
	})

	t.Run("Estimation Mode", func(t *testing.T) {
		sketch, err := NewUpdateSketch[*int32Summary, int32](newInt32Summary)
		assert.NoError(t, err)
		err = sketch.UpdateInt64(1, 1)
		assert.NoError(t, err)
		err = sketch.UpdateInt64(1, 1)
		assert.NoError(t, err)
		err = sketch.UpdateInt64(2, 1)
		assert.NoError(t, err)
		err = sketch.UpdateInt64(2, 1)
		assert.NoError(t, err)
		err = sketch.UpdateInt64(3, 1)
		assert.NoError(t, err)
		for i := 0; i < 10000; i++ {
			_ = sketch.UpdateInt64(int64(i), 1)
		}

		got, err := sketch.Filter(func(summary *int32Summary) bool {
			return summary.value > 2
		})
		assert.NoError(t, err)

		assert.False(t, got.IsEmpty())
		assert.False(t, got.IsOrdered())
		assert.True(t, got.IsEstimationMode())
		assert.Equal(t, uint32(2), got.NumRetained())
	})
}

func TestUpdateSketch_MinLgK(t *testing.T) {
	_, err := NewUpdateSketch[*int32Summary, int32](newInt32Summary, WithUpdateSketchLgK(theta.MinLgK-1))
	assert.ErrorContains(t, err, "lg_k must not be less than")

	sketch, err := NewUpdateSketch[*int32Summary, int32](newInt32Summary, WithUpdateSketchLgK(4))
	require.NoError(t, err)

	const n = 10000
	var maxRetained uint32
	for i := 0; i < n; i++ {
		assertUpdate(t, sketch.UpdateInt64(int64(i), 1))
		maxRetained = max(maxRetained, sketch.NumRetained())
	}
	assert.True(t, sketch.IsEstimationMode())
	assert.Less(t, sketch.Theta(), 1.0)
	// the table has 32 slots, so between rebuilds it holds more than the nominal 16 entries
	assert.Greater(t, maxRetained, uint32(16))
	assert.LessOrEqual(t, maxRetained, uint32(32))

	lb, err := sketch.LowerBound(2)
	assert.NoError(t, err)
	assert.LessOrEqual(t, lb, float64(n))
	ub, err := sketch.UpperBound(2)
	assert.NoError(t, err)
	assert.GreaterOrEqual(t, ub, float64(n))

	sketch.Trim()
	assert.Equal(t, uint32(16), sketch.NumRetained())

	compact, err := sketch.Compact(true)
	require.NoError(t, err)
	var buf bytes.Buffer
	encoder := NewEncoder[*int32Summary](&buf, int32SummaryWriter)
	require.NoError(t, encoder.Encode(compact))
	decoded, err := Decode[*int32Summary](buf.Bytes(), theta.DefaultSeed, int32SummaryReader)
	require.NoError(t, err)
	assert.Equal(t, compact.NumRetained(), decoded.NumRetained())
	assert.Equal(t, compact.Estimate(), decoded.Estimate())
}

func TestStartingTableSize(t *testing.T) {
	// lgK+1 reduced by whole resize steps (x8 by default), but never below 5
	for _, tc := range []struct{ lgK, lgCurSize uint8 }{{4, 5}, {5, 6}, {12, 7}} {
		t.Run(fmt.Sprintf("lgK=%d", tc.lgK), func(t *testing.T) {
			sketch, err := NewUpdateSketch[*int32Summary, int32](newInt32Summary, WithUpdateSketchLgK(tc.lgK))
			require.NoError(t, err)
			assert.Equal(t, tc.lgCurSize, sketch.table.lgCurSize, "update sketch")
			for i := 0; i < 1000; i++ {
				assertUpdate(t, sketch.UpdateInt64(int64(i), 1))
			}
			sketch.Reset()
			assert.Equal(t, tc.lgCurSize, sketch.table.lgCurSize, "update sketch after reset")

			aon, err := NewArrayOfNumbersUpdateSketch[float64](2, WithUpdateSketchLgK(tc.lgK))
			require.NoError(t, err)
			assert.Equal(t, tc.lgCurSize, aon.table.lgCurSize, "array of numbers update sketch")

			union, err := NewUnion[*int32Summary](&unionSumPolicy{}, WithUnionLgK(tc.lgK))
			require.NoError(t, err)
			assert.Equal(t, tc.lgCurSize, union.hashtable.lgCurSize, "union")

			mergeUnion, err := NewUnionWithSummaryMergeFunc[*int32Summary](
				func(a, b *int32Summary) *int32Summary { return a }, WithUnionLgK(tc.lgK),
			)
			require.NoError(t, err)
			assert.Equal(t, tc.lgCurSize, mergeUnion.hashtable.lgCurSize, "union with merge func")

			aonUnion, err := NewArrayOfNumbersSketchUnion[float64](&arrayOfNumbersUnionSumPolicy[float64]{}, 2, WithUnionLgK(tc.lgK))
			require.NoError(t, err)
			assert.Equal(t, tc.lgCurSize, aonUnion.hashtable.lgCurSize, "array of numbers union")
		})
	}
}

type keyUpdater[V any] interface {
	UpdateInt32(key int32, value V) error
	UpdateInt16(key int16, value V) error
	UpdateInt8(key int8, value V) error
	UpdateUint8(key uint8, value V) error
	UpdateUint16(key uint16, value V) error
	UpdateUint32(key uint32, value V) error
	UpdateUint64(key uint64, value V) error
	UpdateString(key string, value V) error
}

func testHashMatchesJava[U keyUpdater[V], V any](t *testing.T, value V, newSketch func() (U, error), hashes func(s U) []uint64) {
	t.Helper()
	tests := []struct {
		name   string
		update func(s U) error
		hash   uint64
	}{
		{"int32 5", func(s U) error { return s.UpdateInt32(5, value) }, 0x14cc9146727332bd},
		{"int32 0", func(s U) error { return s.UpdateInt32(0, value) }, 0x204480c8ee616be5},
		{"int32 -5", func(s U) error { return s.UpdateInt32(-5, value) }, 0x3ec8a6da436be124},
		{"int16 -5", func(s U) error { return s.UpdateInt16(-5, value) }, 0x3ec8a6da436be124},
		{"int8 -5", func(s U) error { return s.UpdateInt8(-5, value) }, 0x3ec8a6da436be124},
		{"uint8 200", func(s U) error { return s.UpdateUint8(200, value) }, 0x11e7b7dc17a6b32b},
		{"uint16 40000", func(s U) error { return s.UpdateUint16(40000, value) }, 0x607c232ccd201367},
		{"uint32 3000000000", func(s U) error { return s.UpdateUint32(3000000000, value) }, 0x33e1f3b1541fc8c0},
		{"uint64 3000000000", func(s U) error { return s.UpdateUint64(3000000000, value) }, 0x0e475718380ede7d},
		{"string", func(s U) error { return s.UpdateString("test", value) }, 0x1fbe864d58e288b2},
		{"string longer than 16 bytes", func(s U) error { return s.UpdateString("a longer string than 16 bytes", value) }, 0x2ed32dd65303fc2e},
		{"string non-ASCII", func(s U) error { return s.UpdateString("가나다", value) }, 0x5a4a073f403e2fb6},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sketch, err := newSketch()
			assert.NoError(t, err)
			assert.NoError(t, tt.update(sketch))
			assert.Equal(t, []uint64{tt.hash}, hashes(sketch))
		})
	}
}

func TestUpdateSketch_HashMatchesJava(t *testing.T) {
	testHashMatchesJava(t, 1,
		func() (*UpdateSketch[*int32Summary, int32], error) {
			return NewUpdateSketch[*int32Summary, int32](newInt32Summary)
		},
		func(s *UpdateSketch[*int32Summary, int32]) []uint64 {
			var hashes []uint64
			for hash := range s.All() {
				hashes = append(hashes, hash)
			}
			return hashes
		})
}
