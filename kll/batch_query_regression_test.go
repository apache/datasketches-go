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

package kll

import (
	"math"
	"math/rand"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/apache/datasketches-go/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func laneKLLTestLess(a, b int64) bool { return a < b }

func laneBuildTestKLL(t *testing.T, k uint16, m uint8, n int, seed int64) *ItemsSketch[int64] {
	t.Helper()
	sk, err := NewKllItemsSketch[int64](k, m, laneKLLTestLess, common.ItemSketchLongSerDe{})
	require.NoError(t, err)
	sk.deterministicOffsetForTest = true
	rng := rand.New(rand.NewSource(seed))
	maxV := int64(2*n + 7)
	for i := 0; i < n; i++ {
		if rng.Intn(4) == 0 {
			sk.Update(int64(rng.Intn(12)))
		} else {
			sk.Update(rng.Int63n(maxV + 1))
		}
	}
	return sk
}

func laneRankRef(t *testing.T, sk *ItemsSketch[int64], items []int64, inclusive bool) []float64 {
	t.Helper()
	out := make([]float64, len(items))
	for i, item := range items {
		var err error
		out[i], err = sk.GetRank(item, inclusive)
		require.NoError(t, err)
	}
	return out
}

func laneQuantileRef(t *testing.T, sk *ItemsSketch[int64], ranks []float64, inclusive bool) []int64 {
	t.Helper()
	out := make([]int64, len(ranks))
	for i, rank := range ranks {
		var err error
		out[i], err = sk.GetQuantile(rank, inclusive)
		require.NoError(t, err)
	}
	return out
}

func TestLaneKLLBatchMatchesSingleQueries(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	for _, n := range []int{1, 3, 17, 80, 300, 1200} {
		for _, k := range []uint16{20, 50, 200} {
			sk := laneBuildTestKLL(t, k, 8, n, int64(n*100+int(k)))
			for _, inclusive := range []bool{false, true} {
				// GetRanks: sorted, reversed, constant and random inputs.
				base := make([]int64, 17)
				for i := range base {
					base[i] = rng.Int63n(int64(2*n + 15))
				}
				inputs := [][]int64{
					nil,
					{},
					append([]int64(nil), base...),
					func() []int64 {
						s := append([]int64(nil), base...)
						sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
						return s
					}(),
					func() []int64 {
						s := append([]int64(nil), base...)
						sort.Slice(s, func(i, j int) bool { return s[i] > s[j] })
						return s
					}(),
					make([]int64, 128),
					append([]int64{-1000, -1, 0}, base...),
					func() []int64 {
						s := make([]int64, 300)
						for i := range s {
							s[i] = int64(i) * int64(2*n+15) / int64(len(s))
						}
						return s
					}(),
				}
				for _, items := range inputs {
					got, err := sk.GetRanks(items, inclusive)
					require.NoError(t, err)
					want := laneRankRef(t, sk, items, inclusive)
					assert.Equal(t, want, got, "GetRanks n=%d k=%d inclusive=%v len=%d", n, k, inclusive, len(items))
					if len(items) == 0 {
						assert.NotNil(t, got)
					}
				}

				// GetQuantiles: sorted, reversed, duplicate and random ranks plus edge ranks.
				rankSets := [][]float64{
					nil,
					{},
					{0, 0.1, 0.25, 0.5, 0.75, 0.9, 1},
					{0, 0.0001, 1.0 / 3.0, 0.5000001, 0.999999, 1, 1},
					{1, 0.9999999999, 0.5, 0, 0.5, math.SmallestNonzeroFloat64},
				}
				for _, m := range []int{16, 128, 1024} {
					sortedRanks := make([]float64, m)
					for i := range sortedRanks {
						sortedRanks[i] = float64(i) / float64(m)
					}
					rev := append([]float64(nil), sortedRanks...)
					sort.Sort(sort.Reverse(sort.Float64Slice(rev)))
					randRanks := append([]float64(nil), sortedRanks...)
					rng.Shuffle(len(randRanks), func(i, j int) { randRanks[i], randRanks[j] = randRanks[j], randRanks[i] })
					rankSets = append(rankSets, sortedRanks, rev, randRanks)
				}
				for _, ranks := range rankSets {
					got, err := sk.GetQuantiles(ranks, inclusive)
					require.NoError(t, err)
					want := laneQuantileRef(t, sk, ranks, inclusive)
					assert.Equal(t, want, got, "GetQuantiles n=%d k=%d inclusive=%v len=%d", n, k, inclusive, len(ranks))
					if len(ranks) == 0 {
						assert.NotNil(t, got)
					}
				}

				// Invalid ranks must return a nil slice and the same error from the first invalid rank.
				for _, bad := range []float64{math.NaN(), -0.01, 1.01, math.Inf(-1), math.Inf(1)} {
					ranks := []float64{0.1, 0.5, 0.9}
					ranks[1] = bad
					got, err := sk.GetQuantiles(ranks, inclusive)
					assert.Nil(t, got)
					require.Error(t, err)
					assert.Contains(t, err.Error(), "rank must be between 0 and 1 inclusive")
				}

				// GetCDF/GetPMF over increasing split points, including > retained count.
				for _, m := range []int{0, 1, 2, 16, 128, 1024, 2048} {
					sps := make([]int64, m)
					span := int64(2*n + 20)
					if int64(m) > span {
						span = int64(m) + 1
					}
					for i := range sps {
						sps[i] = int64(i)*span/int64(m+1) - 3
					}
					cdf, err := sk.GetCDF(sps, inclusive)
					require.NoError(t, err)
					require.Len(t, cdf, m+1)
					var sum float64
					for i, sp := range sps {
						want, err := sk.GetRank(sp, inclusive)
						require.NoError(t, err)
						assert.Equal(t, math.Float64bits(want), math.Float64bits(cdf[i]), "CDF n=%d k=%d m=%d i=%d inclusive=%v", n, k, m, i, inclusive)
						sum = want
					}
					_ = sum
					assert.Equal(t, math.Float64bits(1.0), math.Float64bits(cdf[m]))
					pmf, err := sk.GetPMF(sps, inclusive)
					require.NoError(t, err)
					require.Len(t, pmf, m+1)
					prev := 0.0
					for i := 0; i <= m; i++ {
						want := cdf[i] - prev
						if i == 0 {
							want = cdf[0]
						}
						assert.Equal(t, math.Float64bits(want), math.Float64bits(pmf[i]), "PMF n=%d k=%d m=%d i=%d inclusive=%v", n, k, m, i, inclusive)
						prev = cdf[i]
					}
				}
				// Invalid split points.
				_, err := sk.GetCDF([]int64{2, 2}, inclusive)
				assert.Error(t, err)
				_, err = sk.GetCDF([]int64{3, 2}, inclusive)
				assert.Error(t, err)
				_, err = sk.GetPMF([]int64{3, 2}, inclusive)
				assert.Error(t, err)

				// Partition boundaries for small and large partition counts.
				for _, num := range []int{1, 2, 7, 64, 1024} {
					pb, err := sk.GetPartitionBoundaries(num, inclusive)
					require.NoError(t, err)
					ranks, err := evenlySpacedDoubles(0, 1.0, num+1)
					require.NoError(t, err)
					want := laneQuantileRef(t, sk, ranks, inclusive)
					assert.Equal(t, want, pb.GetBoundaries(), "PartitionBoundaries n=%d k=%d num=%d inclusive=%v", n, k, num, inclusive)
				}
			}
		}
	}
}

func TestLaneKLLPointerItemsNilValidation(t *testing.T) {
	less := func(a, b *int) bool {
		if a == nil {
			return b != nil
		}
		if b == nil {
			return false
		}
		return *a < *b
	}
	sk, err := NewKllItemsSketchWithDefault[*int](less, nil)
	require.NoError(t, err)
	vals := make([]int, 10)
	ptrs := make([]*int, 10)
	for i := range vals {
		vals[i] = i
		ptrs[i] = &vals[i]
		sk.Update(ptrs[i])
	}
	gotRanks, err := sk.GetRanks(ptrs, true)
	require.NoError(t, err)
	require.Len(t, gotRanks, 10)
	for i := range ptrs {
		want, err := sk.GetRank(ptrs[i], true)
		require.NoError(t, err)
		assert.Equal(t, want, gotRanks[i])
	}
	// A single nil split point and nil inside a list must be rejected.
	_, err = sk.GetCDF([]*int{nil}, true)
	assert.Error(t, err)
	_, err = sk.GetCDF([]*int{ptrs[0], nil}, true)
	assert.Error(t, err)
	_, err = sk.GetCDF([]*int{ptrs[0], ptrs[1]}, true)
	assert.NoError(t, err)
}

func TestLaneKLLFloatNaNQueries(t *testing.T) {
	less := func(a, b float64) bool { return a < b }
	sk, err := NewKllItemsSketchWithDefault[float64](less, common.ItemSketchDoubleSerDe{})
	require.NoError(t, err)
	sk.deterministicOffsetForTest = true
	for i := 0; i < 100; i++ {
		sk.Update(float64(i % 17))
	}
	sorted := make([]float64, 200) // enough to use the linear pass
	for i := range sorted {
		sorted[i] = float64(i)
	}
	for _, inclusive := range []bool{false, true} {
		for _, at := range []int{0, 100, 199} {
			items := slices.Clone(sorted)
			items[at] = math.NaN()
			got, err := sk.GetRanks(items, inclusive)
			assert.ErrorContains(t, err, "item must not be NaN")
			assert.Nil(t, got)
		}
		_, err = sk.GetCDF([]float64{math.NaN()}, inclusive)
		assert.ErrorContains(t, err, "not nil or NaN")
	}
}

// The comparator may treat different values as equal, so batches must not use
// the == operator.
func TestLaneKLLCustomComparator(t *testing.T) {
	less := func(a, b string) bool { return strings.ToLower(a) < strings.ToLower(b) }
	sk, err := NewKllItemsSketchWithDefault[string](less, common.ItemSketchStringSerDe{})
	require.NoError(t, err)
	retained := []string{"a", "B", "b", "C", "c", "D"}
	for _, item := range retained {
		sk.Update(item)
	}
	queries := []string{"A", "a", "b", "B", "c", "C", "d", "D", "e", "E"}
	for _, inclusive := range []bool{false, true} {
		want := make([]float64, len(queries))
		for i, q := range queries {
			for _, item := range retained {
				if less(item, q) || inclusive && !less(q, item) {
					want[i] += 1.0 / 6
				}
			}
		}
		got, err := sk.GetRanks(queries, inclusive)
		require.NoError(t, err)
		assert.InDeltaSlice(t, want, got, 1e-9)
		// A single query and a reversed batch take the shared search path.
		single, err := sk.GetRanks([]string{"C"}, inclusive)
		require.NoError(t, err)
		assert.InDelta(t, want[5], single[0], 1e-9)
		reversed := slices.Clone(queries)
		slices.Reverse(reversed)
		slices.Reverse(want)
		got, err = sk.GetRanks(reversed, inclusive)
		require.NoError(t, err)
		assert.InDeltaSlice(t, want, got, 1e-9)
	}
}
