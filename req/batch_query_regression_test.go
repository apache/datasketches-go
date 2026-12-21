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

package req

import (
	"math"
	"math/rand"
	"sort"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func laneBuildTestREQ(t *testing.T, k int, hra bool, n int, seed int64) *Sketch {
	t.Helper()
	sk, err := NewSketch(WithK(k), WithHighRankAccuracyMode(hra))
	require.NoError(t, err)
	rng := rand.New(rand.NewSource(seed))
	for i := 0; i < n; i++ {
		var v float32
		switch rng.Intn(6) {
		case 0:
			v = float32(rng.Intn(8))
		case 1:
			v = float32(-rng.Intn(10))
		default:
			v = float32(rng.Intn(10*n+20)) / 3.0
		}
		require.NoError(t, sk.Update(v))
	}
	return sk
}

func TestLaneREQBatchMatchesSingles(t *testing.T) {
	rng := rand.New(rand.NewSource(99))
	for _, n := range []int{1, 5, 40, 250, 1500} {
		for _, k := range []int{12, 40, 100} {
			for _, hra := range []bool{false, true} {
				sk := laneBuildTestREQ(t, k, hra, n, int64(n*100+k))
				for _, incl := range []bool{false, true} {
					var opts []SearchCriteriaOptionFunc
					if !incl {
						opts = []SearchCriteriaOptionFunc{WithExclusiveSearch()}
					}
					// Ranks: sorted, reverse, duplicate, random plus thresholds.
					base := make([]float32, 25)
					for i := range base {
						base[i] = float32(rng.Intn(10*n+40))/3.0 - 5
					}
					inputs := [][]float32{
						nil,
						{},
						append([]float32(nil), base...),
						func() []float32 {
							s := append([]float32(nil), base...)
							sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
							return s
						}(),
						func() []float32 {
							s := append([]float32(nil), base...)
							sort.Slice(s, func(i, j int) bool { return s[i] > s[j] })
							return s
						}(),
						make([]float32, 128),
						{-100, -1, 0, float32(n), float32(10*n + 20)},
					}
					for _, m := range []int{16, 128, 1024, 2048} {
						sorted := make([]float32, m)
						for i := range sorted {
							sorted[i] = float32(i) * float32(10*n+20) / float32(m)
						}
						randItems := append([]float32(nil), sorted...)
						rng.Shuffle(len(randItems), func(i, j int) { randItems[i], randItems[j] = randItems[j], randItems[i] })
						inputs = append(inputs, sorted, randItems)
					}
					for _, items := range inputs {
						got, err := sk.Ranks(items, opts...)
						require.NoError(t, err)
						want := make([]float64, len(items))
						for i, q := range items {
							want[i], err = sk.Rank(q, opts...)
							require.NoError(t, err)
						}
						assert.Equal(t, want, got, "Ranks n=%d k=%d hra=%v incl=%v len=%d", n, k, hra, incl, len(items))
						if len(items) == 0 {
							assert.NotNil(t, got)
						}
					}
					// Ranks error cases.
					for _, bad := range []float32{float32(math.NaN()), float32(math.Inf(1)), float32(math.Inf(-1))} {
						items := []float32{1, 2, 3}
						items[1] = bad
						got, err := sk.Ranks(items, opts...)
						assert.Nil(t, got)
						require.Error(t, err)
						if math.IsNaN(float64(bad)) {
							assert.Contains(t, err.Error(), "quantile must not be NaN")
						} else {
							assert.Contains(t, err.Error(), "quantile must be finite")
						}
					}

					// Quantiles: sorted, reverse, duplicate, random, edges.
					rankSets := [][]float64{
						nil,
						{},
						{0, 0.1, 0.25, 0.5, 0.75, 0.9, 1},
						{0, 0.0001, 1.0 / 3.0, 0.5000001, 0.999999, 1, 1},
						{1, 0.9999999999, 0.5, 0, 0.5, math.SmallestNonzeroFloat64},
					}
					for _, m := range []int{16, 128, 1024, 2048} {
						sorted := make([]float64, m)
						for i := range sorted {
							sorted[i] = float64(i) / float64(m)
						}
						rev := append([]float64(nil), sorted...)
						sort.Sort(sort.Reverse(sort.Float64Slice(rev)))
						randRanks := append([]float64(nil), sorted...)
						rng.Shuffle(len(randRanks), func(i, j int) { randRanks[i], randRanks[j] = randRanks[j], randRanks[i] })
						rankSets = append(rankSets, sorted, rev, randRanks)
					}
					for _, ranks := range rankSets {
						got, err := sk.Quantiles(ranks, opts...)
						require.NoError(t, err)
						want := make([]float32, len(ranks))
						for i, r := range ranks {
							want[i], err = sk.Quantile(r, opts...)
							require.NoError(t, err)
						}
						assert.Equal(t, want, got, "Quantiles n=%d k=%d hra=%v incl=%v len=%d", n, k, hra, incl, len(ranks))
						if len(ranks) == 0 {
							assert.NotNil(t, got)
						}
					}
					for _, bad := range []float64{math.NaN(), -0.01, 1.01, math.Inf(-1), math.Inf(1)} {
						ranks := []float64{0.1, 0.5, 0.9}
						ranks[1] = bad
						got, err := sk.Quantiles(ranks, opts...)
						assert.Nil(t, got)
						require.Error(t, err)
						assert.Contains(t, err.Error(), "rank must be between 0 and 1 inclusive")
					}

					// CDF/PMF over increasing split points including larger batches.
					for _, m := range []int{0, 1, 2, 16, 128, 1024, 2048} {
						sps := make([]float32, m)
						span := float32(10*n + 25)
						for i := range sps {
							sps[i] = float32(i)*span/float32(m+1) - 10
						}
						cdf, err := sk.CDF(sps, incl)
						require.NoError(t, err)
						require.Len(t, cdf, m+1)
						for i, sp := range sps {
							want, err := sk.Rank(sp, opts...)
							require.NoError(t, err)
							assert.Equal(t, math.Float64bits(want), math.Float64bits(cdf[i]), "CDF n=%d k=%d hra=%v m=%d i=%d incl=%v", n, k, hra, m, i, incl)
						}
						assert.Equal(t, math.Float64bits(1.0), math.Float64bits(cdf[m]))
						pmf, err := sk.PMF(sps, opts...)
						require.NoError(t, err)
						require.Len(t, pmf, m+1)
						prev := 0.0
						for i := 0; i <= m; i++ {
							want := cdf[i] - prev
							if i == 0 {
								want = cdf[0]
							}
							assert.Equal(t, math.Float64bits(want), math.Float64bits(pmf[i]), "PMF n=%d k=%d hra=%v m=%d i=%d incl=%v", n, k, hra, m, i, incl)
							prev = cdf[i]
						}
					}
					// Invalid split points and NaN handling.
					_, err := sk.CDF([]float32{2, 2}, incl)
					assert.Error(t, err)
					_, err = sk.CDF([]float32{3, 2}, incl)
					assert.Error(t, err)
					_, err = sk.PMF([]float32{3, 2}, opts...)
					assert.Error(t, err)
					_, err = sk.CDF([]float32{float32(math.NaN())}, incl)
					assert.Error(t, err)
					_, err = sk.PMF([]float32{float32(math.NaN())}, opts...)
					assert.Error(t, err)
				}
			}
		}
	}
}

func TestLaneREQEmptySketchErrors(t *testing.T) {
	sk, err := NewSketch()
	require.NoError(t, err)
	for _, opts := range [][]SearchCriteriaOptionFunc{nil, {WithExclusiveSearch()}} {
		_, err := sk.Ranks([]float32{1}, opts...)
		assert.ErrorIs(t, err, ErrEmpty)
		_, err = sk.Ranks(nil, opts...)
		assert.ErrorIs(t, err, ErrEmpty)
		_, err = sk.Quantiles([]float64{0.5}, opts...)
		assert.ErrorIs(t, err, ErrEmpty)
		_, err = sk.Quantiles(nil, opts...)
		assert.ErrorIs(t, err, ErrEmpty)
		_, err = sk.CDF([]float32{1}, true)
		assert.ErrorIs(t, err, ErrEmpty)
		_, err = sk.PMF([]float32{1}, opts...)
		assert.ErrorIs(t, err, ErrEmpty)
	}
}
