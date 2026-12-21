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

package quantiles

import (
	"math"
	"math/rand"
	"sort"
	"testing"

	"github.com/apache/datasketches-go/internal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func laneLegacyRank64(qs []int64, cw []int64, n int64, quantile int64, inclusive bool) float64 {
	crit := internal.InequalityLT
	if inclusive {
		crit = internal.InequalityLE
	}
	index, _ := internal.FindWithInequality(qs, 0, len(qs)-1, quantile, crit, func(a, b int64) bool { return a < b })
	if index == -1 {
		return 0
	}
	return float64(cw[index]) / float64(n)
}

func laneLegacyQuantile64(qs []int64, cw []int64, rank float64, inclusive bool) int64 {
	naturalRank := laneNaturalRank(rank, uint64(cw[len(cw)-1]), inclusive)
	crit := internal.InequalityGT
	if inclusive {
		crit = internal.InequalityGE
	}
	index, _ := internal.FindWithInequality(cw, 0, len(cw)-1, naturalRank, crit, func(a, b int64) bool { return a < b })
	if index == -1 {
		return qs[len(qs)-1]
	}
	return qs[index]
}

func laneNaturalRank(normalizedRank float64, totalN uint64, inclusive bool) int64 {
	naturalRank := normalizedRank * float64(totalN)
	if totalN <= 1e7 {
		naturalRank = math.Round(naturalRank*1e7) / 1e7
	}
	if inclusive {
		return int64(math.Ceil(naturalRank))
	}
	return int64(math.Floor(naturalRank))
}

func TestLaneNumericSortedViewMatchesLegacyQueries(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	for tc := 0; tc < 200; tc++ {
		m := 1 + rng.Intn(80)
		qs := make([]int64, m)
		cw := make([]int64, m)
		cur := int64(-20)
		cum := int64(0)
		for i := 0; i < m; i++ {
			if i > 0 {
				cur += int64(1 + rng.Intn(4))
			}
			qs[i] = cur
			cum += int64(1 + rng.Intn(5))
			cw[i] = cum
		}
		view := NewNumericSortedView(append([]int64(nil), qs...), append([]int64(nil), cw...), cum, qs[m-1], qs[0])
		for _, inclusive := range []bool{false, true} {
			for q := qs[0] - 3; q <= qs[m-1]+3; q += 2 {
				got, err := view.Rank(q, inclusive)
				require.NoError(t, err)
				want := laneLegacyRank64(qs, cw, cum, q, inclusive)
				assert.Equal(t, math.Float64bits(want), math.Float64bits(got), "Rank tc=%d q=%d inclusive=%v", tc, q, inclusive)
			}
			ranks := make([]float64, 0, 32)
			for i := 0; i <= 30; i++ {
				ranks = append(ranks, float64(i)/30.0)
			}
			rng.Shuffle(len(ranks), func(i, j int) { ranks[i], ranks[j] = ranks[j], ranks[i] })
			for _, r := range ranks {
				got, err := view.Quantile(r, inclusive)
				require.NoError(t, err)
				want := laneLegacyQuantile64(qs, cw, r, inclusive)
				assert.Equal(t, want, got, "Quantile tc=%d rank=%v inclusive=%v", tc, r, inclusive)
			}
		}
	}

	// CDF/PMF batch equality for large batches and legacy single-point loop.
	qs := []int64{-5, -1, 0, 3, 3, 8, 12, 20, 21, 30}
	weights := []int64{1, 2, 1, 3, 2, 1, 4, 1, 2, 1}
	view, _ := buildInt64NumericSortedView(qs, weights)
	cw := view.CumulativeWeights()
	fullQs := view.Quantiles()
	totalN := view.N()
	for _, inclusive := range []bool{false, true} {
		for _, m := range []int{0, 1, 2, 16, 128, 1024} {
			sps := make([]int64, m)
			span := int64(40)
			if int64(m+1) > span {
				span = int64(m) + 1
			}
			for i := range sps {
				sps[i] = int64(i)*span/int64(m+1) - 10
			}
			cdf, err := view.CDF(sps, inclusive)
			require.NoError(t, err)
			require.Len(t, cdf, m+1)
			for i, sp := range sps {
				want := laneLegacyRank64(fullQs, cw, totalN, sp, inclusive)
				assert.Equal(t, math.Float64bits(want), math.Float64bits(cdf[i]), "CDF m=%d i=%d incl=%v", m, i, inclusive)
			}
			assert.Equal(t, 1.0, cdf[m])
			pmf, err := view.PMF(sps, inclusive)
			require.NoError(t, err)
			require.Len(t, pmf, m+1)
			prev := 0.0
			for i := 0; i <= m; i++ {
				want := cdf[i] - prev
				if i == 0 {
					want = cdf[0]
				}
				assert.Equal(t, math.Float64bits(want), math.Float64bits(pmf[i]))
				prev = cdf[i]
			}
		}
		// Invalid split points.
		_, err := view.CDF([]int64{2, 1}, inclusive)
		assert.Error(t, err)
		_, err = view.CDF([]int64{2, 2}, inclusive)
		assert.Error(t, err)
	}
}

func TestLaneNumericSortedViewNaNAndEmptyCorners(t *testing.T) {
	view := NewNumericSortedView([]float64{1, 2, 3, 4}, []int64{1, 2, 3, 4}, 4, 4, 1)
	for _, inclusive := range []bool{false, true} {
		crit := internal.InequalityLT
		if inclusive {
			crit = internal.InequalityLE
		}
		index, _ := internal.FindWithInequality[float64](view.quantiles, 0, len(view.quantiles)-1, math.NaN(), crit, func(a, b float64) bool { return a < b })
		want := 0.0
		if index != -1 {
			want = float64(view.cumWeights[index]) / 4.0
		}
		got, err := view.Rank(math.NaN(), inclusive)
		require.NoError(t, err)
		assert.Equal(t, math.Float64bits(want), math.Float64bits(got))
	}

	empty := newEmptyNumericSortedView()
	cdf, err := empty.CDF([]int64{}, true)
	require.NoError(t, err)
	assert.Equal(t, []float64{1.0}, cdf)
	_, err = empty.CDF([]int64{1}, true)
	assert.ErrorIs(t, err, ErrEmpty)
	_, err = empty.CDF([]int64{math.MaxInt64, math.MinInt64}, true)
	assert.Error(t, err) // split point validation still comes first
}

func TestLaneNumericSortedViewSortedInputs(t *testing.T) {
	// Ensure sorting a copy of split points produced by the caller is irrelevant:
	// CDF requires sorted input, while batch query tests cover unsorted inputs elsewhere.
	quantiles := []int64{1, 2, 3, 4, 5}
	cumWeights := []int64{1, 2, 4, 7, 10}
	view := NewNumericSortedView(append([]int64(nil), quantiles...), append([]int64(nil), cumWeights...), 10, 5, 1)
	sps := make([]int64, 1000)
	for i := range sps {
		sps[i] = int64(i)
	}
	spsCopy := append([]int64(nil), sps...)
	sort.Slice(spsCopy, func(i, j int) bool { return spsCopy[i] < spsCopy[j] })
	assert.Equal(t, sps, spsCopy)
	for _, inclusive := range []bool{false, true} {
		cdf, err := view.CDF(sps, inclusive)
		require.NoError(t, err)
		single := make([]float64, len(sps))
		for i, sp := range sps {
			single[i], err = view.Rank(sp, inclusive)
			require.NoError(t, err)
		}
		assert.Equal(t, single, cdf[:len(sps)])
	}
}
