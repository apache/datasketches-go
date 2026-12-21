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
	"errors"
	"math/bits"
	"slices"
	"sort"

	"github.com/apache/datasketches-go/common"
	"github.com/apache/datasketches-go/internal"
	"github.com/apache/datasketches-go/internal/quantiles"
)

// batchSweepBeneficial reports whether one linear pass over the sorted view is
// expected to use fewer comparisons than a binary search per query.
func batchSweepBeneficial(numQueries, numRetained int) bool {
	if numQueries < 2 || numRetained < 2 {
		return false
	}
	return numQueries*bits.Len(uint(numRetained)) >= numQueries+numRetained
}

type ItemsSketchSortedView[C comparable] struct {
	quantiles  []C
	cumWeights []int64
	totalN     uint64
	maxItem    C
	minItem    C
	compareFn  common.CompareFn[C]
	isFloat    bool
}

func newItemsSketchSortedView[C comparable](sketch *ItemsSketch[C]) (*ItemsSketchSortedView[C], error) {
	if sketch.IsEmpty() {
		return nil, errors.New("empty sketch")
	}
	totalN := sketch.GetN()
	srcQuantiles := sketch.GetTotalItemsArray()
	srcLevels := sketch.levels
	srcNumLevels := sketch.numLevels
	maxItem, err := sketch.GetMaxItem()
	if err != nil {
		return nil, err
	}
	minItem, err := sketch.GetMinItem()
	if err != nil {
		return nil, err
	}

	if totalN == 0 {
		return nil, errors.New("empty sketch")
	}
	if !sketch.isLevelZeroSorted {
		subSlice := srcQuantiles[srcLevels[0]:srcLevels[1]]
		compareFn := sketch.compareFn
		sort.Slice(subSlice, func(a, b int) bool {
			return compareFn(subSlice[a], subSlice[b])
		})
	}
	numQuantiles := srcLevels[srcNumLevels] - srcLevels[0]

	quantiles, cumWeights := populateFromSketch(srcQuantiles, srcLevels, srcNumLevels, numQuantiles, sketch.compareFn)

	// Include exact endpoints missing after compaction. Each inserted endpoint takes
	// one unit of weight from its neighbor, preserving the total (as in Java IncludeMinMax).
	if sketch.compareFn(minItem, quantiles[0]) {
		quantiles = slices.Insert(quantiles, 0, minItem)
		cumWeights = slices.Insert(cumWeights, 0, 1)
	}
	if last := len(quantiles) - 1; sketch.compareFn(quantiles[last], maxItem) {
		quantiles = append(quantiles, maxItem)
		cumWeights = append(cumWeights, cumWeights[last])
		cumWeights[last]--
	}

	var zero C
	isFloat := false
	switch any(zero).(type) {
	case float32, float64:
		isFloat = true
	}
	return &ItemsSketchSortedView[C]{
		quantiles:  quantiles,
		cumWeights: cumWeights,
		totalN:     totalN,
		maxItem:    maxItem,
		minItem:    minItem,
		compareFn:  sketch.compareFn,
		isFloat:    isFloat,
	}, nil
}

func isNaNItem[C comparable](item C) bool {
	switch v := any(item).(type) {
	case float32:
		return v != v
	case float64:
		return v != v
	default:
		return false
	}
}

func (s *ItemsSketchSortedView[C]) GetRank(item C, inclusive bool) (float64, error) {
	if s.totalN == 0 {
		return 0, errors.New("empty sketch")
	}
	index := s.rankIndex(item, inclusive)
	if index < 0 {
		return 0, nil //EXCLUSIVE (LT) case: quantile <= minQuantile; INCLUSIVE (LE) case: quantile < minQuantile
	}
	return float64(s.cumWeights[index]) / float64(s.totalN), nil
}

// rankIndex returns the last quantile index satisfying the search criterion,
// or -1 if no quantile satisfies it.
func (s *ItemsSketchSortedView[C]) rankIndex(item C, inclusive bool) int {
	if s.isFloat && isNaNItem(item) {
		// Preserve the legacy search result for NaN queries, which are not
		// ordered by the comparison predicate.
		crit := internal.InequalityLT
		if inclusive {
			crit = internal.InequalityLE
		}
		index, _ := internal.FindWithInequality(s.quantiles, 0, len(s.quantiles)-1, item, crit, s.compareFn)
		return index
	}
	qs := s.quantiles
	less := s.compareFn
	lo, hi := 0, len(qs)
	if inclusive {
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if !less(item, qs[mid]) {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
	} else {
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			q := qs[mid]
			if !less(item, q) && item != q {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
	}
	return lo - 1
}

func (s *ItemsSketchSortedView[C]) getRanks(items []C, inclusive bool) []float64 {
	ranks := make([]float64, len(items))
	if len(items) == 0 {
		return ranks
	}
	less := s.compareFn
	// Both rank boundaries and binary search rely on a monotone predicate.
	// For a non-decreasing query sequence one pass over the sorted view
	// replaces one binary search per query.
	sorted := true
	for i := 1; i < len(items); i++ {
		if !less(items[i-1], items[i]) && items[i-1] != items[i] {
			sorted = false
			break
		}
	}
	qs := s.quantiles
	cumWeights := s.cumWeights
	totalN := float64(s.totalN)
	if !sorted || !batchSweepBeneficial(len(items), len(qs)) {
		for i, item := range items {
			if index := s.rankIndex(item, inclusive); index >= 0 {
				ranks[i] = float64(cumWeights[index]) / totalN
			}
		}
		return ranks
	}
	index := -1
	if inclusive {
		for i, item := range items {
			for index+1 < len(qs) && !less(item, qs[index+1]) {
				index++
			}
			if index >= 0 {
				ranks[i] = float64(cumWeights[index]) / totalN
			}
		}
	} else {
		for i, item := range items {
			for index+1 < len(qs) {
				q := qs[index+1]
				if less(item, q) || item == q {
					break
				}
				index++
			}
			if index >= 0 {
				ranks[i] = float64(cumWeights[index]) / totalN
			}
		}
	}
	return ranks
}

func (s *ItemsSketchSortedView[C]) GetQuantile(rank float64, inclusive bool) (C, error) {
	if s.totalN == 0 {
		var zero C
		return zero, errors.New("empty sketch")
	}
	err := quantiles.ValidateNormalizedRankBounds(rank)
	if err != nil {
		var zero C
		return zero, err
	}
	return s.quantiles[s.getQuantileIndex(rank, inclusive)], nil
}

func (s *ItemsSketchSortedView[C]) getQuantiles(ranks []float64, inclusive bool) ([]C, error) {
	out := make([]C, len(ranks))
	if len(ranks) == 0 {
		return out, nil
	}
	qs := s.quantiles
	cumWeights := s.cumWeights
	last := len(cumWeights) - 1
	if !batchSweepBeneficial(len(ranks), len(qs)) {
		for i, rank := range ranks {
			if err := quantiles.ValidateNormalizedRankBounds(rank); err != nil {
				return nil, err
			}
			out[i] = qs[s.getQuantileIndex(rank, inclusive)]
		}
		return out, nil
	}
	index := 0
	prevRank := 0.0
	for i, rank := range ranks {
		if err := quantiles.ValidateNormalizedRankBounds(rank); err != nil {
			return nil, err
		}
		if i > 0 && rank < prevRank {
			// Unsorted ranks fall back to per-rank binary search after validating
			// the remaining ranks in input order.
			for _, r := range ranks[i+1:] {
				if err := quantiles.ValidateNormalizedRankBounds(r); err != nil {
					return nil, err
				}
			}
			for j, r := range ranks {
				out[j] = qs[s.getQuantileIndex(r, inclusive)]
			}
			return out, nil
		}
		prevRank = rank
		naturalRank := quantiles.ComputeNaturalRank(rank, s.totalN, inclusive)
		if index <= last {
			if inclusive {
				for index <= last && cumWeights[index] < naturalRank {
					index++
				}
			} else {
				for index <= last && cumWeights[index] <= naturalRank {
					index++
				}
			}
		}
		if index <= last {
			out[i] = qs[index]
		} else {
			out[i] = qs[last]
		}
	}
	return out, nil
}

func (s *ItemsSketchSortedView[C]) GetPMF(splitPoints []C, inclusive bool) ([]float64, error) {
	buckets, err := s.GetCDF(splitPoints, inclusive)
	if err != nil {
		return nil, err
	}
	for i := len(buckets); i > 1; {
		i--
		buckets[i] -= buckets[i-1]
	}
	return buckets, nil
}

func (s *ItemsSketchSortedView[C]) GetCDF(splitPoints []C, inclusive bool) ([]float64, error) {
	if s.totalN == 0 {
		return nil, errors.New("empty sketch")
	}
	err := checkItems(splitPoints, s.compareFn)
	if err != nil {
		return nil, err
	}
	buckets := make([]float64, len(splitPoints)+1)
	qs := s.quantiles
	cumWeights := s.cumWeights
	less := s.compareFn
	totalN := float64(s.totalN)
	// checkItems guarantees strictly increasing split points, so the rank
	// index is monotone. Sweep for large batches and binary search otherwise.
	if batchSweepBeneficial(len(splitPoints), len(qs)) {
		index := -1
		if inclusive {
			for i, splitPoint := range splitPoints {
				for index+1 < len(qs) && !less(splitPoint, qs[index+1]) {
					index++
				}
				if index >= 0 {
					buckets[i] = float64(cumWeights[index]) / totalN
				}
			}
		} else {
			for i, splitPoint := range splitPoints {
				for index+1 < len(qs) {
					q := qs[index+1]
					if less(splitPoint, q) || splitPoint == q {
						break
					}
					index++
				}
				if index >= 0 {
					buckets[i] = float64(cumWeights[index]) / totalN
				}
			}
		}
	} else {
		for i, splitPoint := range splitPoints {
			if index := s.rankIndex(splitPoint, inclusive); index >= 0 {
				buckets[i] = float64(cumWeights[index]) / totalN
			}
		}
	}
	buckets[len(splitPoints)] = 1.0
	return buckets, nil
}

func (s *ItemsSketchSortedView[C]) Iterator() *ItemsSketchSortedViewIterator[C] {
	return newItemsSketchSortedViewIterator(s.quantiles, s.cumWeights)
}

func (s *ItemsSketchSortedView[C]) getQuantileIndex(rank float64, inclusive bool) int {
	naturalRank := quantiles.ComputeNaturalRank(rank, s.totalN, inclusive)
	cumWeights := s.cumWeights
	lo, hi := 0, len(cumWeights)
	if inclusive {
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if cumWeights[mid] >= naturalRank {
				hi = mid
			} else {
				lo = mid + 1
			}
		}
	} else {
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if cumWeights[mid] > naturalRank {
				hi = mid
			} else {
				lo = mid + 1
			}
		}
	}
	if lo == len(cumWeights) {
		return len(cumWeights) - 1
	}
	return lo
}

func (s *ItemsSketchSortedView[C]) GetNumRetained() int {
	return len(s.quantiles)
}

func (s *ItemsSketchSortedView[C]) GetPartitionBoundaries(numEquallySized int, inclusive bool) (*ItemsSketchPartitionBoundaries[C], error) {
	if s.totalN == 0 {
		return nil, errors.New("empty sketch")
	}
	evSpNormRanks, err := evenlySpacedDoubles(0, 1.0, numEquallySized+1)
	if err != nil {
		return nil, err
	}
	evSpQuantiles := make([]C, len(evSpNormRanks))
	evSpNatRanks := make([]int64, len(evSpNormRanks))
	cumWeights := s.cumWeights
	if batchSweepBeneficial(len(evSpNormRanks), len(cumWeights)) {
		last := len(cumWeights) - 1
		index := 0
		for i, rank := range evSpNormRanks {
			naturalRank := quantiles.ComputeNaturalRank(rank, s.totalN, inclusive)
			if index <= last {
				if inclusive {
					for index <= last && cumWeights[index] < naturalRank {
						index++
					}
				} else {
					for index <= last && cumWeights[index] <= naturalRank {
						index++
					}
				}
			}
			outIndex := index
			if outIndex > last {
				outIndex = last
			}
			evSpQuantiles[i] = s.quantiles[outIndex]
			evSpNatRanks[i] = cumWeights[outIndex]
		}
	} else {
		for i, rank := range evSpNormRanks {
			index := s.getQuantileIndex(rank, inclusive)
			evSpQuantiles[i] = s.quantiles[index]
			evSpNatRanks[i] = cumWeights[index]
		}
	}
	// The first boundary starts at the first stream item, even when ties give
	// the minimum a larger cumulative weight in the sorted view.
	evSpNatRanks[0] = 1
	return newItemsSketchPartitionBoundaries[C](s.totalN, evSpQuantiles, evSpNatRanks, evSpNormRanks, s.maxItem, s.minItem, inclusive)
}

func populateFromSketch[C comparable](srcQuantiles []C, levels []uint32, numLevels uint8, numQuantiles uint32, compareFn common.CompareFn[C]) ([]C, []int64) {
	quantiles := make([]C, numQuantiles)
	cumWeights := make([]int64, numQuantiles)
	myLevels := make([]uint32, numLevels+1)
	offset := levels[0]
	for i := uint32(0); i < numQuantiles; i++ {
		quantiles[i] = srcQuantiles[i+offset]
	}
	srcLevel := uint8(0)
	dstLevel := uint8(0)
	weight := int64(1)
	for srcLevel < numLevels {
		fromIndex := levels[srcLevel] - offset
		toIndex := levels[srcLevel+1] - offset // exclusive
		if fromIndex < toIndex {               // if equal, skip empty level
			for i := fromIndex; i < toIndex; i++ {
				cumWeights[i] = weight
			}
			myLevels[dstLevel] = fromIndex
			myLevels[dstLevel+1] = toIndex
			dstLevel++
		}
		srcLevel++
		weight *= 2
	}
	numLevels = dstLevel
	blockyTandemMergeSort(quantiles, cumWeights, myLevels, numLevels, compareFn) //create unit weights
	convertToCumulative(cumWeights)
	return quantiles, cumWeights
}

func blockyTandemMergeSort[C comparable](quantiles []C, weights []int64, levels []uint32, numLevels uint8, compareFn common.CompareFn[C]) {
	if numLevels <= 1 {
		return
	}

	// duplicate the input in preparation for the "ping-pong" copy reduction strategy.
	quantilesTmp := make([]C, len(quantiles))
	copy(quantilesTmp, quantiles)
	weightsTmp := make([]int64, len(weights))
	copy(weightsTmp, weights) // don't need the extra one here

	blockyTandemMergeSortRecursion(quantilesTmp, weightsTmp, quantiles, weights, levels, 0, numLevels, compareFn)
}

func blockyTandemMergeSortRecursion[C comparable](quantilesSrc []C, weightsSrc []int64, quantilesDst []C, weightsDst []int64, levels []uint32, startingLevel uint8, numLevels uint8, compareFn common.CompareFn[C]) {
	if numLevels <= 1 {
		return
	}
	numLevels1 := numLevels / 2
	numLevels2 := numLevels - numLevels1
	startingLevel1 := startingLevel
	startingLevel2 := startingLevel + numLevels1
	// swap roles of src and dst
	blockyTandemMergeSortRecursion[C](quantilesDst, weightsDst, quantilesSrc, weightsSrc, levels, startingLevel1, numLevels1, compareFn)
	blockyTandemMergeSortRecursion[C](quantilesDst, weightsDst, quantilesSrc, weightsSrc, levels, startingLevel2, numLevels2, compareFn)
	tandemMerge(quantilesSrc, weightsSrc, quantilesDst, weightsDst, levels, startingLevel1, numLevels1, startingLevel2, numLevels2, compareFn)
}

func tandemMerge[C comparable](quantilesSrc []C, weightsSrc []int64, quantilesDst []C, weightsDst []int64, levels []uint32, startingLevel1 uint8, numLevels1 uint8, startingLevel2 uint8, numLevels2 uint8, compareFn common.CompareFn[C]) {
	fromIndex1 := levels[startingLevel1]
	toIndex1 := levels[startingLevel1+numLevels1] // exclusive
	fromIndex2 := levels[startingLevel2]
	toIndex2 := levels[startingLevel2+numLevels2] // exclusive
	iSrc1 := fromIndex1
	iSrc2 := fromIndex2
	iDst := fromIndex1

	for iSrc1 < toIndex1 && iSrc2 < toIndex2 {
		if compareFn(quantilesSrc[iSrc1], quantilesSrc[iSrc2]) || quantilesSrc[iSrc1] == quantilesSrc[iSrc2] {
			quantilesDst[iDst] = quantilesSrc[iSrc1]
			weightsDst[iDst] = weightsSrc[iSrc1]
			iSrc1++
		} else {
			quantilesDst[iDst] = quantilesSrc[iSrc2]
			weightsDst[iDst] = weightsSrc[iSrc2]
			iSrc2++
		}
		iDst++
	}
	if iSrc1 < toIndex1 {
		copy(quantilesDst[iDst:], quantilesSrc[iSrc1:toIndex1])
		copy(weightsDst[iDst:], weightsSrc[iSrc1:toIndex1])
	} else if iSrc2 < toIndex2 {
		copy(quantilesDst[iDst:], quantilesSrc[iSrc2:toIndex2])
		copy(weightsDst[iDst:], weightsSrc[iSrc2:toIndex2])
	}
}
