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

// Package tdigest provides t-Digest for estimating quantiles and ranks.
package tdigest

import (
	"errors"
	"fmt"
	"iter"
	"math"
	"math/bits"
	"slices"
	"strings"

	"github.com/apache/datasketches-go/internal/quantiles"
)

const (
	DefaultK         = 200
	bufferMultiplier = 4
)

const (
	preambleLongsEmptyOrSingle uint8 = 1
	preambleLongsMultiple      uint8 = 2
	serialVersion              uint8 = 1
)

const (
	compatTypeDouble uint8 = 1
	compatTypeFloat  uint8 = 2
)

const (
	serializationFlagIsEmpty uint8 = iota
	serializationFlagIsSingleValue
	serializationFlagReverseMerge
)

var (
	ErrEmpty       = errors.New("operation is undefined for an empty sketch")
	ErrNaN         = errors.New("operation is undefined for NaN")
	ErrInfinity    = errors.New("operation is undefined for Infinity")
	ErrInvalidRank = errors.New("normalized rank must be between 0 and 1 inclusive")
	ErrInvalidK    = errors.New("k must be at least 10")
)

func doublePrecisionCentroidSortFunc(c1, c2 doublePrecisionCentroid) int {
	if c1.mean < c2.mean {
		return -1
	} else if c1.mean > c2.mean {
		return 1
	}
	return 0
}

type doublePrecisionCentroid struct {
	mean   float64
	weight uint64
}

func (c *doublePrecisionCentroid) add(other doublePrecisionCentroid) {
	c.weight += other.weight
	c.mean += (other.mean - c.mean) * float64(other.weight) / float64(c.weight)
}

// scaleFunction is equivalent of K_2 (default) in the Java implementation mentioned below
// Generates cluster sizes proportional to q*(1-q).
// The use of a normalizing function results in a strictly bounded number of clusters no matter how many samples.
type scaleFunction struct{}

func (s scaleFunction) max(q, normalizer float64) float64 {
	return q * (1 - q) / normalizer
}

func (s scaleFunction) normalizer(compression, n float64) float64 {
	return compression / s.z(compression, n)
}

func (s scaleFunction) z(compression, n float64) float64 {
	return 4*math.Log(n/compression) + 24
}

// A few percentiles per snapshot should not allocate lookup tables.
// BenchmarkDoubleQuantileBatch puts the crossover around ten lookups at k=200.
const uncachedLookups = 10

// Double provides an implementation of t-Digest double precision type for estimating quantiles and ranks.
// This implementation is based on the paper:
// Ted Dunning, Otmar Ertl. "Extremely Accurate Quantiles Using t-Digests"
// and the reference implementation: https://github.com/tdunning/t-digest
// NOTE: This implementation is similar to MergingDigest in the above Java implementation
type Double struct {
	min               float64
	max               float64
	centroids         []doublePrecisionCentroid
	buffer            []float64
	centroidsWeight   uint64
	centroidsCapacity int
	k                 uint16
	reverseMerge      bool
	sortedMeans       bool // centroid means are non-decreasing and none is NaN

	// Lazily built lookup caches for the current centroid slice. They hold
	// the exact float64 cumulative weights the linear scans used to compute,
	// so binary search returns bit-identical results. All are invalidated
	// whenever centroids are rebuilt.
	prefix       []float64 // len(centroids)+1: prefix[i] = sum(weights[:i]), sequential float64 adds
	prefixValid  bool
	rankLookups  uint8
	quantLookups uint8
	quantWeights []float64 // weightSoFar before each centroid gap, sequential float64 adds
	quantValid   bool
	searchTree   []float64 // Eytzinger boundary values for lower_bound over centroid means
	searchValid  bool
	quantTree    []float64 // Eytzinger boundary values over quantWeights[1:]
	quantTreeOK  bool
	hasNaNMean   bool // some centroid mean became NaN through arithmetic overflow
}

// NewDouble creates a new Double with the given compression parameter k.
func NewDouble(k uint16) (*Double, error) {
	if k < 10 {
		return nil, ErrInvalidK
	}

	fudge := 10
	if k < 30 {
		fudge = 30
	}
	capacity := 2*int(k) + fudge

	return &Double{
		reverseMerge:      false,
		sortedMeans:       true,
		k:                 k,
		min:               math.Inf(1),
		max:               math.Inf(-1),
		centroidsCapacity: capacity,
		centroids:         make([]doublePrecisionCentroid, 0, capacity),
		centroidsWeight:   0,
		buffer:            make([]float64, 0, capacity*bufferMultiplier),
	}, nil
}

func newDoubleFromInternalStates(
	reverseMerge bool,
	k uint16,
	min float64,
	max float64,
	centroids []doublePrecisionCentroid,
	weight uint64,
	buffer []float64,
) (*Double, error) {
	if k < 10 {
		return nil, ErrInvalidK
	}

	fudge := 10
	if k < 30 {
		fudge = 30
	}
	capacity := 2*int(k) + fudge

	// Ensure centroids has enough capacity
	if cap(centroids) < capacity {
		centroids = slices.Grow(centroids, capacity)
	}

	// Ensure the buffer has enough capacity
	if buffer == nil {
		buffer = make([]float64, 0, capacity*bufferMultiplier)
	} else if cap(buffer) < capacity*bufferMultiplier {
		buffer = slices.Grow(buffer, capacity*bufferMultiplier)
	}

	return &Double{
		reverseMerge:      reverseMerge,
		sortedMeans:       centroidsNonDecreasing(centroids),
		k:                 k,
		min:               min,
		max:               max,
		centroidsCapacity: capacity,
		centroids:         centroids,
		centroidsWeight:   weight,
		buffer:            buffer,
	}, nil
}

// Update adds a value to the t-Digest.
// Returns ErrNaN if the value is NaN.
// Returns ErrInfinity if the value is positive or negative infinity.
func (d *Double) Update(value float64) error {
	if math.IsNaN(value) {
		return ErrNaN
	}
	if math.IsInf(value, 0) {
		return ErrInfinity
	}

	if len(d.buffer) == d.centroidsCapacity*bufferMultiplier {
		d.compress()
	}
	d.buffer = append(d.buffer, value)
	// Builtin min/max compile to single FMIN/FMAX instructions instead of the
	// math.Min/math.Max calls, with the same signed-zero semantics here since
	// value is already known to be non-NaN.
	d.min = min(d.min, value)
	d.max = max(d.max, value)

	return nil
}

// Merge merges another Double into this one
func (d *Double) Merge(other *Double) error {
	if other.IsEmpty() {
		return ErrEmpty
	}

	// Extreme centroid means are not the true min/max when those centroids have weight > 1.
	d.min = min(d.min, other.min)
	d.max = max(d.max, other.max)

	weight := uint64(len(d.buffer)) + other.TotalWeight()
	sc := mergeScratchPool.Get().(*mergeScratch)
	var buf []doublePrecisionCentroid
	if other == d {
		// Self-merge: snapshot both copies before anything is rewritten, in the
		// old concatenation order [buffer, buffer, centroids, centroids].
		total := 2*len(d.buffer) + 2*len(d.centroids)
		buf = sc.ensureCentroids(total)
		k := 0
		for _, v := range d.buffer {
			buf[k] = doublePrecisionCentroid{mean: v, weight: 1}
			k++
		}
		for _, v := range d.buffer {
			buf[k] = doublePrecisionCentroid{mean: v, weight: 1}
			k++
		}
		k += copy(buf[k:], d.centroids)
		copy(buf[k:], d.centroids)
		slices.SortStableFunc(buf, doublePrecisionCentroidSortFunc)
	} else {
		buf = d.mergeInput(sc, other)
	}
	d.mergeSorted(buf, weight)
	mergeScratchPool.Put(sc)

	return nil
}

func (d *Double) compress() {
	if len(d.buffer) == 0 {
		return
	}
	weight := uint64(len(d.buffer))
	sc := mergeScratchPool.Get().(*mergeScratch)
	buf := d.mergeInput(sc, nil)
	d.mergeSorted(buf, weight)
	mergeScratchPool.Put(sc)
}

// IsEmpty returns true if the t-Digest has not seen any data
func (d *Double) IsEmpty() bool {
	return len(d.centroids) == 0 && len(d.buffer) == 0
}

// MinValue returns the minimum value seen by the t-Digest
func (d *Double) MinValue() (float64, error) {
	if d.IsEmpty() {
		return 0, ErrEmpty
	}
	return d.min, nil
}

// MaxValue returns the maximum value seen by the t-Digest
func (d *Double) MaxValue() (float64, error) {
	if d.IsEmpty() {
		return 0, ErrEmpty
	}
	return d.max, nil
}

// TotalWeight returns the total weight of all values
func (d *Double) TotalWeight() uint64 {
	return d.centroidsWeight + uint64(len(d.buffer))
}

// K returns the compression parameter k
func (d *Double) K() uint16 {
	return d.k
}

// FloatingPoint is the set of types a t-digest can hold.
type FloatingPoint interface {
	~float32 | ~float64
}

// Centroid represents a centroid's mean and the number of values it holds.
type Centroid[T FloatingPoint] struct {
	Mean   T
	Weight uint64
}

// All returns the centroids in ascending order of mean, with buffered values merged in.
func (d *Double) All() iter.Seq[Centroid[float64]] {
	return func(yield func(Centroid[float64]) bool) {
		tmp := *d
		tmp.centroids = slices.Clone(d.centroids)
		tmp.buffer = slices.Clone(d.buffer)
		tmp.compress()
		for _, c := range tmp.centroids {
			if !yield(Centroid[float64]{Mean: c.mean, Weight: c.weight}) {
				return
			}
		}
	}
}

// Rank computes the approximate normalized rank of the given value
func (d *Double) Rank(value float64) (float64, error) {
	if d.IsEmpty() {
		return 0, ErrEmpty
	}
	if math.IsNaN(value) {
		return 0, ErrNaN
	}
	if value < d.min {
		return 0, nil
	}
	if value > d.max {
		return 1, nil
	}
	// one doublePrecisionCentroid and value == min == max
	if len(d.centroids)+len(d.buffer) == 1 {
		return 0.5, nil
	}

	if len(d.buffer) != 0 {
		d.compress() // side effect
	}

	// left tail
	firstMean := d.centroids[0].mean
	if value < firstMean {
		if firstMean-d.min > 0 {
			if value == d.min {
				return 0.5 / float64(d.centroidsWeight), nil
			}
			return (1.0 + (value-d.min)/(firstMean-d.min)*(float64(d.centroids[0].weight)/2.0-1.0)) / float64(d.centroidsWeight), nil
		}
		return 0, nil // should never happen
	}

	// right tail
	lastMean := d.centroids[len(d.centroids)-1].mean
	if value > lastMean {
		if d.max-lastMean > 0 {
			if value == d.max {
				return 1.0 - 0.5/float64(d.centroidsWeight), nil
			}
			return 1.0 - ((1.0 + (d.max-value)/(d.max-lastMean)*(float64(d.centroids[len(d.centroids)-1].weight)/2.0-1.0)) / float64(d.centroidsWeight)), nil
		}
		return 1, nil // should never happen
	}

	n := len(d.centroids)
	var lowerIdx, upperIdx int
	useIndex := d.rankLookups >= uncachedLookups
	if !useIndex {
		d.rankLookups++
	}
	if useIndex && !d.hasNaNMean {
		// lower_bound: first centroid mean >= value, by a branchless descent of
		// an Eytzinger boundary tree over the sorted means. Every level has the
		// same fixed cost, so random lookups avoid misprediction stalls.
		m := 1 << bits.Len(uint(n-1))
		if !d.searchValid || len(d.searchTree) != m {
			d.buildSearchTree(m)
		}
		tree := d.searchTree
		idx := 1
		for level, h := 0, bits.TrailingZeros(uint(m)); level < h; level++ {
			v := tree[idx]
			var moveRight int
			if v < value {
				moveRight = 1
			}
			idx = 2*idx + moveRight
		}
		lowerIdx = idx - m
		if lowerIdx == n {
			return 0, errors.New("value is greater than all centroids")
		}
		if d.centroids[lowerIdx].mean == value {
			// Exact centroid match: upperIdx becomes the last centroid whose
			// mean equals value (upper_bound - 1), as in the former adjustments.
			lo, hi := lowerIdx+1, n
			for lo < hi {
				mid := int(uint(lo+hi) >> 1)
				v := d.centroids[mid].mean
				var moveLo int
				if v <= value {
					moveLo = 1
				}
				lo = lo + (mid+1-lo)*moveLo
				hi = mid + (hi-mid)*moveLo
			}
			upperIdx = lo - 1
		} else {
			// No centroid equals value: the two former searches both land on
			// lowerIdx, so the gap is (lowerIdx-1, lowerIdx).
			if lowerIdx == 0 {
				return 0, errors.New("value is smaller than all centroids")
			}
			upperIdx = lowerIdx
			lowerIdx--
		}
	} else {
		// Probe the centroids directly for occasional queries. NaN means
		// also require the original probe order regardless of query count.
		lo, hi := 0, n
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			v := d.centroids[mid].mean
			var moveLo int
			if !(v >= value) {
				moveLo = 1
			}
			lo = lo + (mid+1-lo)*moveLo
			hi = mid + (hi-mid)*moveLo
		}
		lowerIdx = lo
		if lowerIdx == n {
			return 0, errors.New("value is greater than all centroids")
		}
		// Keep the original search range [0, n): with NaN centroids the
		// predicate is not monotone, so the exact probe sequence matters.
		lo, hi = 0, n
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			v := d.centroids[mid].mean
			var moveLo int
			if !(v > value) {
				moveLo = 1
			}
			lo = lo + (mid+1-lo)*moveLo
			hi = mid + (hi-mid)*moveLo
		}
		upperIdx = lo
		if upperIdx == 0 {
			return 0, errors.New("value is smaller than all centroids")
		}
		if value < d.centroids[lowerIdx].mean && lowerIdx > 0 {
			lowerIdx--
		}
		if upperIdx == n || !(d.centroids[upperIdx-1].mean < value) {
			upperIdx--
		}
	}

	var weightBelow float64
	var weightDelta float64
	// Centroid weights are integers; when the total fits in 2^53 every
	// sequential float64 partial sum is exact and a difference of cached
	// prefix sums equals the sequential loop result bit for bit. Larger
	// totals keep the original sequential accumulation.
	if useIndex && d.centroidsWeight <= 1<<53 {
		if !d.prefixValid || len(d.prefix) != n+1 {
			d.buildPrefix()
		}
		weightBelow = d.prefix[lowerIdx]
		delta := d.prefix[upperIdx] - d.prefix[lowerIdx]
		weightBelow += float64(d.centroids[lowerIdx].weight) / 2.0
		weightDelta = delta
		weightDelta -= float64(d.centroids[lowerIdx].weight) / 2.0
		weightDelta += float64(d.centroids[upperIdx].weight) / 2.0
	} else {
		for i := 0; i < lowerIdx; i++ {
			weightBelow += float64(d.centroids[i].weight)
		}
		weightBelow += float64(d.centroids[lowerIdx].weight) / 2.0

		for i := lowerIdx; i < upperIdx; i++ {
			weightDelta += float64(d.centroids[i].weight)
		}
		weightDelta -= float64(d.centroids[lowerIdx].weight) / 2.0
		weightDelta += float64(d.centroids[upperIdx].weight) / 2.0
	}

	if d.centroids[upperIdx].mean-d.centroids[lowerIdx].mean > 0 {
		return (weightBelow + weightDelta*(value-d.centroids[lowerIdx].mean)/(d.centroids[upperIdx].mean-d.centroids[lowerIdx].mean)) / float64(d.centroidsWeight), nil
	}
	return (weightBelow + weightDelta/2.0) / float64(d.centroidsWeight), nil
}

// Quantile computes the approximate quantile value corresponding to the given normalized rank
// A NaN rank or a rank outside [0, 1] returns ErrInvalidRank.
func (d *Double) Quantile(rank float64) (float64, error) {
	if d.IsEmpty() {
		return 0, ErrEmpty
	}
	if math.IsNaN(rank) || rank < 0.0 || rank > 1.0 {
		return 0, ErrInvalidRank
	}

	if len(d.buffer) != 0 {
		d.compress() // side effect
	}

	if len(d.centroids) == 1 {
		return d.centroids[0].mean, nil
	}

	// at least 2 centroids
	// float64() forces the multiply to round before it is subtracted. On arm64 the
	// compiler otherwise fuses those into one operation, and the rank that should
	// land on the last unit of weight misses the right tail.
	weight := float64(rank * float64(d.centroidsWeight))
	if weight < 1 {
		return d.min, nil
	}
	if weight > float64(d.centroidsWeight)-1.0 {
		return d.max, nil
	}

	firstWeight := float64(d.centroids[0].weight)
	if firstWeight > 1 && weight < firstWeight/2.0 {
		return d.min + (weight-1.0)/(firstWeight/2.0-1.0)*(d.centroids[0].mean-d.min), nil
	}

	lastWeight := float64(d.centroids[len(d.centroids)-1].weight)
	if lastWeight > 1 && float64(d.centroidsWeight)-float64(weight) <= lastWeight/2.0 {
		// A last centroid of weight 2 makes the denominator zero. The only rank that
		// reaches this branch is the one that returns the stored maximum.
		if lastWeight == 2 {
			return d.max, nil
		}
		return d.max - (float64(d.centroidsWeight)-float64(weight)-1.0)/(lastWeight/2.0-1.0)*(d.max-d.centroids[len(d.centroids)-1].mean), nil
	}

	n := len(d.centroids)
	i, weightSoFar := d.quantileGap(weight)
	if i < n-1 {
		dw := (float64(d.centroids[i].weight) + float64(d.centroids[i+1].weight)) / 2.0
		// the target weight is between centroids i and i+1
		var leftWeight float64
		if d.centroids[i].weight == 1 {
			if weight-weightSoFar < 0.5 {
				return d.centroids[i].mean, nil
			}
			leftWeight = 0.5
		}
		var rightWeight float64
		if d.centroids[i+1].weight == 1 {
			if weightSoFar+dw-weight <= 0.5 {
				return d.centroids[i+1].mean, nil
			}
			rightWeight = 0.5
		}
		w1 := weight - weightSoFar - leftWeight
		w2 := weightSoFar + dw - weight - rightWeight
		return weightedAverage(d.centroids[i].mean, w2, d.centroids[i+1].mean, w1), nil
	}

	w1 := weight - float64(d.centroidsWeight) - float64(d.centroids[n-1].weight)/2.0
	w2 := float64(d.centroids[n-1].weight)/2.0 - w1
	return weightedAverage(d.centroids[n-1].mean, w1, d.max, w2), nil
}

// quantileGap returns the gap containing weight and its starting weight.
// Both paths accumulate weights in the same order to preserve rounding.
func (d *Double) quantileGap(weight float64) (int, float64) {
	n := len(d.centroids)
	if d.quantLookups < uncachedLookups {
		d.quantLookups++
		start := float64(d.centroids[0].weight) / 2
		for i := 0; i < n-1; i++ {
			dw := (float64(d.centroids[i].weight) + float64(d.centroids[i+1].weight)) / 2
			if start+dw > weight {
				return i, start
			}
			start += dw
		}
		return n - 1, start
	}
	if !d.quantValid || len(d.quantWeights) != n {
		d.buildQuantileWeights()
	}
	ws := d.quantWeights
	// First j in [1, n) with ws[j] > weight; the matching gap is i = j-1.
	// The branchless Eytzinger descent searches the virtual slice ws[1:n]:
	// entering a right child means the boundary is <= weight.
	blen := n - 1
	m := 1 << bits.Len(uint(blen-1))
	if m < 2 {
		m = 2
	}
	if !d.quantTreeOK || len(d.quantTree) != m {
		d.buildQuantileTree(ws[1:], m)
	}
	tree := d.quantTree
	idx := 1
	for level, h := 0, bits.TrailingZeros(uint(m)); level < h; level++ {
		v := tree[idx]
		var moveRight int
		if v <= weight {
			moveRight = 1
		}
		idx = 2*idx + moveRight
	}
	pos := idx - m
	if pos < blen {
		return pos, ws[pos]
	}
	return n - 1, ws[n-1]
}

// buildSearchTree fills the Eytzinger boundary tree of size m (a power of two
// not smaller than len(centroids)). Node k covers a sorted range of m>>depth
// positions and stores the last mean of its left half; missing positions read
// as +Inf. Descending left when value <= boundary and right otherwise lands on
// the first position whose mean is >= value (lower_bound).
func (d *Double) buildSearchTree(m int) {
	n := len(d.centroids)
	if cap(d.searchTree) < m {
		d.searchTree = make([]float64, m)
	} else {
		d.searchTree = d.searchTree[:m]
	}
	tree := d.searchTree
	inf := math.Inf(1)
	tree[0] = inf
	for k := 1; k < m; k++ {
		depth := bits.Len(uint(k)) - 1
		size := m >> depth
		start := (k - 1<<depth) * size
		idx := start + size/2 - 1
		if idx < n {
			tree[k] = d.centroids[idx].mean
		} else {
			tree[k] = inf
		}
	}
	d.searchValid = true
}

// buildQuantileTree fills the Eytzinger boundary tree for the sorted slice
// src (quantWeights[1:]) of size m, padding missing leaves with +Inf.
func (d *Double) buildQuantileTree(src []float64, m int) {
	n := len(src)
	if cap(d.quantTree) < m {
		d.quantTree = make([]float64, m)
	} else {
		d.quantTree = d.quantTree[:m]
	}
	tree := d.quantTree
	inf := math.Inf(1)
	tree[0] = inf
	for k := 1; k < m; k++ {
		depth := bits.Len(uint(k)) - 1
		size := m >> depth
		start := (k - 1<<depth) * size
		idx := start + size/2 - 1
		if idx < n {
			tree[k] = src[idx]
		} else {
			tree[k] = inf
		}
	}
	d.quantTreeOK = true
}

// buildPrefix fills prefix with the sequential float64 cumulative weights.
func (d *Double) buildPrefix() {
	n := len(d.centroids)
	if cap(d.prefix) < n+1 {
		d.prefix = make([]float64, n+1)
	} else {
		d.prefix = d.prefix[:n+1]
	}
	p := d.prefix
	p[0] = 0
	var sum float64
	for i := range d.centroids {
		sum += float64(d.centroids[i].weight)
		p[i+1] = sum
	}
	d.prefixValid = true
}

// buildQuantileWeights fills quantWeights[i] with the exact sequential
// weightSoFar at gap i of the Quantile interpolation scan.
func (d *Double) buildQuantileWeights() {
	n := len(d.centroids)
	if cap(d.quantWeights) < n {
		d.quantWeights = make([]float64, n)
	} else {
		d.quantWeights = d.quantWeights[:n]
	}
	ws := d.quantWeights
	ws[0] = float64(d.centroids[0].weight) / 2.0
	for i := 0; i < n-1; i++ {
		dw := (float64(d.centroids[i].weight) + float64(d.centroids[i+1].weight)) / 2.0
		ws[i+1] = ws[i] + dw
	}
	d.quantValid = true
}

// PMF returns an approximation to the Probability Mass Function (PMF)
// of the input stream.
func (d *Double) PMF(splitPoints []float64) ([]float64, error) {
	buckets, err := d.CDF(splitPoints)
	if err != nil {
		return nil, err
	}
	for i := len(splitPoints); i > 0; i-- {
		buckets[i] -= buckets[i-1]
	}
	return buckets, nil
}

// CDF returns an approximation to the Cumulative Distribution Function (CDF)
// which is the cumulative analog of the PMF of the input stream.
func (d *Double) CDF(splitPoints []float64) ([]float64, error) {
	if err := quantiles.ValidateSplitPoints(splitPoints); err != nil {
		return nil, err
	}
	ranks := make([]float64, 0, len(splitPoints)+1)
	for _, sp := range splitPoints {
		rank, err := d.Rank(sp)
		if err != nil {
			return nil, err
		}

		ranks = append(ranks, rank)
	}

	ranks = append(ranks, 1)
	return ranks, nil
}

// String returns a human-readable summary of the t-Digest
func (d *Double) String(shouldPrintCentroids bool) string {
	var sb strings.Builder
	sb.WriteString("### t-Digest summary:\n")
	fmt.Fprintf(&sb, "   Nominal k          : %d\n", d.k)
	fmt.Fprintf(&sb, "   Centroids          : %d\n", len(d.centroids))
	fmt.Fprintf(&sb, "   Buffered           : %d\n", len(d.buffer))
	fmt.Fprintf(&sb, "   Centroids capacity : %d\n", d.centroidsCapacity)
	fmt.Fprintf(&sb, "   Buffer capacity    : %d\n", d.centroidsCapacity*bufferMultiplier)
	fmt.Fprintf(&sb, "   Centroids Weight   : %d\n", d.centroidsWeight)
	fmt.Fprintf(&sb, "   Total Weight       : %d\n", d.TotalWeight())
	fmt.Fprintf(&sb, "   Reverse Merge      : %v\n", d.reverseMerge)
	if !d.IsEmpty() {
		fmt.Fprintf(&sb, "   Min                : %v\n", d.min)
		fmt.Fprintf(&sb, "   Max                : %v\n", d.max)
	}
	sb.WriteString("### End t-Digest summary\n")

	if shouldPrintCentroids {
		if len(d.centroids) > 0 {
			sb.WriteString("Centroids:\n")
			for i, c := range d.centroids {
				fmt.Fprintf(&sb, "%d: %v, %d\n", i, c.mean, c.weight)
			}
		}
		if len(d.buffer) > 0 {
			sb.WriteString("Buffer:\n")
			for i, v := range d.buffer {
				fmt.Fprintf(&sb, "%d: %v\n", i, v)
			}
		}
	}
	return sb.String()
}

// SerializedSizeBytes computes the serialized size in bytes of the t-Digest.
func (d *Double) SerializedSizeBytes(withBuffer bool) int {
	if !withBuffer {
		d.compress() // side effect
	}

	size := int(d.preambleLongs() * 8)
	if d.IsEmpty() {
		return size
	}
	if d.isSingleValue() {
		return size + 8 // float64
	}

	size += 16                    // min and max (2 * float64)
	size += 16 * len(d.centroids) // each doublePrecisionCentroid is float64 + uint64
	if withBuffer {
		size += 8 * len(d.buffer) // each buffered value is float64
	}
	return size
}

// mergeSorted runs the compression pass over buffer, which must already hold
// every input item (pending values and old centroids) in the exact stable-sorted
// order the former sort produced.
func (d *Double) mergeSorted(buffer []doublePrecisionCentroid, weight uint64) {
	if d.reverseMerge {
		for i, j := 0, len(buffer)-1; i < j; i, j = i+1, j-1 {
			buffer[i], buffer[j] = buffer[j], buffer[i]
		}
	}

	d.centroidsWeight += weight

	sf := scaleFunction{}
	total := float64(d.centroidsWeight)
	// Invariant for the whole loop: normalizer depends only on k and total.
	normalizer := sf.normalizer(2*float64(d.k), total)

	out := d.centroids[:0]
	n := len(buffer)
	last := buffer[0]
	var weightSoFar float64
	if n >= 2 {
		// Index 1 never joins the previous centroid.
		weightSoFar += float64(last.weight)
		out = append(out, last)
		last = buffer[1]
		for i := 2; i < n-1; i++ {
			item := buffer[i]
			proposedWeight := float64(last.weight) + float64(item.weight)
			q0 := weightSoFar / total
			q2 := (weightSoFar + proposedWeight) / total
			// min(q0*(1-q0)/normalizer, q2*(1-q2)/normalizer) equals
			// min(q0*(1-q0), q2*(1-q2))/normalizer bit for bit because division
			// by a fixed non-zero value is monotone; this saves one division.
			m0 := q0 * (1 - q0)
			m2 := q2 * (1 - q2)
			if proposedWeight <= total*(min(m0, m2)/normalizer) {
				last.weight += item.weight
				last.mean += (item.mean - last.mean) * float64(item.weight) / float64(last.weight)
			} else {
				weightSoFar += float64(last.weight)
				out = append(out, last)
				last = item
			}
		}
		if n >= 3 {
			// The final item never joins the previous centroid.
			weightSoFar += float64(last.weight)
			out = append(out, last)
			last = buffer[n-1]
		}
	}
	out = append(out, last)
	d.centroids = out

	if d.reverseMerge {
		for i, j := 0, len(d.centroids)-1; i < j; i, j = i+1, j-1 {
			d.centroids[i], d.centroids[j] = d.centroids[j], d.centroids[i]
		}
	}

	sorted := true
	hasNaN := false
	for i := range d.centroids {
		if d.centroids[i].mean != d.centroids[i].mean {
			hasNaN = true
			sorted = false
		} else if i > 0 && d.centroids[i].mean < d.centroids[i-1].mean {
			sorted = false
		}
	}
	d.hasNaNMean = hasNaN
	d.sortedMeans = sorted

	d.prefixValid = false
	d.rankLookups = 0
	d.quantLookups = 0
	d.quantValid = false
	d.quantTreeOK = false
	d.searchValid = false

	d.min = min(d.min, d.centroids[0].mean)
	d.max = max(d.max, d.centroids[len(d.centroids)-1].mean)
	d.reverseMerge = !d.reverseMerge
	d.buffer = d.buffer[:0]
}

func (d *Double) preambleLongs() uint8 {
	if d.IsEmpty() || d.isSingleValue() {
		return preambleLongsEmptyOrSingle
	}
	return preambleLongsMultiple
}

func (d *Double) isSingleValue() bool {
	return d.TotalWeight() == 1
}

func weightedAverage(x1, w1, x2, w2 float64) float64 {
	return (x1*w1 + x2*w2) / (w1 + w2)
}
