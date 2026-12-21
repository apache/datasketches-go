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
	"slices"
	"sync"
)

// mergeScratch is a reusable workspace for building the sorted merge input.
// It is pooled because t-digest compression repeats for the lifetime of a
// sketch and the required size depends only on the pending buffer sizes.
type mergeScratch struct {
	floats    []float64
	centroids []doublePrecisionCentroid
	binIdx    []uint16
	binEnds   [floatSortBuckets]int32
}

var mergeScratchPool = sync.Pool{
	New: func() any { return &mergeScratch{} },
}

func (s *mergeScratch) ensureFloats(n int) []float64 {
	if cap(s.floats) < n {
		s.floats = make([]float64, n)
	} else {
		s.floats = s.floats[:n]
	}
	return s.floats
}

func (s *mergeScratch) ensureCentroids(n int) []doublePrecisionCentroid {
	if cap(s.centroids) < n {
		s.centroids = make([]doublePrecisionCentroid, n)
	} else {
		s.centroids = s.centroids[:n]
	}
	return s.centroids
}

const (
	floatSortBuckets = 1536
	floatSortMaxBins = 64
)

// stableSwap returns (b, a) when a > b and (a, b) otherwise without branching.
// Equal values (including -0.0 and +0.0) keep their order and exact bits.
func stableSwap(a, b float64) (float64, float64) {
	var mask uint64
	if a > b {
		mask = ^uint64(0)
	}
	ab := math.Float64bits(a)
	bb := math.Float64bits(b)
	d := (ab ^ bb) & mask
	return math.Float64frombits(ab ^ d), math.Float64frombits(bb ^ d)
}

func insertionSortFloats(a []float64) {
	for i := 1; i < len(a); i++ {
		v := a[i]
		j := i - 1
		for j >= 0 && a[j] > v {
			a[j+1] = a[j]
			j--
		}
		a[j+1] = v
	}
}

// sortFloatsStable writes src into dst in ascending numeric order, preserving
// the original order of values that compare equal (including -0.0 and +0.0,
// which compare equal under float64 <). src is not modified.
//
// Values are distributed into uniform value buckets by a monotone mapping,
// scattered stably into dst and insertion-sorted inside each bucket. Skewed
// buckets are finished with a stable comparison sort and spans that cannot be
// mapped safely fall back to a stable comparison sort as well, so arbitrary
// finite inputs keep exact stable-sort semantics.
func (s *mergeScratch) sortFloatsStable(dst, src []float64) {
	n := len(src)
	if n <= 1 {
		if n == 1 {
			dst[0] = src[0]
		}
		return
	}
	lo0, lo1 := src[0], src[0]
	hi0, hi1 := src[0], src[0]
	i := 1
	for ; i+3 < n; i += 4 {
		a, b, c, d := src[i], src[i+1], src[i+2], src[i+3]
		lo0 = min(lo0, a)
		hi0 = max(hi0, a)
		lo1 = min(lo1, b)
		hi1 = max(hi1, b)
		lo0 = min(lo0, c)
		hi0 = max(hi0, c)
		lo1 = min(lo1, d)
		hi1 = max(hi1, d)
	}
	for ; i < n; i++ {
		v := src[i]
		lo0 = min(lo0, v)
		hi0 = max(hi0, v)
	}
	lo := min(lo0, lo1)
	hi := max(hi0, hi1)
	span := hi - lo
	if !(span > 0) || math.IsInf(span, 0) {
		copy(dst, src)
		slices.SortStableFunc(dst, cmp.Compare[float64])
		return
	}
	scale := float64(floatSortBuckets-1) / span
	if math.IsInf(scale, 0) {
		copy(dst, src)
		slices.SortStableFunc(dst, cmp.Compare[float64])
		return
	}
	if cap(s.binIdx) < n {
		s.binIdx = make([]uint16, n)
	}
	idx := s.binIdx[:n]
	ends := &s.binEnds
	for i := range ends {
		ends[i] = 0
	}
	for i, v := range src {
		b := int((v - lo) * scale)
		if b >= floatSortBuckets {
			b = floatSortBuckets - 1
		}
		idx[i] = uint16(b)
		ends[b]++
	}
	var sum int32
	for i, c := range ends {
		sum += c
		ends[i] = sum
	}
	// Scatter backwards into cumulative ends so equal values keep their order.
	for i := n - 1; i >= 0; i-- {
		b := idx[i]
		ends[b]--
		dst[ends[b]] = src[i]
	}
	// ends[i] is now the start of bucket i; bucket i ends where i+1 starts.
	// Tiny buckets (the common case) are handled inline; larger ones fall back
	// to stable insertion sort or, when badly skewed, a stable comparison sort.
	sortBucket := func(lo, hi int) {
		if hi-lo <= 1 {
			return
		}
		if hi-lo <= floatSortMaxBins {
			insertionSortFloats(dst[lo:hi])
		} else {
			slices.SortStableFunc(dst[lo:hi], cmp.Compare[float64])
		}
	}
	start := 0
	for i := 0; i < floatSortBuckets-1; i++ {
		end := int(ends[i+1])
		switch end - start {
		case 0, 1:
		case 2:
			dst[start], dst[start+1] = stableSwap(dst[start], dst[start+1])
		case 3:
			a, b, c := dst[start], dst[start+1], dst[start+2]
			a, b = stableSwap(a, b)
			b, c = stableSwap(b, c)
			a, b = stableSwap(a, b)
			dst[start], dst[start+1], dst[start+2] = a, b, c
		case 4:
			a, b, c, d := dst[start], dst[start+1], dst[start+2], dst[start+3]
			a, b = stableSwap(a, b)
			b, c = stableSwap(b, c)
			c, d = stableSwap(c, d)
			a, b = stableSwap(a, b)
			b, c = stableSwap(b, c)
			a, b = stableSwap(a, b)
			dst[start], dst[start+1], dst[start+2], dst[start+3] = a, b, c, d
		case 5:
			a, b, c, d, e := dst[start], dst[start+1], dst[start+2], dst[start+3], dst[start+4]
			a, b = stableSwap(a, b)
			b, c = stableSwap(b, c)
			c, d = stableSwap(c, d)
			d, e = stableSwap(d, e)
			a, b = stableSwap(a, b)
			b, c = stableSwap(b, c)
			c, d = stableSwap(c, d)
			a, b = stableSwap(a, b)
			b, c = stableSwap(b, c)
			a, b = stableSwap(a, b)
			dst[start], dst[start+1], dst[start+2], dst[start+3], dst[start+4] = a, b, c, d, e
		default:
			if size := end - start; size <= 10 {
				// Small buckets: branchless bubble network with stable swaps.
				sub := dst[start:end]
				for pass := size - 1; pass > 0; pass-- {
					for j := 0; j < pass; j++ {
						sub[j], sub[j+1] = stableSwap(sub[j], sub[j+1])
					}
				}
			} else {
				sortBucket(start, end)
			}
		}
		start = end
	}
	sortBucket(start, n)
}

// centroidsNonDecreasing reports whether centroid means are sorted and finite
// in the comparison sense. A NaN mean (only possible through arithmetic
// overflow) fails the check so such runs take the former stable-sort fallback.
func centroidsNonDecreasing(c []doublePrecisionCentroid) bool {
	for i := range c {
		if c[i].mean != c[i].mean {
			return false
		}
		if i > 0 && c[i].mean < c[i-1].mean {
			return false
		}
	}
	return true
}

func floatsToCentroids(dst []doublePrecisionCentroid, f []float64) {
	for i, v := range f {
		dst[i] = doublePrecisionCentroid{mean: v, weight: 1}
	}
}

// mergeFloatRuns merges two sorted float runs, preferring a on ties.
func mergeFloatRuns(dst []doublePrecisionCentroid, a, b []float64) {
	i, j, k := 0, 0, 0
	na, nb := len(a), len(b)
	for i < na && j < nb {
		if a[i] <= b[j] {
			dst[k] = doublePrecisionCentroid{mean: a[i], weight: 1}
			i++
		} else {
			dst[k] = doublePrecisionCentroid{mean: b[j], weight: 1}
			j++
		}
		k++
	}
	for ; i < na; i++ {
		dst[k] = doublePrecisionCentroid{mean: a[i], weight: 1}
		k++
	}
	for ; j < nb; j++ {
		dst[k] = doublePrecisionCentroid{mean: b[j], weight: 1}
		k++
	}
}

// mergeFloatCentroidRuns merges a sorted buffered-value run and a sorted
// centroid run, preferring the buffer values on ties (their former order).
func mergeFloatCentroidRuns(dst []doublePrecisionCentroid, f []float64, c []doublePrecisionCentroid) {
	i, j, k := 0, 0, 0
	nf, nc := len(f), len(c)
	for i < nf && j < nc {
		if f[i] <= c[j].mean {
			dst[k] = doublePrecisionCentroid{mean: f[i], weight: 1}
			i++
		} else {
			dst[k] = c[j]
			j++
		}
		k++
	}
	for ; i < nf; i++ {
		dst[k] = doublePrecisionCentroid{mean: f[i], weight: 1}
		k++
	}
	copy(dst[k:], c[j:])
}

// mergeCentroidRuns merges two sorted centroid runs, preferring a on ties.
func mergeCentroidRuns(dst, a, b []doublePrecisionCentroid) {
	i, j, k := 0, 0, 0
	na, nb := len(a), len(b)
	for i < na && j < nb {
		if a[i].mean <= b[j].mean {
			dst[k] = a[i]
			i++
		} else {
			dst[k] = b[j]
			j++
		}
		k++
	}
	k += copy(dst[k:], a[i:])
	copy(dst[k:], b[j:])
}

type mergeRun struct {
	floats []float64
	cents  []doublePrecisionCentroid
	pos    int
}

// mergeRuns stably merges 3 or 4 sorted runs. Runs are given in priority order;
// ties go to the earlier run, matching stable sorting of their concatenation.
func mergeRuns(dst []doublePrecisionCentroid, runs []mergeRun, total int) {
	k := 0
	for k < total {
		best := -1
		var bestMean float64
		for r := range runs {
			run := &runs[r]
			var m float64
			if run.cents != nil {
				if run.pos >= len(run.cents) {
					continue
				}
				m = run.cents[run.pos].mean
			} else {
				if run.pos >= len(run.floats) {
					continue
				}
				m = run.floats[run.pos]
			}
			if best < 0 || m < bestMean {
				best = r
				bestMean = m
			}
		}
		run := &runs[best]
		if run.cents != nil {
			dst[k] = run.cents[run.pos]
		} else {
			dst[k] = doublePrecisionCentroid{mean: run.floats[run.pos], weight: 1}
		}
		run.pos++
		k++
	}
}

// mergeInput builds the exact stable-sorted concatenation that the former
// temporary buffer held: [d.buffer, other.buffer, other.centroids, d.centroids]
// (other.* runs omitted for compress). Buffered values are sorted stably and
// merged linearly with the already sorted centroid runs. If a decoded centroid
// run is not sorted, it falls back to the former stable sort.
func (d *Double) mergeInput(sc *mergeScratch, other *Double) []doublePrecisionCentroid {
	bufA := d.buffer
	var bufB []float64
	var cC []doublePrecisionCentroid
	cD := d.centroids
	if other != nil {
		bufB = other.buffer
		cC = other.centroids
	}
	totalItems := len(bufA) + len(bufB) + len(cC) + len(cD)

	inputsSorted := d.sortedMeans
	if other != nil && !other.sortedMeans {
		inputsSorted = false
	}
	if !inputsSorted {
		tmp := sc.ensureCentroids(totalItems)
		k := 0
		for _, v := range bufA {
			tmp[k] = doublePrecisionCentroid{mean: v, weight: 1}
			k++
		}
		for _, v := range bufB {
			tmp[k] = doublePrecisionCentroid{mean: v, weight: 1}
			k++
		}
		k += copy(tmp[k:], cC)
		copy(tmp[k:], cD)
		slices.SortStableFunc(tmp, doublePrecisionCentroidSortFunc)
		return tmp
	}

	nA, nB := len(bufA), len(bufB)
	var fl []float64
	if nA+nB > 0 {
		fl = sc.ensureFloats(nA + nB)
	}
	var sortedA, sortedB []float64
	if nA > 0 {
		sortedA = fl[:nA]
		sc.sortFloatsStable(sortedA, bufA)
	}
	if nB > 0 {
		sortedB = fl[nA : nA+nB]
		sc.sortFloatsStable(sortedB, bufB)
	}

	out := sc.ensureCentroids(totalItems)

	// Present runs in stable-sort priority order: A, B, C, D.
	type runSpec struct {
		f []float64
		c []doublePrecisionCentroid
	}
	var rr [4]runSpec
	nr := 0
	if nA > 0 {
		rr[nr] = runSpec{f: sortedA}
		nr++
	}
	if nB > 0 {
		rr[nr] = runSpec{f: sortedB}
		nr++
	}
	if len(cC) > 0 {
		rr[nr] = runSpec{c: cC}
		nr++
	}
	if len(cD) > 0 {
		rr[nr] = runSpec{c: cD}
		nr++
	}

	switch nr {
	case 1:
		if rr[0].f != nil {
			floatsToCentroids(out, rr[0].f)
		} else {
			copy(out, rr[0].c)
		}
	case 2:
		r0, r1 := rr[0], rr[1]
		switch {
		case r0.f != nil && r1.f != nil:
			mergeFloatRuns(out, r0.f, r1.f)
		case r0.f != nil && r1.c != nil:
			mergeFloatCentroidRuns(out, r0.f, r1.c)
		default:
			mergeCentroidRuns(out, r0.c, r1.c)
		}
	default:
		var runs [4]mergeRun
		for i := 0; i < nr; i++ {
			runs[i] = mergeRun{floats: rr[i].f, cents: rr[i].c}
		}
		mergeRuns(out, runs[:nr], totalItems)
	}
	return out
}
