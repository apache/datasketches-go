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
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"sort"
	"testing"
)

func TestLookupCacheAdmission(t *testing.T) {
	d := benchBuild(10000, DefaultK, benchValues(10000))
	for round := 0; round < 2; round++ {
		d.compress()
		for i := 0; i <= uncachedLookups; i++ {
			if round == 0 && (d.quantWeights != nil || d.quantTree != nil) {
				t.Fatal("allocated quantile index before repeated queries")
			}
			got, err := d.Quantile(0.6)
			want, wantErr := fpNaiveQuantile(d, 0.6)
			if err != nil || wantErr != nil || !fpBitsEqual(got, want) {
				t.Fatalf("quantile query %d: got %v (%v), want %v (%v)", i, got, err, want, wantErr)
			}
			if d.quantValid != (i == uncachedLookups) || d.quantTreeOK != d.quantValid {
				t.Fatalf("unexpected quantile cache state after query %d", i+1)
			}
		}
		if d.prefixValid || d.searchValid {
			t.Fatal("quantile queries warmed the rank index")
		}
		for i := 0; i <= uncachedLookups; i++ {
			if round == 0 && (d.prefix != nil || d.searchTree != nil) {
				t.Fatal("allocated rank index before repeated queries")
			}
			got, err := d.Rank(1)
			want, wantErr := fpNaiveRank(d, 1)
			if err != nil || wantErr != nil || !fpBitsEqual(got, want) {
				t.Fatalf("rank query %d: got %v (%v), want %v (%v)", i, got, err, want, wantErr)
			}
			if d.prefixValid != (i == uncachedLookups) || d.searchValid != d.prefixValid {
				t.Fatalf("unexpected rank cache state after query %d", i+1)
			}
		}
		if err := d.Update(2); err != nil {
			t.Fatal(err)
		}
	}
}

func fpErrStr(err error) string {
	if err == nil {
		return "<nil>"
	}
	return err.Error()
}

func fpBitsEqual(a, b float64) bool {
	return math.Float64bits(a) == math.Float64bits(b)
}

// fpNaiveRank is the original linear-scan Rank implementation, kept as an
// oracle for the cached prefix-sum fast path. The sketch must be compressed.
func fpNaiveRank(d *Double, value float64) (float64, error) {
	if len(d.centroids) == 0 && len(d.buffer) == 0 {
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
	if len(d.centroids)+len(d.buffer) == 1 {
		return 0.5, nil
	}
	if len(d.buffer) != 0 {
		return 0, fmt.Errorf("fpNaiveRank requires a compressed sketch")
	}
	firstMean := d.centroids[0].mean
	if value < firstMean {
		if firstMean-d.min > 0 {
			if value == d.min {
				return 0.5 / float64(d.centroidsWeight), nil
			}
			return (1.0 + (value-d.min)/(firstMean-d.min)*(float64(d.centroids[0].weight)/2.0-1.0)) / float64(d.centroidsWeight), nil
		}
		return 0, nil
	}
	lastMean := d.centroids[len(d.centroids)-1].mean
	if value > lastMean {
		if d.max-lastMean > 0 {
			if value == d.max {
				return 1.0 - 0.5/float64(d.centroidsWeight), nil
			}
			return 1.0 - ((1.0 + (d.max-value)/(d.max-lastMean)*(float64(d.centroids[len(d.centroids)-1].weight)/2.0-1.0)) / float64(d.centroidsWeight)), nil
		}
		return 1, nil
	}
	lowerIdx := sort.Search(len(d.centroids), func(i int) bool {
		return d.centroids[i].mean >= value
	})
	if lowerIdx == len(d.centroids) {
		return 0, errors.New("value is greater than all centroids")
	}
	upperIdx := sort.Search(len(d.centroids), func(i int) bool {
		return d.centroids[i].mean > value
	})
	if upperIdx == 0 {
		return 0, errors.New("value is smaller than all centroids")
	}
	if value < d.centroids[lowerIdx].mean && lowerIdx > 0 {
		lowerIdx--
	}
	if upperIdx == len(d.centroids) || !(d.centroids[upperIdx-1].mean < value) {
		upperIdx--
	}
	var weightBelow float64
	for i := 0; i < lowerIdx; i++ {
		weightBelow += float64(d.centroids[i].weight)
	}
	weightBelow += float64(d.centroids[lowerIdx].weight) / 2.0
	var weightDelta float64
	for i := lowerIdx; i < upperIdx; i++ {
		weightDelta += float64(d.centroids[i].weight)
	}
	weightDelta -= float64(d.centroids[lowerIdx].weight) / 2.0
	weightDelta += float64(d.centroids[upperIdx].weight) / 2.0
	if d.centroids[upperIdx].mean-d.centroids[lowerIdx].mean > 0 {
		return (weightBelow + weightDelta*(value-d.centroids[lowerIdx].mean)/(d.centroids[upperIdx].mean-d.centroids[lowerIdx].mean)) / float64(d.centroidsWeight), nil
	}
	return (weightBelow + weightDelta/2.0) / float64(d.centroidsWeight), nil
}

// fpNaiveQuantile is the original linear-scan Quantile implementation.
func fpNaiveQuantile(d *Double, rank float64) (float64, error) {
	if len(d.centroids) == 0 && len(d.buffer) == 0 {
		return 0, ErrEmpty
	}
	if math.IsNaN(rank) || rank < 0.0 || rank > 1.0 {
		return 0, ErrInvalidRank
	}
	if len(d.buffer) != 0 {
		return 0, fmt.Errorf("fpNaiveQuantile requires a compressed sketch")
	}
	if len(d.centroids) == 1 {
		return d.centroids[0].mean, nil
	}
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
		if lastWeight == 2 {
			return d.max, nil
		}
		return d.max - (float64(d.centroidsWeight)-float64(weight)-1.0)/(lastWeight/2.0-1.0)*(d.max-d.centroids[len(d.centroids)-1].mean), nil
	}
	weightSoFar := firstWeight / 2.0
	for i := 0; i < len(d.centroids)-1; i++ {
		dw := (float64(d.centroids[i].weight) + float64(d.centroids[i+1].weight)) / 2.0
		if weightSoFar+dw > weight {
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
		weightSoFar += dw
	}
	w1 := weight - float64(d.centroidsWeight) - float64(d.centroids[len(d.centroids)-1].weight)/2.0
	w2 := float64(d.centroids[len(d.centroids)-1].weight)/2.0 - w1
	return weightedAverage(d.centroids[len(d.centroids)-1].mean, w1, d.max, w2), nil
}

func fpCheckQueriesAgainstNaive(t *testing.T, tag string, d *Double, rng *rand.Rand) {
	t.Helper()
	if len(d.buffer) != 0 {
		d.compress()
	}
	queries := []float64{
		math.NaN(), math.Inf(1), math.Inf(-1), math.Copysign(0, -1), 0,
		math.MaxFloat64, -math.MaxFloat64, math.SmallestNonzeroFloat64, 1, -1,
	}
	if !d.IsEmpty() {
		queries = append(queries, d.min, d.max,
			math.Nextafter(d.min, math.Inf(-1)), math.Nextafter(d.max, math.Inf(1)))
		span := d.max - d.min
		if !(span > 0) || math.IsInf(span, 0) {
			span = 1
		}
		for i := 0; i < 25; i++ {
			queries = append(queries, d.min-0.05*span+rng.Float64()*1.1*span)
		}
	}
	for _, c := range d.centroids {
		queries = append(queries, c.mean,
			math.Nextafter(c.mean, math.Inf(-1)), math.Nextafter(c.mean, math.Inf(1)))
	}
	for _, q := range queries {
		got, gerr := d.Rank(q)
		want, werr := fpNaiveRank(d, q)
		if fpErrStr(gerr) != fpErrStr(werr) || (!math.IsNaN(got) && !fpBitsEqual(got, want)) {
			t.Fatalf("%s: Rank(%x=%v) got=(%x,%v) want=(%x,%v)", tag, math.Float64bits(q), q,
				math.Float64bits(got), gerr, math.Float64bits(want), werr)
		}
	}
	ranks := []float64{
		math.NaN(), -1e-9, 0, math.SmallestNonzeroFloat64, 1e-12, 0.001, 0.25, 0.5,
		0.75, 0.999, 1 - 1e-12, math.Nextafter(1, 0), 1, 1 + 1e-9,
	}
	for i := 0; i < 40; i++ {
		ranks = append(ranks, rng.Float64())
	}
	for _, r := range ranks {
		got, gerr := d.Quantile(r)
		want, werr := fpNaiveQuantile(d, r)
		if fpErrStr(gerr) != fpErrStr(werr) || (!math.IsNaN(got) && !fpBitsEqual(got, want)) {
			t.Fatalf("%s: Quantile(%x) got=(%x,%v) want=(%x,%v)", tag, math.Float64bits(r),
				math.Float64bits(got), gerr, math.Float64bits(want), werr)
		}
	}
}

func fpRandValue(rng *rand.Rand, mode int) float64 {
	switch mode {
	case 0: // quantized ties
		return float64(rng.Intn(21)-10) * 0.5
	case 1: // lognormal-like positive values
		return math.Exp(2 * (2*rng.Float64() - 1))
	case 2: // signed zeros and small ints
		switch rng.Intn(5) {
		case 0:
			return math.Copysign(0, -1)
		case 1:
			return 0
		case 2:
			return -1
		default:
			return float64(rng.Intn(5))
		}
	case 3: // large magnitudes
		return (rng.Float64() - 0.5) * 1e100
	default: // arbitrary finite bits
		for {
			v := math.Float64frombits(rng.Uint64())
			if !math.IsNaN(v) && !math.IsInf(v, 0) {
				return v
			}
		}
	}
}

// TestDoubleFastPathRankQuantileMatchBaselineScans compares the cached
// prefix-sum / Eytzinger lookup paths against the original linear scans bit for
// bit over a deterministic mix of sizes, k values, ties and extreme values.
func TestDoubleFastPathRankQuantileMatchBaselineScans(t *testing.T) {
	rng := rand.New(rand.NewSource(0xFA57))
	ks := []uint16{10, 11, 20, 29, 30, 50, 100, 200, 500}
	sizes := []int{1, 2, 3, 5, 17, 100, 1000, 5000}
	cases := 0
	for _, k := range ks {
		for _, n := range sizes {
			for mode := 0; mode < 5; mode++ {
				d, err := NewDouble(k)
				if err != nil {
					t.Fatal(err)
				}
				compressEvery := 0
				if mode%2 == 1 {
					compressEvery = 3 + rng.Intn(40)
				}
				for i := 0; i < n; i++ {
					if err := d.Update(fpRandValue(rng, mode)); err != nil {
						t.Fatal(err)
					}
					if compressEvery > 0 && (i+1)%compressEvery == 0 {
						if _, err := d.Quantile(0.5); err != nil {
							t.Fatal(err)
						}
					}
				}
				tag := fmt.Sprintf("k=%d n=%d mode=%d", k, n, mode)
				fpCheckQueriesAgainstNaive(t, tag+"/initial", d, rng)
				// Mutate and re-query to force cache invalidation repeatedly.
				for step := 0; step < 3; step++ {
					for j := 0; j < 1+rng.Intn(12); j++ {
						if err := d.Update(fpRandValue(rng, mode)); err != nil {
							t.Fatal(err)
						}
					}
					if _, err := d.Rank(0.25); err != nil && !errors.Is(err, ErrEmpty) {
						t.Fatal(err)
					}
					fpCheckQueriesAgainstNaive(t, fmt.Sprintf("%s/step=%d", tag, step), d, rng)
				}
				// Exercise CDF/PMF against the per-point scans too.
				if !d.IsEmpty() {
					lo, hi := d.min, d.max
					span := hi - lo
					if !(span > 0) || math.IsInf(span, 0) {
						span = 1
					}
					pts := make([]float64, 8)
					for i := range pts {
						pts[i] = lo - 0.05*span + float64(i)*0.15*span
					}
					sort.Float64s(pts)
					for i := 1; i < len(pts); i++ {
						if !(pts[i] > pts[i-1]) {
							pts[i] = math.Nextafter(pts[i-1], math.Inf(1))
						}
					}
					got, gerr := d.CDF(pts)
					if gerr != nil {
						t.Fatalf("%s: CDF err %v", tag, gerr)
					}
					for i, pt := range pts {
						want, _ := fpNaiveRank(d, pt)
						if !fpBitsEqual(got[i], want) {
							t.Fatalf("%s: CDF[%d] got=%x want=%x", tag, i, math.Float64bits(got[i]), math.Float64bits(want))
						}
					}
				}
				cases++
			}
		}
	}
	if cases != 9*8*5 {
		t.Fatalf("unexpected case count %d", cases)
	}
}

func fpEncodeRaw(k uint16, flags byte, minV, maxV float64, centroids []doublePrecisionCentroid, buffer []float64) []byte {
	size := 32 + 16*len(centroids) + 8*len(buffer)
	buf := make([]byte, size)
	buf[0] = preambleLongsMultiple
	buf[1] = serialVersion
	buf[2] = 20 // tdigest family id
	binary.LittleEndian.PutUint16(buf[3:], k)
	buf[5] = flags
	binary.LittleEndian.PutUint32(buf[8:], uint32(len(centroids)))
	binary.LittleEndian.PutUint32(buf[12:], uint32(len(buffer)))
	binary.LittleEndian.PutUint64(buf[16:], math.Float64bits(minV))
	binary.LittleEndian.PutUint64(buf[24:], math.Float64bits(maxV))
	off := 32
	for _, c := range centroids {
		binary.LittleEndian.PutUint64(buf[off:], math.Float64bits(c.mean))
		binary.LittleEndian.PutUint64(buf[off+8:], c.weight)
		off += 16
	}
	for _, v := range buffer {
		binary.LittleEndian.PutUint64(buf[off:], math.Float64bits(v))
		off += 8
	}
	return buf
}

// TestDoubleFastPathMergeDecodedEdgeCases covers merged inputs that the fast
// run merge does not normally see: unsorted decoded centroids, duplicate
// means, signed zeros and weights whose total exceeds 2^53.
func TestDoubleFastPathMergeDecodedEdgeCases(t *testing.T) {
	rng := rand.New(rand.NewSource(0xD3C0DE))
	// 1. Unsorted decoded centroids must take the exact stable-sort fallback.
	unsorted := fpEncodeRaw(20, 0, -5, 5, []doublePrecisionCentroid{
		{mean: 3, weight: 2}, {mean: -2, weight: 3}, {mean: 5, weight: 1}, {mean: 0, weight: 4},
	}, nil)
	d, err := DecodeDouble(unsorted)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.Rank(1); err != nil {
		t.Fatal(err)
	}
	fpCheckQueriesAgainstNaive(t, "unsorted-decoded", d, rng)

	// Merge the unsorted sketch both as target and as source; compare every
	// merge result against a fresh reconstruction from the expected input.
	other, _ := NewDouble(20)
	for i := 0; i < 15; i++ {
		_ = other.Update(fpRandValue(rng, 0))
	}
	if err := d.Merge(other); err != nil {
		t.Fatal(err)
	}
	fpCheckQueriesAgainstNaive(t, "unsorted-decoded/merged", d, rng)

	target, _ := NewDouble(20)
	for i := 0; i < 7; i++ {
		_ = target.Update(fpRandValue(rng, 1))
	}
	unsorted2, _ := DecodeDouble(unsorted)
	if err := target.Merge(unsorted2); err != nil {
		t.Fatal(err)
	}
	fpCheckQueriesAgainstNaive(t, "unsorted-as-source", target, rng)

	// 2. Duplicate equal means and mixed signed zeros in sorted order.
	dup := fpEncodeRaw(15, 0, -1, 1, []doublePrecisionCentroid{
		{mean: math.Copysign(0, -1), weight: 2}, {mean: 0, weight: 3},
		{mean: 0, weight: 5}, {mean: 1, weight: 4}, {mean: 1, weight: 6},
	}, []float64{0, math.Copysign(0, -1), 1, 0})
	d2, err := DecodeDouble(dup)
	if err != nil {
		t.Fatal(err)
	}
	fpCheckQueriesAgainstNaive(t, "duplicates-zeros", d2, rng)
	if err := d2.Merge(other); err != nil {
		t.Fatal(err)
	}
	fpCheckQueriesAgainstNaive(t, "duplicates-zeros/merged", d2, rng)

	// 3. Weights with total > 2^53 exercise the sequential Rank fallback.
	big := fpEncodeRaw(50, 0, -10, 10, []doublePrecisionCentroid{
		{mean: -9, weight: 1 << 53},
		{mean: -1, weight: 1 << 53},
		{mean: 0, weight: 1 << 52},
		{mean: 3, weight: 1 << 53},
		{mean: 9, weight: 1 << 53},
	}, nil)
	d3, err := DecodeDouble(big)
	if err != nil {
		t.Fatal(err)
	}
	fpCheckQueriesAgainstNaive(t, "huge-weights", d3, rng)
	if err := d3.Merge(other); err != nil {
		t.Fatal(err)
	}
	fpCheckQueriesAgainstNaive(t, "huge-weights/merged", d3, rng)
}

// TestDoubleFastPathNaNAndOverflowFallback searches deterministic seeds for a
// sketch whose centroid arithmetic overflows into NaN (possible with finite
// inputs), then checks that Rank's exact two-search fallback matches the oracle.
func TestDoubleFastPathNaNAndOverflowFallback(t *testing.T) {
	rng := rand.New(rand.NewSource(0x0A11))
	extremes := []float64{
		math.MaxFloat64, -math.MaxFloat64, math.MaxFloat64 / 2, -math.MaxFloat64 / 2,
		1e308, -1e308, 1.5e308, -1.5e308, 1, -1, 0,
	}
	found := 0
	for seed := 0; seed < 300 && found < 3; seed++ {
		r := rand.New(rand.NewSource(int64(seed + 1)))
		k := uint16(10 + r.Intn(40))
		a, _ := NewDouble(k)
		b, _ := NewDouble(k)
		for i := 0; i < 80+r.Intn(300); i++ {
			va := extremes[r.Intn(len(extremes))]
			vb := extremes[r.Intn(len(extremes))]
			_ = a.Update(va)
			_ = b.Update(vb)
			if i%37 == 36 {
				_, _ = a.Quantile(0.5)
				_, _ = b.Quantile(0.5)
			}
		}
		_, _ = a.Quantile(0.5)
		_, _ = b.Quantile(0.5)
		for rep := 0; rep < 6; rep++ {
			_ = a.Merge(b)
			if a.hasNaNMean {
				break
			}
		}
		if a.hasNaNMean {
			fpCheckQueriesAgainstNaive(t, fmt.Sprintf("nan-overflow/seed=%d", seed), a, rng)
			// Further merges of NaN-mean sketches and round trips must match too.
			_ = a.Merge(b)
			fpCheckQueriesAgainstNaive(t, fmt.Sprintf("nan-overflow/seed=%d/merged", seed), a, rng)
			raw, err := EncodeDouble(a, false)
			if err != nil {
				t.Fatal(err)
			}
			// Decoder rejects NaN centroids, matching baseline behavior.
			if dec, derr := DecodeDouble(raw); derr == nil {
				t.Fatalf("decoded sketch with NaN centroid unexpectedly: %v", dec)
			}
			found++
		}
	}
	if found == 0 {
		t.Skip("no NaN-centroid overflow state found in deterministic search")
	}
}

// TestDoubleStableFloatSortEquivalence checks the value-bucket buffer sort
// against slices.SortStableFunc with exact bit patterns (signed zeros included).
func TestDoubleStableFloatSortEquivalence(t *testing.T) {
	rng := rand.New(rand.NewSource(424242))
	negZero := math.Copysign(0, -1)
	gens := []func(n int) []float64{
		func(n int) []float64 {
			a := make([]float64, n)
			for i := range a {
				a[i] = rng.Float64()*200 - 100
			}
			return a
		},
		func(n int) []float64 {
			a := make([]float64, n)
			for i := range a {
				a[i] = float64(rng.Intn(12)) - 5.5
			}
			return a
		},
		func(n int) []float64 {
			a := make([]float64, n)
			for i := range a {
				switch rng.Intn(4) {
				case 0:
					a[i] = negZero
				case 1:
					a[i] = 0
				case 2:
					a[i] = -1
				default:
					a[i] = 1
				}
			}
			return a
		},
		func(n int) []float64 {
			a := make([]float64, n)
			for i := range a {
				a[i] = math.Exp(rng.Float64() * 30)
			}
			if n > 0 {
				a[rng.Intn(n)] = -1e300
			}
			return a
		},
		func(n int) []float64 { // span overflow -> comparison-sort fallback
			a := make([]float64, n)
			for i := range a {
				if i%2 == 0 {
					a[i] = math.MaxFloat64 / 2
				} else {
					a[i] = -math.MaxFloat64 / 2
				}
			}
			return a
		},
		func(n int) []float64 { // scale overflow -> comparison-sort fallback
			a := make([]float64, n)
			for i := range a {
				a[i] = float64(i) * math.SmallestNonzeroFloat64
			}
			return a
		},
		func(n int) []float64 { // random finite bit patterns
			a := make([]float64, n)
			for i := range a {
				v := math.Float64frombits(rng.Uint64())
				if math.IsNaN(v) || math.IsInf(v, 0) {
					v = 0
				}
				a[i] = v
			}
			return a
		},
		func(n int) []float64 { // skewed: dense cluster plus outliers
			a := make([]float64, n)
			for i := range a {
				a[i] = rng.Float64() * 1e-6
				if i%11 == 0 {
					a[i] = rng.Float64() * 1e9
				}
			}
			return a
		},
	}
	sizes := []int{0, 1, 2, 3, 4, 5, 6, 7, 10, 11, 24, 64, 65, 300, 1000, 1640}
	var sc mergeScratch
	for gi, gen := range gens {
		for _, n := range sizes {
			for rep := 0; rep < 6; rep++ {
				src := gen(n)
				orig := slices.Clone(src)
				dst := make([]float64, n)
				sc.sortFloatsStable(dst, src)
				want := slices.Clone(src)
				slices.SortStableFunc(want, cmp.Compare[float64])
				if len(dst) != len(want) {
					t.Fatalf("gen=%d n=%d length mismatch", gi, n)
				}
				for i := range want {
					if math.Float64bits(dst[i]) != math.Float64bits(want[i]) {
						t.Fatalf("gen=%d n=%d rep=%d mismatch at %d: got=%x want=%x", gi, n, rep, i,
							math.Float64bits(dst[i]), math.Float64bits(want[i]))
					}
				}
				for i := range src {
					if math.Float64bits(src[i]) != math.Float64bits(orig[i]) {
						t.Fatalf("gen=%d n=%d rep=%d source mutated at %d", gi, n, rep, i)
					}
				}
			}
		}
	}
}

// TestDoubleMergeOwnershipAndRoundTrip checks that merging does not modify the
// source sketch, and that the merged target round-trips through serialization
// with identical lookups.
func TestDoubleMergeOwnershipAndRoundTrip(t *testing.T) {
	rng := rand.New(rand.NewSource(777))
	target, _ := NewDouble(DefaultK)
	for i := 0; i < 250; i++ {
		_ = target.Update(fpRandValue(rng, 1))
	}
	sources := make([]*Double, 12)
	before := make([][]byte, len(sources))
	for i := range sources {
		s := fpBuildDigest(t, 50, 400+i*31, rng, i%5)
		if i%2 == 0 {
			_, _ = s.Quantile(0.5) // mix compressed and buffered sources
		}
		sources[i] = s
		raw, err := EncodeDouble(s, true)
		if err != nil {
			t.Fatal(err)
		}
		before[i] = raw
	}
	if err := target.Merge(target); err != nil { // self merge
		t.Fatal(err)
	}
	for i, s := range sources {
		if err := target.Merge(s); err != nil {
			t.Fatal(err)
		}
		after, err := EncodeDouble(s, true)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(before[i], after) {
			t.Fatalf("source %d mutated by Merge", i)
		}
	}
	raw, err := EncodeDouble(target, false)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeDouble(raw)
	if err != nil {
		t.Fatal(err)
	}
	fpCheckQueriesAgainstNaive(t, "merged-roundtrip", decoded, rng)
	raw2, err := EncodeDouble(decoded, false)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(raw, raw2) {
		t.Fatalf("serialization round trip changed bytes")
	}
}

func fpBuildDigest(t *testing.T, k uint16, n int, rng *rand.Rand, mode int) *Double {
	t.Helper()
	d, err := NewDouble(k)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		if err := d.Update(fpRandValue(rng, mode)); err != nil {
			t.Fatal(err)
		}
	}
	return d
}
