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
	"fmt"
	"math"
	"sort"
	"testing"
)

// Deterministic splitmix64 generator so benchmark data never changes across runs.
type benchRNG uint64

func (r *benchRNG) next() uint64 {
	*r += 0x9e3779b97f4a7c15
	z := uint64(*r)
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

func (r *benchRNG) value() float64 {
	u := float64(r.next()>>11) / float64(uint64(1)<<53)
	v := math.Exp(2.0 * (2.0*u - 1.0)) // lognormal-ish (median 1, range ~0.14..7.4)
	if r.next()%5 == 0 {
		v = math.Round(v*8) / 8 // ties / quantization common in real metrics
	}
	return v
}

var benchSink uint64
var benchSinkF float64

func benchValues(n int) []float64 {
	vals := make([]float64, n)
	rng := benchRNG(0xC0FFEE)
	for i := range vals {
		vals[i] = rng.value()
	}
	return vals
}

func benchBuild(n int, k uint16, vals []float64) *Double {
	d, err := NewDouble(k)
	if err != nil {
		panic(err)
	}
	for _, v := range vals {
		if err := d.Update(v); err != nil {
			panic(err)
		}
	}
	return d
}

func benchSizes() []struct {
	name string
	n    int
} {
	return []struct {
		name string
		n    int
	}{
		{"small/1k", 1_000},
		{"medium/100k", 100_000},
		{"large/1M", 1_000_000},
	}
}

func BenchmarkDoubleUpdate(b *testing.B) {
	for _, sz := range benchSizes() {
		vals := benchValues(sz.n)
		b.Run(sz.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(sz.n))
			for i := 0; i < b.N; i++ {
				d, _ := NewDouble(DefaultK)
				for _, v := range vals {
					_ = d.Update(v)
				}
				benchSink = d.TotalWeight()
			}
		})
	}
}

// benchFullBufferDigest builds a digest with a completely full pending buffer on top of
// an existing centroid population (the state right before Update triggers compress).
func benchFullBufferDigest(k uint16) *Double {
	d, _ := NewDouble(k)
	rng := benchRNG(0xBEEF)
	full := d.centroidsCapacity * bufferMultiplier
	for i := 0; i < full+full/2; i++ {
		_ = d.Update(rng.value())
	}
	for len(d.buffer) < full {
		_ = d.Update(rng.value())
	}
	return d
}

func BenchmarkDoubleCompress(b *testing.B) {
	for _, k := range []uint16{50, 200, 800} {
		b.Run(fmt.Sprintf("k=%d", k), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				d := benchFullBufferDigest(k)
				b.StartTimer()
				d.compress()
				benchSink = d.TotalWeight() + uint64(len(d.centroids))
			}
		})
	}
}

func BenchmarkDoubleMergeInto(b *testing.B) {
	sizes := []struct {
		name  string
		count int
	}{
		{"small/1k", 1},
		{"medium/100k", 100},
		{"large/1M", 1000},
	}
	for _, kind := range []string{"buffered", "compressed"} {
		for _, sz := range sizes {
			vals := benchValues(sz.count * 1000)
			sources := make([]*Double, sz.count)
			for i := range sources {
				s := benchBuild(1000, DefaultK, vals[i*1000:(i+1)*1000])
				if kind == "compressed" {
					s.compress()
				}
				sources[i] = s
			}
			b.Run(kind+"/"+sz.name, func(b *testing.B) {
				b.ReportAllocs()
				b.SetBytes(int64(sz.count * 1000))
				for i := 0; i < b.N; i++ {
					target, _ := NewDouble(DefaultK)
					for _, s := range sources {
						if err := target.Merge(s); err != nil {
							b.Fatal(err)
						}
					}
					benchSink = target.TotalWeight()
				}
			})
		}
	}
}

func benchQueryValues(d *Double, n int) []float64 {
	vals := make([]float64, n)
	rng := benchRNG(0x1234567)
	lo := d.min
	hi := d.max
	span := hi - lo
	if span <= 0 {
		span = 1
	}
	for i := range vals {
		u := float64(rng.next()>>11) / float64(uint64(1)<<53)
		vals[i] = lo - 0.02*span + u*1.04*span
	}
	return vals
}

func benchRanks(n int) []float64 {
	ranks := make([]float64, n)
	rng := benchRNG(0x7654321)
	for i := range ranks {
		ranks[i] = float64(rng.next()>>11) / float64(uint64(1)<<53)
	}
	return ranks
}

func BenchmarkDoubleRankQueries(b *testing.B) {
	for _, sz := range benchSizes() {
		d := benchBuild(sz.n, DefaultK, benchValues(sz.n))
		if _, err := d.Rank(d.min); err != nil { // warm up: triggers compress
			b.Fatal(err)
		}
		queries := benchQueryValues(d, 1000)
		b.Run(sz.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				var acc float64
				for _, q := range queries {
					r, err := d.Rank(q)
					if err != nil {
						b.Fatal(err)
					}
					acc += r
				}
				benchSinkF = acc
			}
		})
	}
}

// BenchmarkDoubleQuantileBatch includes the first lookup on a compressed
// digest. Unlike the warm benchmark, it shows the cost of building the
// index for applications that request only a few percentiles per snapshot.
func BenchmarkDoubleQuantileBatch(b *testing.B) {
	const n = 1_000_000
	d := benchBuild(n, DefaultK, benchValues(n))
	d.compress()
	ranks := benchRanks(1000)
	for _, count := range []int{1, 3, 10, 100, 1000} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				// Share the immutable centroids, but start without lookup caches.
				fresh := *d
				for _, rank := range ranks[:count] {
					q, err := fresh.Quantile(rank)
					if err != nil {
						b.Fatal(err)
					}
					benchSinkF = q
				}
			}
		})
	}
}

func BenchmarkDoubleQuantileQueries(b *testing.B) {
	ranks := benchRanks(1000)
	for _, sz := range benchSizes() {
		d := benchBuild(sz.n, DefaultK, benchValues(sz.n))
		if _, err := d.Quantile(0.5); err != nil { // warm up: triggers compress
			b.Fatal(err)
		}
		b.Run(sz.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				var acc float64
				for _, r := range ranks {
					q, err := d.Quantile(r)
					if err != nil {
						b.Fatal(err)
					}
					acc += q
				}
				benchSinkF = acc
			}
		})
	}
}

func BenchmarkDoubleCDF(b *testing.B) {
	for _, sz := range benchSizes() {
		d := benchBuild(sz.n, DefaultK, benchValues(sz.n))
		pts := benchQueryValues(d, 100)
		sort.Float64s(pts)
		for i := 1; i < len(pts); i++ {
			if pts[i] == pts[i-1] {
				pts[i] = math.Nextafter(pts[i-1], math.Inf(1))
			}
		}
		if _, err := d.CDF(pts); err != nil { // warm up: triggers compress
			b.Fatal(err)
		}
		b.Run(sz.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				res, err := d.CDF(pts)
				if err != nil {
					b.Fatal(err)
				}
				benchSinkF = res[len(res)-2]
			}
		})
	}
}

// Single first lookup on a sketch with a pending (uncompressed) buffer. The pending sketch
// is restored from its serialized-with-buffer form outside the timer each iteration.
func BenchmarkDoubleRankPending(b *testing.B) {
	for _, sz := range benchSizes() {
		d := benchBuild(sz.n, DefaultK, benchValues(sz.n))
		raw, err := EncodeDouble(d, true)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(sz.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				sk, err := DecodeDouble(raw)
				if err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
				r, err := sk.Rank(0.5)
				if err != nil {
					b.Fatal(err)
				}
				benchSinkF = r
			}
		})
	}
}

func BenchmarkDoubleQuantilePending(b *testing.B) {
	for _, sz := range benchSizes() {
		d := benchBuild(sz.n, DefaultK, benchValues(sz.n))
		raw, err := EncodeDouble(d, true)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(sz.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				sk, err := DecodeDouble(raw)
				if err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
				q, err := sk.Quantile(0.5)
				if err != nil {
					b.Fatal(err)
				}
				benchSinkF = q
			}
		})
	}
}

func BenchmarkDoubleEncodeDecode(b *testing.B) {
	for _, sz := range benchSizes() {
		d := benchBuild(sz.n, DefaultK, benchValues(sz.n))
		d.compress()
		raw, err := EncodeDouble(d, false)
		if err != nil {
			b.Fatal(err)
		}
		b.Run("encode/"+sz.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				out, err := EncodeDouble(d, false)
				if err != nil {
					b.Fatal(err)
				}
				benchSink = uint64(len(out))
			}
		})
		b.Run("decode/"+sz.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				sk, err := DecodeDouble(raw)
				if err != nil {
					b.Fatal(err)
				}
				benchSink = sk.TotalWeight()
			}
		})
	}
}

func BenchmarkDoubleStreamEncode(b *testing.B) {
	d := benchBuild(100_000, DefaultK, benchValues(100_000))
	raw, err := EncodeDouble(d, false)
	if err != nil {
		b.Fatal(err)
	}
	b.Run("stream", func(b *testing.B) {
		b.ReportAllocs()
		var buf bytes.Buffer
		for i := 0; i < b.N; i++ {
			buf.Reset()
			enc := NewDoubleEncoder(&buf, false)
			if err := enc.Encode(d); err != nil {
				b.Fatal(err)
			}
			benchSink = uint64(buf.Len())
		}
	})
	_ = raw
}
