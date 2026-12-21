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
	"fmt"
	"math/rand"
	"testing"
)

func buildREQSketch(n int, seed int64, opts ...SketchOptionFunc) *Sketch {
	rng := rand.New(rand.NewSource(seed))
	sk, err := NewSketch(opts...)
	if err != nil {
		panic(err)
	}
	for i := 0; i < n; i++ {
		if err := sk.Update(rng.Float32() * float32(10*n)); err != nil {
			panic(err)
		}
	}
	return sk
}

func BenchmarkREQSortedViewFresh(b *testing.B) {
	for _, n := range []int{1000, 100000, 1000000} {
		sk := buildREQSketch(n, 1)
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				clone := *sk
				clone.sortedView = nil
				if _, err := clone.SortedView(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkREQRankSingle(b *testing.B) {
	for _, n := range []int{1000, 100000, 1000000} {
		sk := buildREQSketch(n, 1)
		if _, err := sk.SortedView(); err != nil {
			b.Fatal(err)
		}
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := sk.Rank(float32(i%(10*n+1)), WithExclusiveSearch()); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkREQRanksBatch(b *testing.B) {
	for _, n := range []int{1000, 100000, 1000000} {
		sk := buildREQSketch(n, 1)
		if _, err := sk.SortedView(); err != nil {
			b.Fatal(err)
		}
		for _, m := range []int{16, 128, 1024, 4096} {
			rng := rand.New(rand.NewSource(2))
			items := make([]float32, m)
			for i := range items {
				items[i] = rng.Float32() * float32(10*n)
			}
			b.Run(fmt.Sprintf("n=%d/m=%d", n, m), func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := sk.Ranks(items, WithExclusiveSearch()); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func BenchmarkREQRanksBatchSorted(b *testing.B) {
	for _, n := range []int{1000, 100000, 1000000} {
		sk := buildREQSketch(n, 1)
		if _, err := sk.SortedView(); err != nil {
			b.Fatal(err)
		}
		for _, m := range []int{16, 128, 1024, 4096} {
			items := make([]float32, m)
			for i := range items {
				items[i] = float32(i) * float32(10*n) / float32(m)
			}
			b.Run(fmt.Sprintf("n=%d/m=%d", n, m), func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := sk.Ranks(items, WithExclusiveSearch()); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func BenchmarkREQCDFBatch(b *testing.B) {
	for _, n := range []int{1000, 100000, 1000000} {
		sk := buildREQSketch(n, 1)
		if _, err := sk.SortedView(); err != nil {
			b.Fatal(err)
		}
		for _, m := range []int{16, 128, 1024, 4096} {
			pts := make([]float32, m)
			for i := range pts {
				pts[i] = float32(i) * float32(10*n) / float32(m)
			}
			b.Run(fmt.Sprintf("n=%d/m=%d", n, m), func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := sk.CDF(pts, true); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func BenchmarkREQQuantileSingle(b *testing.B) {
	for _, n := range []int{1000, 100000, 1000000} {
		sk := buildREQSketch(n, 1)
		if _, err := sk.SortedView(); err != nil {
			b.Fatal(err)
		}
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := sk.Quantile(float64(i%1001)/1000.0, WithExclusiveSearch()); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkREQQuantilesBatch(b *testing.B) {
	for _, n := range []int{1000, 100000, 1000000} {
		sk := buildREQSketch(n, 1)
		if _, err := sk.SortedView(); err != nil {
			b.Fatal(err)
		}
		for _, m := range []int{16, 128, 1024, 4096} {
			ranks := make([]float64, m)
			for i := range ranks {
				ranks[i] = float64(i) / float64(m)
			}
			b.Run(fmt.Sprintf("n=%d/m=%d", n, m), func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := sk.Quantiles(ranks, WithExclusiveSearch()); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func BenchmarkREQQuantilesBatchUnsorted(b *testing.B) {
	for _, n := range []int{1000, 100000, 1000000} {
		sk := buildREQSketch(n, 1)
		if _, err := sk.SortedView(); err != nil {
			b.Fatal(err)
		}
		for _, m := range []int{128, 1024, 4096} {
			rng := rand.New(rand.NewSource(3))
			ranks := make([]float64, m)
			for i := range ranks {
				ranks[i] = rng.Float64()
			}
			b.Run(fmt.Sprintf("n=%d/m=%d", n, m), func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := sk.Quantiles(ranks, WithExclusiveSearch()); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func BenchmarkREQPMFBatch(b *testing.B) {
	for _, n := range []int{1000, 100000, 1000000} {
		sk := buildREQSketch(n, 1)
		if _, err := sk.SortedView(); err != nil {
			b.Fatal(err)
		}
		for _, m := range []int{128, 1024, 4096} {
			pts := make([]float32, m)
			for i := range pts {
				pts[i] = float32(i) * float32(10*n) / float32(m)
			}
			b.Run(fmt.Sprintf("n=%d/m=%d", n, m), func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := sk.PMF(pts, WithExclusiveSearch()); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
