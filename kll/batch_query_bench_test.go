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
	"fmt"
	"math/rand"
	"testing"

	"github.com/apache/datasketches-go/common"
)

func lessFloat64(a, b float64) bool { return a < b }
func lessInt64(a, b int64) bool     { return a < b }

func buildKLLIntSketch(n int, seed int64) *ItemsSketch[int64] {
	rng := rand.New(rand.NewSource(seed))
	sk, err := NewKllItemsSketchWithDefault[int64](lessInt64, common.ItemSketchLongSerDe{})
	if err != nil {
		panic(err)
	}
	for i := 0; i < n; i++ {
		sk.Update(rng.Int63n(int64(n)*10 + 1))
	}
	return sk
}

func buildKLLFloatSketch(n int, seed int64) *ItemsSketch[float64] {
	rng := rand.New(rand.NewSource(seed))
	sk, err := NewKllItemsSketchWithDefault[float64](lessFloat64, common.ItemSketchDoubleSerDe{})
	if err != nil {
		panic(err)
	}
	for i := 0; i < n; i++ {
		sk.Update(rng.Float64() * float64(n))
	}
	return sk
}

func BenchmarkKLLGetSortedViewFresh(b *testing.B) {
	for _, n := range []int{1000, 100000, 1000000} {
		sk := buildKLLIntSketch(n, 1)
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				clone := *sk
				clone.sortedView = nil
				if _, err := clone.GetSortedView(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkKLLRankSingle(b *testing.B) {
	for _, n := range []int{1000, 100000, 1000000} {
		sk := buildKLLIntSketch(n, 1)
		if _, err := sk.GetSortedView(); err != nil {
			b.Fatal(err)
		}
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := sk.GetRank(int64(i%(10*n+1)), true); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkKLLRanksBatch(b *testing.B) {
	for _, n := range []int{1000, 100000, 1000000} {
		sk := buildKLLIntSketch(n, 1)
		if _, err := sk.GetSortedView(); err != nil {
			b.Fatal(err)
		}
		for _, m := range []int{16, 128, 1024, 4096} {
			rng := rand.New(rand.NewSource(2))
			items := make([]int64, m)
			for i := range items {
				items[i] = rng.Int63n(int64(n)*10 + 1)
			}
			b.Run(fmt.Sprintf("n=%d/m=%d", n, m), func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := sk.GetRanks(items, true); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func BenchmarkKLLRanksBatchSorted(b *testing.B) {
	for _, n := range []int{1000, 100000, 1000000} {
		sk := buildKLLIntSketch(n, 1)
		if _, err := sk.GetSortedView(); err != nil {
			b.Fatal(err)
		}
		for _, m := range []int{16, 128, 1024, 4096} {
			items := make([]int64, m)
			for i := range items {
				items[i] = int64(i) * int64(10*n) / int64(m)
			}
			b.Run(fmt.Sprintf("n=%d/m=%d", n, m), func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := sk.GetRanks(items, true); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func BenchmarkKLLCDFBatch(b *testing.B) {
	for _, n := range []int{1000, 100000, 1000000} {
		sk := buildKLLIntSketch(n, 1)
		if _, err := sk.GetSortedView(); err != nil {
			b.Fatal(err)
		}
		for _, m := range []int{16, 128, 1024, 4096} {
			pts := make([]int64, m)
			for i := range pts {
				pts[i] = int64(i) * int64(10*n) / int64(m)
			}
			b.Run(fmt.Sprintf("n=%d/m=%d", n, m), func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := sk.GetCDF(pts, true); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func BenchmarkKLLQuantileSingle(b *testing.B) {
	for _, n := range []int{1000, 100000, 1000000} {
		sk := buildKLLIntSketch(n, 1)
		if _, err := sk.GetSortedView(); err != nil {
			b.Fatal(err)
		}
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := sk.GetQuantile(float64(i%1001)/1000.0, true); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkKLLQuantilesBatch(b *testing.B) {
	for _, n := range []int{1000, 100000, 1000000} {
		sk := buildKLLIntSketch(n, 1)
		if _, err := sk.GetSortedView(); err != nil {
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
					if _, err := sk.GetQuantiles(ranks, true); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func BenchmarkKLLQuantilesBatchUnsorted(b *testing.B) {
	for _, n := range []int{1000, 100000, 1000000} {
		sk := buildKLLIntSketch(n, 1)
		if _, err := sk.GetSortedView(); err != nil {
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
					if _, err := sk.GetQuantiles(ranks, true); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func BenchmarkKLLPMFBatch(b *testing.B) {
	for _, n := range []int{1000, 100000, 1000000} {
		sk := buildKLLIntSketch(n, 1)
		if _, err := sk.GetSortedView(); err != nil {
			b.Fatal(err)
		}
		for _, m := range []int{128, 1024, 4096} {
			pts := make([]int64, m)
			for i := range pts {
				pts[i] = int64(i) * int64(10*n) / int64(m)
			}
			b.Run(fmt.Sprintf("n=%d/m=%d", n, m), func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := sk.GetPMF(pts, true); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
