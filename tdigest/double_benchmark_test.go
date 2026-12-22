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
	"fmt"
	"math"
	"math/rand"
	"slices"
	"testing"
)

func newBenchmarkDouble(b *testing.B) *Double {
	b.Helper()
	rng := rand.New(rand.NewSource(1))
	sk, err := NewDouble(DefaultK)
	if err != nil {
		b.Fatal(err)
	}
	for i := 0; i < 1_000_000; i++ {
		if err := sk.Update(math.Exp(rng.NormFloat64())); err != nil {
			b.Fatal(err)
		}
	}
	sk.compress()
	return sk
}

func benchmarkSplitPoints(b *testing.B, sk *Double, n int) []float64 {
	b.Helper()
	points := make([]float64, n)
	for i := range points {
		q, err := sk.Quantile(float64(i+1) / float64(n+1))
		if err != nil {
			b.Fatal(err)
		}
		points[i] = q
	}
	return slices.Compact(points)
}

func BenchmarkDouble_CDF(b *testing.B) {
	sk := newBenchmarkDouble(b)
	for _, n := range []int{1, 10, 100, 1000} {
		points := benchmarkSplitPoints(b, sk, n)
		b.Run(fmt.Sprintf("points=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, err := sk.CDF(points); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkDouble_Rank(b *testing.B) {
	sk := newBenchmarkDouble(b)
	points := benchmarkSplitPoints(b, sk, 100)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := sk.Rank(points[i%len(points)]); err != nil {
			b.Fatal(err)
		}
	}
}
