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

package filters

import (
	"fmt"
	"testing"
)

var benchBloomSizes = []struct {
	name string
	bits uint64
}{
	{"small", 95872},    // default filter: 10k items @ 1% FPP, 1498 words
	{"medium", 1048576}, // 128 KiB bit array
	{"large", 16777216}, // 2 MiB bit array
}

func newBenchBloom(b *testing.B, bits uint64) BloomFilter {
	b.Helper()
	bf, err := NewBloomFilterBySize(bits, 7, WithSeed(DefaultSeed))
	if err != nil {
		b.Fatal(err)
	}
	// Populate to a modest occupancy so the filter is realistic; setup is not timed.
	n := int(float64(bits) * 0.693147 / 7.0 / 10.0)
	if n < 16 {
		n = 16
	}
	for i := 0; i < n; i++ {
		_ = bf.UpdateUInt64(uint64(i))
	}
	_ = bf.BitsUsed() // start from a clean cached bit count
	return bf
}

func BenchmarkUpdateThenQueryUInt64(b *testing.B) {
	for _, s := range benchBloomSizes {
		b.Run(s.name, func(b *testing.B) {
			bf := newBenchBloom(b, s.bits)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				k := uint64(i)
				_ = bf.UpdateUInt64(k)
				if !bf.QueryUInt64(k) {
					b.Fatal("false negative")
				}
			}
		})
	}
}

func BenchmarkIsEmptyAfterUpdate(b *testing.B) {
	for _, s := range benchBloomSizes {
		b.Run(s.name, func(b *testing.B) {
			bf := newBenchBloom(b, s.bits)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_ = bf.UpdateUInt64(uint64(i))
				_ = bf.IsEmpty()
			}
		})
	}
}

func BenchmarkBitsUsedAfterUpdate(b *testing.B) {
	for _, s := range benchBloomSizes {
		b.Run(s.name, func(b *testing.B) {
			bf := newBenchBloom(b, s.bits)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_ = bf.UpdateUInt64(uint64(i))
				_ = bf.BitsUsed()
			}
		})
	}
}

func BenchmarkQueryAndUpdateThenIsEmpty(b *testing.B) {
	for _, s := range benchBloomSizes {
		b.Run(s.name, func(b *testing.B) {
			bf := newBenchBloom(b, s.bits)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_ = bf.QueryAndUpdateUInt64(uint64(i))
				_ = bf.IsEmpty()
			}
		})
	}
}

func BenchmarkUpdateThenQueryFloat64(b *testing.B) {
	for _, s := range benchBloomSizes {
		b.Run(s.name, func(b *testing.B) {
			bf := newBenchBloom(b, s.bits)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				v := float64(i) + 0.5
				_ = bf.UpdateFloat64(v)
				if !bf.QueryFloat64(v) {
					b.Fatal("false negative")
				}
			}
		})
	}
}

func BenchmarkUpdateThenQueryString(b *testing.B) {
	keys := make([]string, 1024)
	for i := range keys {
		keys[i] = fmt.Sprintf("user:%010d", i)
	}
	for _, s := range benchBloomSizes {
		b.Run(s.name, func(b *testing.B) {
			bf := newBenchBloom(b, s.bits)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				k := keys[i&1023]
				_ = bf.UpdateString(k)
				if !bf.QueryString(k) {
					b.Fatal("false negative")
				}
			}
		})
	}
}
