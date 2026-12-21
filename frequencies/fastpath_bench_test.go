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

package frequencies

import (
	"fmt"
	"strconv"
	"testing"

	"github.com/apache/datasketches-go/common"
)

var fpSinkBytes []byte
var fpSinkString string
var fpSinkRows []Row
var fpSinkRowsItem []RowItem[string]

var fpSizes = []int{48, 768, 12288}

func fpLgMaxFor(n int) int {
	need := (n*4 + 2) / 3
	m, lg := 8, 3
	for m < need {
		m <<= 1
		lg++
	}
	return lg
}

func fpBuildLongs(n int) *LongsSketch {
	sk, err := NewLongsSketchWithMaxMapSize(1 << fpLgMaxFor(n))
	if err != nil {
		panic(err)
	}
	for i := 0; i < n; i++ {
		k := (i*7919 + 104729) % n
		if err := sk.UpdateMany(int64(k)+1000, int64(i%97)+1); err != nil {
			panic(err)
		}
	}
	return sk
}

func fpBuildItems(n, keyPad int) *ItemsSketch[string] {
	sk, err := NewFrequencyItemsSketchWithMaxMapSize[string](1<<fpLgMaxFor(n), common.ItemSketchStringHasher{}, common.ItemSketchStringSerDe{})
	if err != nil {
		panic(err)
	}
	pad := ""
	for i := 0; i < keyPad; i++ {
		pad += "x"
	}
	for i := 0; i < n; i++ {
		k := (i*7919 + 104729) % n
		key := "item-" + strconv.Itoa(k+1000) + pad
		if err := sk.UpdateMany(key, int64(i%97)+1); err != nil {
			panic(err)
		}
	}
	return sk
}

func BenchmarkFrequentToStringLongs(b *testing.B) {
	for _, n := range fpSizes {
		sk := fpBuildLongs(n)
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				s, err := sk.ToString()
				if err != nil {
					b.Fatal(err)
				}
				fpSinkString = s
			}
		})
	}
}

func BenchmarkFrequentToStringItems(b *testing.B) {
	for _, n := range fpSizes {
		sk := fpBuildItems(n, 0)
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				s, err := sk.ToString()
				if err != nil {
					b.Fatal(err)
				}
				fpSinkString = s
			}
		})
	}
}

func BenchmarkFrequentSelectiveQueryItems(b *testing.B) {
	for _, keyPad := range []int{0, 128} {
		for _, n := range fpSizes {
			sk := fpBuildItems(n, keyPad)
			b.Run(fmt.Sprintf("pad=%d/n=%d", keyPad, n), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					rows, err := sk.GetFrequentItemsWithThreshold(96, ErrorTypeEnum.NoFalsePositives)
					if err != nil {
						b.Fatal(err)
					}
					fpSinkRowsItem = rows
				}
			})
		}
	}
}

func BenchmarkFrequentSelectiveQueryLongs(b *testing.B) {
	for _, n := range fpSizes {
		sk := fpBuildLongs(n)
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				rows, err := sk.GetFrequentItemsWithThreshold(96, ErrorTypeEnum.NoFalsePositives)
				if err != nil {
					b.Fatal(err)
				}
				fpSinkRows = rows
			}
		})
	}
}

func fpBuildPurgedItems(b *testing.B, maxMap int) *ItemsSketch[string] {
	b.Helper()
	sk, err := NewFrequencyItemsSketchWithMaxMapSize[string](maxMap, common.ItemSketchStringHasher{}, common.ItemSketchStringSerDe{})
	if err != nil {
		b.Fatal(err)
	}
	state := uint64(0xc0ffee)
	next := func() uint64 {
		state += 0x9e3779b97f4a7c15
		z := state
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		return z ^ (z >> 31)
	}
	for i := 0; i < 200000; i++ {
		if err := sk.Update("item-" + strconv.Itoa(int(next()%uint64(maxMap*8)))); err != nil {
			b.Fatal(err)
		}
	}
	return sk
}

func BenchmarkFrequentPurgedQueryItems(b *testing.B) {
	sk := fpBuildPurgedItems(b, 16384)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		rows, err := sk.GetFrequentItems(ErrorTypeEnum.NoFalsePositives)
		if err != nil {
			b.Fatal(err)
		}
		fpSinkRowsItem = rows
	}
}
