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

package internal

import (
	"encoding/binary"
	"testing"

	"github.com/twmb/murmur3"
)

func TestByteArrRemainderGT8(t *testing.T) {
	key := []byte("The quick brown fox jumps over the lazy dog")
	resultLo, resultHi := HashByteArrMurmur3(key, 0, len(key), 0)
	h1 := uint64(0xe34bbc7bbc071b6c)
	h2 := uint64(0x7a433ca9c49a9347)
	if resultLo != h1 {
		t.Errorf("expected %v, got %v", h1, resultLo)
	}
	if resultHi != h2 {
		t.Errorf("expected %v, got %v", h2, resultHi)
	}
}

func BenchmarkHashCharSliceMurmur3(b *testing.B) {
	b.Run("custom murmur3", func(b *testing.B) {
		key := []byte("The quick brown fox jumps over the lazy dog")
		for i := 0; i < b.N; i++ {
			HashCharSliceMurmur3(key, 0, len(key), 0)
		}
	})

	b.Run("stdlib murmur3", func(b *testing.B) {
		key := []byte("The quick brown fox jumps over the lazy dog")
		for i := 0; i < b.N; i++ {
			murmur3.SeedSum128(DEFAULT_UPDATE_SEED, DEFAULT_UPDATE_SEED, key)
		}
	})

}

func TestIntSliceHashesMatchByteHash(t *testing.T) {
	const seed = DEFAULT_UPDATE_SEED
	ints := []int32{1, -2, 3, -4, 5, -6, 7, -8, 9}
	longs := []int64{1, -2, 3, -4, 5}

	var b []byte
	for n := 1; n <= len(ints); n++ {
		b = binary.LittleEndian.AppendUint32(b, uint32(ints[n-1]))
		wantLo, wantHi := murmur3.SeedSum128(seed, seed, b)
		if lo, hi := HashInt32SliceMurmur3(ints, 0, n, seed); lo != wantLo || hi != wantHi {
			t.Errorf("int32 len %d: expected %x %x, got %x %x", n, wantLo, wantHi, lo, hi)
		}
	}

	b = nil
	for n := 1; n <= len(longs); n++ {
		b = binary.LittleEndian.AppendUint64(b, uint64(longs[n-1]))
		wantLo, wantHi := murmur3.SeedSum128(seed, seed, b)
		if lo, hi := HashInt64SliceMurmur3(longs, 0, n, seed); lo != wantLo || hi != wantHi {
			t.Errorf("int64 len %d: expected %x %x, got %x %x", n, wantLo, wantHi, lo, hi)
		}
	}
}
