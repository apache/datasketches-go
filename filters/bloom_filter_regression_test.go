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
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"hash"
	"math"
	"strconv"
	"testing"
)

// traceRNG is a small deterministic SplitMix64 generator so the differential
// trace below does not depend on math/rand internals.
type traceRNG struct{ state uint64 }

func (r *traceRNG) next() uint64 {
	r.state += 0x9E3779B97F4A7C15
	z := r.state
	z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9
	z = (z ^ (z >> 27)) * 0x94D049BB133111EB
	return z ^ (z >> 31)
}

func hashBool(h hash.Hash, v bool) {
	if v {
		h.Write([]byte{1})
	} else {
		h.Write([]byte{0})
	}
}

func hashUint64(h hash.Hash, v uint64) {
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], v)
	h.Write(buf[:])
}

func hashString(h hash.Hash, s string) {
	hashUint64(h, uint64(len(s)))
	h.Write([]byte(s))
}

func hashBytes(h hash.Hash, b []byte) {
	hashUint64(h, uint64(len(b)))
	h.Write(b)
}

func assertExactCache(t *testing.T, bf BloomFilter) {
	t.Helper()
	impl, ok := bf.(*bloomFilterImpl)
	if !ok {
		t.Fatalf("unexpected implementation type %T", bf)
	}
	if impl.isDirty {
		t.Fatalf("cache unexpectedly marked dirty: numBitsSet=%d actual=%d",
			impl.numBitsSet, countBitsSet(impl.bitArray))
	}
	if actual := countBitsSet(impl.bitArray); impl.numBitsSet != actual {
		t.Fatalf("cached numBitsSet=%d, actual=%d", impl.numBitsSet, actual)
	}
	if got := bf.BitsUsed(); got != impl.numBitsSet {
		t.Fatalf("BitsUsed()=%d, cached=%d", got, impl.numBitsSet)
	}
	if got, want := bf.IsEmpty(), impl.numBitsSet == 0; got != want {
		t.Fatalf("IsEmpty()=%v, want %v", got, want)
	}
}

func TestBloomFilterCacheStaysExact(t *testing.T) {
	t.Run("all update and query-and-update paths", func(t *testing.T) {
		bf, err := NewBloomFilterBySize(4096, 5, WithSeed(0xC0FFEE))
		if err != nil {
			t.Fatal(err)
		}
		assertExactCache(t, bf)

		steps := []struct {
			name string
			run  func()
		}{
			{"UpdateUInt64", func() { _ = bf.UpdateUInt64(42) }},
			{"UpdateInt64", func() { _ = bf.UpdateInt64(-123456789) }},
			{"UpdateString", func() { _ = bf.UpdateString("hello world") }},
			{"UpdateSlice", func() { _ = bf.UpdateSlice([]byte{1, 2, 3, 4, 5}) }},
			{"UpdateFloat64", func() { _ = bf.UpdateFloat64(3.14159) }},
			{"UpdateInt64Array", func() { _ = bf.UpdateInt64Array([]int64{7, -8, 9}) }},
			{"UpdateFloat64Array", func() { _ = bf.UpdateFloat64Array([]float64{1.5, -2.25}) }},
			{"QueryAndUpdateUInt64 new", func() { _ = bf.QueryAndUpdateUInt64(43) }},
			{"QueryAndUpdateInt64 new", func() { _ = bf.QueryAndUpdateInt64(-99) }},
			{"QueryAndUpdateString new", func() { _ = bf.QueryAndUpdateString("another") }},
			{"QueryAndUpdateSlice new", func() { _ = bf.QueryAndUpdateSlice([]byte{9, 8, 7}) }},
			{"QueryAndUpdateFloat64 new", func() { _ = bf.QueryAndUpdateFloat64(math.NaN()) }},
			{"QueryAndUpdateInt64Array new", func() { _ = bf.QueryAndUpdateInt64Array([]int64{11, 12}) }},
			{"QueryAndUpdateFloat64Array new", func() { _ = bf.QueryAndUpdateFloat64Array([]float64{-0.5, 4.5}) }},
			{"QueryAndUpdateUInt64 hit", func() { _ = bf.QueryAndUpdateUInt64(42) }},
			{"QueryAndUpdateString hit", func() { _ = bf.QueryAndUpdateString("hello world") }},
			{"QueryUInt64 hit", func() {
				if !bf.QueryUInt64(42) {
					t.Fatal("false negative")
				}
			}},
			{"QueryFloat64 hit", func() {
				if !bf.QueryFloat64(3.14159) {
					t.Fatal("false negative")
				}
			}},
			{"QueryString hit", func() {
				if !bf.QueryString("hello world") {
					t.Fatal("false negative")
				}
			}},
		}
		for _, step := range steps {
			step.run()
			assertExactCache(t, bf)
		}

		// Serialization must use the exact cached count and round-trip cleanly.
		data, err := bf.ToCompactSlice()
		if err != nil {
			t.Fatal(err)
		}
		impl := bf.(*bloomFilterImpl)
		if got := extractNumBitsSet(data); got != impl.numBitsSet {
			t.Fatalf("serialized numBitsSet=%d, want %d", got, impl.numBitsSet)
		}
		assertExactCache(t, bf)
		roundTripped, err := NewBloomFilterFromSlice(data)
		if err != nil {
			t.Fatal(err)
		}
		assertExactCache(t, roundTripped)
		if roundTripped.BitsUsed() != bf.BitsUsed() {
			t.Fatalf("round-trip BitsUsed=%d, want %d", roundTripped.BitsUsed(), bf.BitsUsed())
		}

		// Empty inputs must remain no-ops and must not mark the cache dirty.
		empty, _ := NewBloomFilterBySize(256, 3, WithSeed(1))
		if err := empty.UpdateString(""); err != nil {
			t.Fatal(err)
		}
		if err := empty.UpdateInt64Array(nil); err != nil {
			t.Fatal(err)
		}
		if err := empty.UpdateFloat64Array([]float64{}); err != nil {
			t.Fatal(err)
		}
		if empty.QueryString("") || empty.QueryAndUpdateString("") {
			t.Fatal("empty string must not match")
		}
		if empty.BitsUsed() != 0 || !empty.IsEmpty() {
			t.Fatalf("empty operations changed filter: bits=%d", empty.BitsUsed())
		}
		assertExactCache(t, empty)
	})

	t.Run("dirty deserialization and manual dirty state still recompute", func(t *testing.T) {
		bf, err := NewBloomFilterBySize(512, 4, WithSeed(77))
		if err != nil {
			t.Fatal(err)
		}
		for i := uint64(0); i < 40; i++ {
			_ = bf.UpdateUInt64(i)
		}
		data, err := bf.ToCompactSlice()
		if err != nil {
			t.Fatal(err)
		}
		insertNumBitsSet(data, dirtyBitsValue)
		got, err := NewBloomFilterFromSlice(data)
		if err != nil {
			t.Fatal(err)
		}
		assertExactCache(t, got)
		if got.BitsUsed() != bf.BitsUsed() {
			t.Fatalf("dirty deserialization BitsUsed=%d, want %d", got.BitsUsed(), bf.BitsUsed())
		}

		// A manually constructed dirty filter keeps the old recompute behavior.
		manual := &bloomFilterImpl{
			seed:         1,
			numHashes:    3,
			isDirty:      true,
			capacityBits: 192,
			numBitsSet:   999, // deliberately stale
			bitArray:     []uint64{0b101, 0, 1 << 63},
		}
		if got := manual.BitsUsed(); got != 3 {
			t.Fatalf("manual dirty BitsUsed=%d, want 3", got)
		}
		if manual.isDirty {
			t.Fatal("manual dirty filter should clear dirty after recount")
		}
		_ = manual.UpdateUInt64(7)
		assertExactCache(t, manual)
	})
}

func TestFloat64HashPathEquivalence(t *testing.T) {
	rng := &traceRNG{state: 0x123456789ABCDEF}
	canonical := func(v float64) uint64 {
		switch {
		case v == 0.0:
			return 0
		case math.IsNaN(v):
			return 0x7ff8000000000000
		case math.IsInf(v, 1):
			return 0x7ff0000000000000
		case math.IsInf(v, -1):
			return 0xfff0000000000000
		default:
			return math.Float64bits(v)
		}
	}
	specials := []float64{0.0, math.Copysign(0, -1), math.NaN(), math.Inf(1), math.Inf(-1),
		math.SmallestNonzeroFloat64, -math.SmallestNonzeroFloat64, math.MaxFloat64, -math.MaxFloat64, 1.5, -2.25}
	cases := 0
	for group := 0; group < 100; group++ {
		seed := rng.next()
		numHashes := uint16(1 + rng.next()%8)
		numBits := uint64(512 + rng.next()%4096)
		ref, err := NewBloomFilterBySize(numBits, numHashes, WithSeed(seed))
		if err != nil {
			t.Fatal(err)
		}
		got, err := NewBloomFilterBySize(numBits, numHashes, WithSeed(seed))
		if err != nil {
			t.Fatal(err)
		}
		var buf [8]byte
		for j := 0; j < 100; j++ {
			var v float64
			if j < len(specials) {
				v = specials[j]
			} else {
				v = math.Float64frombits(rng.next())
			}
			binary.LittleEndian.PutUint64(buf[:], canonical(v))
			refUpdateErr := ref.UpdateSlice(buf[:])
			gotUpdateErr := got.UpdateFloat64(v)
			if (refUpdateErr == nil) != (gotUpdateErr == nil) {
				t.Fatalf("UpdateFloat64 error mismatch for %x", math.Float64bits(v))
			}
			if ref.QuerySlice(buf[:]) != got.QueryFloat64(v) {
				t.Fatalf("QueryFloat64 mismatch for %x", math.Float64bits(v))
			}
			if ref.QueryAndUpdateSlice(buf[:]) != got.QueryAndUpdateFloat64(v) {
				t.Fatalf("QueryAndUpdateFloat64 mismatch for %x", math.Float64bits(v))
			}
			if ref.BitsUsed() != got.BitsUsed() {
				t.Fatalf("BitsUsed mismatch after %d cases", cases)
			}
			cases++
		}
		refBytes, err := ref.ToCompactSlice()
		if err != nil {
			t.Fatal(err)
		}
		gotBytes, err := got.ToCompactSlice()
		if err != nil {
			t.Fatal(err)
		}
		if string(refBytes) != string(gotBytes) {
			t.Fatalf("serialized float filter mismatch in group %d", group)
		}
	}
	if cases != 10000 {
		t.Fatalf("ran %d differential float cases, want 10000", cases)
	}
}

func TestStringHashPathEquivalence(t *testing.T) {
	rng := &traceRNG{state: 0xFEDCBA987654321}
	alphabet := []byte("0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ-_/.:=;,!@#$%^&*()[]{}<>?~`")
	cases := 0
	for group := 0; group < 100; group++ {
		seed := rng.next()
		numHashes := uint16(1 + rng.next()%8)
		numBits := uint64(512 + rng.next()%4096)
		ref, err := NewBloomFilterBySize(numBits, numHashes, WithSeed(seed))
		if err != nil {
			t.Fatal(err)
		}
		got, err := NewBloomFilterBySize(numBits, numHashes, WithSeed(seed))
		if err != nil {
			t.Fatal(err)
		}
		for j := 0; j < 100; j++ {
			// Cover lengths 1..160, including XXH64 block boundaries.
			length := 1 + (cases % 160)
			b := make([]byte, length)
			for k := range b {
				if (cases+k)%5 == 0 {
					b[k] = byte(rng.next())
				} else {
					b[k] = alphabet[rng.next()%uint64(len(alphabet))]
				}
			}
			s := string(b)
			_ = ref.UpdateSlice(b)
			_ = got.UpdateString(s)
			if ref.QuerySlice(b) != got.QueryString(s) {
				t.Fatalf("QueryString mismatch for case %d len %d", cases, length)
			}
			if ref.QueryAndUpdateSlice(b) != got.QueryAndUpdateString(s) {
				t.Fatalf("QueryAndUpdateString mismatch for case %d len %d", cases, length)
			}
			if ref.BitsUsed() != got.BitsUsed() {
				t.Fatalf("BitsUsed mismatch after %d string cases", cases)
			}
			cases++
		}
		refBytes, err := ref.ToCompactSlice()
		if err != nil {
			t.Fatal(err)
		}
		gotBytes, err := got.ToCompactSlice()
		if err != nil {
			t.Fatal(err)
		}
		if string(refBytes) != string(gotBytes) {
			t.Fatalf("serialized string filter mismatch in group %d", group)
		}
	}
	if cases != 10000 {
		t.Fatalf("ran %d differential string cases, want 10000", cases)
	}
	// Empty strings remain no-ops and return false.
	bf, _ := NewBloomFilterBySize(256, 3, WithSeed(5))
	_ = bf.UpdateString("")
	if !bf.IsEmpty() || bf.QueryString("") || bf.QueryAndUpdateString("") {
		t.Fatal("empty string behavior changed")
	}
}

func TestPublicBehaviorTrace(t *testing.T) {
	rng := &traceRNG{state: 0x0BADF00DDEADBEEF}
	h := sha256.New()
	const (
		numBits   = 8192
		numHashes = 5
		seed      = 424242
	)
	mk := func() BloomFilter {
		bf, err := NewBloomFilterBySize(numBits, numHashes, WithSeed(seed))
		if err != nil {
			t.Fatal(err)
		}
		return bf
	}
	a, b := mk(), mk()
	newBytes := func() []byte {
		n := 4 + rng.next()%24
		out := make([]byte, n)
		for i := range out {
			out[i] = byte(rng.next())
		}
		return out
	}
	newFloat := func(i int) float64 {
		switch i % 11 {
		case 0:
			return 0.0
		case 1:
			return math.Copysign(0, -1)
		case 2:
			return math.NaN()
		case 3:
			return math.Inf(1)
		case 4:
			return math.Inf(-1)
		default:
			return math.Float64frombits(rng.next())
		}
	}
	for i := 0; i < 10000; i++ {
		key := rng.next()
		key2 := rng.next()
		switch i % 16 {
		case 0:
			hashUint64(h, 0)
			_ = a.UpdateUInt64(key)
			_ = b.UpdateInt64(int64(key2))
		case 1:
			hashUint64(h, 1)
			_ = a.UpdateInt64(int64(key))
			hashBool(h, b.QueryInt64(int64(key)))
			hashBool(h, b.QueryAndUpdateInt64(int64(key)))
		case 2:
			hashUint64(h, 2)
			s := strconv.FormatUint(key%1_000_000_000, 10)
			_ = a.UpdateString(s)
			hashBool(h, b.QueryString(s))
			hashBool(h, b.QueryAndUpdateString(s))
		case 3:
			hashUint64(h, 3)
			data := newBytes()
			_ = a.UpdateSlice(data)
			hashBool(h, b.QuerySlice(data))
			hashBool(h, b.QueryAndUpdateSlice(data))
		case 4:
			hashUint64(h, 4)
			v := newFloat(i)
			_ = a.UpdateFloat64(v)
			hashBool(h, b.QueryFloat64(v))
			hashBool(h, b.QueryAndUpdateFloat64(v))
		case 5:
			hashUint64(h, 5)
			arr := []int64{int64(key), int64(key2)}
			_ = a.UpdateInt64Array(arr)
			hashBool(h, b.QueryInt64Array(arr))
			hashBool(h, b.QueryAndUpdateInt64Array(arr))
		case 6:
			hashUint64(h, 6)
			arr := []float64{newFloat(i), newFloat(i + 1)}
			_ = a.UpdateFloat64Array(arr)
			hashBool(h, b.QueryFloat64Array(arr))
			hashBool(h, b.QueryAndUpdateFloat64Array(arr))
		case 7:
			hashUint64(h, 7)
			hashBool(h, a.QueryUInt64(key))
			hashBool(h, a.QueryAndUpdateUInt64(key))
		case 8:
			hashUint64(h, 8)
			hashBool(h, a.QueryInt64(int64(key)))
			hashBool(h, a.QueryAndUpdateInt64(int64(key)))
		case 9:
			hashUint64(h, 9)
			s := strconv.FormatUint(key%1_000_000_000, 10)
			hashBool(h, a.QueryString(s))
			hashBool(h, a.QueryAndUpdateString(s))
		case 10:
			hashUint64(h, 10)
			data := newBytes()
			hashBool(h, a.QuerySlice(data))
			hashBool(h, a.QueryAndUpdateSlice(data))
		case 11:
			hashUint64(h, 11)
			v := newFloat(i)
			hashBool(h, a.QueryFloat64(v))
			hashBool(h, a.QueryAndUpdateFloat64(v))
		case 12:
			hashUint64(h, 12)
			hashBool(h, a.IsEmpty())
			hashUint64(h, a.BitsUsed())
			hashBool(h, b.IsEmpty())
			hashUint64(h, b.BitsUsed())
		case 13:
			hashUint64(h, 13)
			data, err := a.ToCompactSlice()
			if err != nil {
				t.Fatal(err)
			}
			hashBytes(h, data)
			rt, err := NewBloomFilterFromSlice(data)
			if err != nil {
				t.Fatal(err)
			}
			hashBool(h, rt.IsEmpty())
			hashUint64(h, rt.BitsUsed())
			hashBool(h, rt.QueryUInt64(key))
		case 14:
			hashUint64(h, 14)
			c, d := mk(), mk()
			for k := uint64(0); k < 40; k++ {
				_ = c.UpdateUInt64(key + k)
			}
			for k := uint64(20); k < 60; k++ {
				_ = d.UpdateUInt64(key + k)
			}
			hashUint64(h, c.BitsUsed())
			if err := c.Union(d); err != nil {
				t.Fatal(err)
			}
			hashUint64(h, c.BitsUsed())
			hashBool(h, c.QueryUInt64(key+10))
			hashBool(h, c.QueryUInt64(key+50))
			if err := c.Intersect(d); err != nil {
				t.Fatal(err)
			}
			hashUint64(h, c.BitsUsed())
			if err := c.Invert(); err != nil {
				t.Fatal(err)
			}
			hashUint64(h, c.BitsUsed())
			hashBool(h, c.QueryUInt64(key+10))
			if err := c.Reset(); err != nil {
				t.Fatal(err)
			}
			hashUint64(h, c.BitsUsed())
			hashBool(h, c.IsEmpty())
		case 15:
			hashUint64(h, 15)
			other, _ := NewBloomFilterBySize(numBits, numHashes, WithSeed(seed+1))
			if err := a.Union(other); err != nil {
				hashString(h, err.Error())
			} else {
				hashString(h, "<nil>")
			}
			if err := a.Intersect(other); err != nil {
				hashString(h, err.Error())
			} else {
				hashString(h, "<nil>")
			}
			hashBool(h, a.IsCompatible(other))
			hashUint64(h, a.BitsUsed())
		}
	}
	data, err := a.ToCompactSlice()
	if err != nil {
		t.Fatal(err)
	}
	hashBytes(h, data)
	dataB, err := b.ToCompactSlice()
	if err != nil {
		t.Fatal(err)
	}
	hashBytes(h, dataB)
	digest := hex.EncodeToString(h.Sum(nil))
	const expected = "c6070af3ada4dd1239e7aa02acb2afb1c969c8d2f5c248f33c091f41cdc44501"
	if digest != expected {
		t.Fatalf("behavior trace digest=%s, want %s", digest, expected)
	}
}
