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
	"encoding/binary"
	"math"
	"runtime"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestInvalidConstructorArguments(t *testing.T) {
	// numBits = 0
	_, err := NewBloomFilterBySize(0, 3)
	assert.Error(t, err)

	// numHashes = 0
	_, err = NewBloomFilterBySize(64, 0)
	assert.Error(t, err)

	// numHashes does not fit in Java's signed 16-bit field
	_, err = NewBloomFilterBySize(64, math.MaxInt16+1)
	assert.ErrorContains(t, err, "numHashes must be at most 32767, got 32768")
	_, err = NewBloomFilterBySize(64, math.MaxUint16)
	assert.ErrorContains(t, err, "numHashes must be at most 32767, got 65535")

	// numBits too large (overflow)
	_, err = NewBloomFilterBySize(1<<60, 3)
	assert.Error(t, err)

	// numBits exceeds maxBits by 1
	_, err = NewBloomFilterBySize(maxBits+1, 3)
	assert.ErrorContains(t, err, "numBits exceeds maximum allowed size")

	// Invalid FPP
	_, err = NewBloomFilterByAccuracy(1000, 0.0)
	assert.Error(t, err)

	_, err = NewBloomFilterByAccuracy(1000, 1.0)
	assert.Error(t, err)

	// Zero max items
	_, err = NewBloomFilterByAccuracy(0, 0.01)
	assert.Error(t, err)
}

func TestStandardConstructors(t *testing.T) {
	numItems := uint64(5000)
	targetFpp := 0.01

	// Create by accuracy
	bf1, err := NewBloomFilterByAccuracy(numItems, targetFpp)
	assert.NoError(t, err)
	assert.NotNil(t, bf1)

	// Verify capacity is rounded to multiple of 64
	capacity1 := bf1.Capacity()
	assert.Equal(t, uint64(0), capacity1%64)

	// Create by size with same parameters
	numBits := SuggestNumFilterBits(numItems, targetFpp)
	numHashes := SuggestNumHashesFromSize(numItems, numBits)
	bf2, err := NewBloomFilterBySize(numBits, numHashes)
	assert.NoError(t, err)

	// Both should have same capacity and hash count
	assert.Equal(t, bf1.Capacity(), bf2.Capacity())
	assert.Equal(t, bf1.NumHashes(), bf2.NumHashes())

	// Both should be empty
	assert.True(t, bf1.IsEmpty())
	assert.True(t, bf2.IsEmpty())
	assert.Equal(t, uint64(0), bf1.BitsUsed())
	assert.Equal(t, uint64(0), bf2.BitsUsed())
}

func TestBasicOperations(t *testing.T) {
	numItems := uint64(5000)
	targetFpp := 0.01
	seed := uint64(12345)

	bf, err := NewBloomFilterByAccuracy(numItems, targetFpp, WithSeed(seed))
	assert.NoError(t, err)
	assert.Equal(t, seed, bf.Seed())

	// Initially empty
	assert.True(t, bf.IsEmpty())

	// Insert items
	for i := uint64(0); i < numItems; i++ {
		err = bf.UpdateUInt64(i)
		assert.NoError(t, err)
	}

	// No longer empty
	assert.False(t, bf.IsEmpty())

	// Check bits used is reasonable (should be around 50% for optimal parameters)
	bitsUsed := bf.BitsUsed()
	capacity := bf.Capacity()
	utilizationPercent := float64(bitsUsed) * 100.0 / float64(capacity)
	assert.Greater(t, utilizationPercent, 30.0)
	assert.Less(t, utilizationPercent, 70.0)

	// All inserted items should be found
	for i := uint64(0); i < numItems; i++ {
		assert.True(t, bf.QueryUInt64(i), "Item %d should be found", i)
	}

	// Count false positives on non-inserted items
	falsePositives := 0
	testSize := 10000
	for i := numItems; i < numItems+uint64(testSize); i++ {
		if bf.QueryUInt64(i) {
			falsePositives++
		}
	}

	// False positive rate should be within reasonable bounds of target
	actualFpp := float64(falsePositives) / float64(testSize)
	// Allow up to 3x the target FPP (probabilistic structure)
	assert.Less(t, actualFpp, targetFpp*3.0, "Actual FPP: %.4f, Target: %.4f", actualFpp, targetFpp)

	// Test Reset
	err = bf.Reset()
	assert.NoError(t, err)
	assert.True(t, bf.IsEmpty())
	assert.Equal(t, uint64(0), bf.BitsUsed())
}

func TestIncompatibleSetOperations(t *testing.T) {
	bf1, _ := NewBloomFilterBySize(256, 5, WithSeed(42))

	// Different num_bits
	bf2, _ := NewBloomFilterBySize(512, 5, WithSeed(42))
	assert.False(t, bf1.IsCompatible(bf2))
	assert.Error(t, bf1.Union(bf2))
	assert.Error(t, bf1.Intersect(bf2))
	assert.ErrorContains(t, bf1.Difference(bf2), "cannot difference incompatible bloom filters")

	// Different num_hashes
	bf3, _ := NewBloomFilterBySize(256, 7, WithSeed(42))
	assert.False(t, bf1.IsCompatible(bf3))
	assert.Error(t, bf1.Union(bf3))

	// Different seed
	bf4, _ := NewBloomFilterBySize(256, 5, WithSeed(99))
	assert.False(t, bf1.IsCompatible(bf4))
	assert.Error(t, bf1.Intersect(bf4))

	// Nil filter
	assert.False(t, bf1.IsCompatible(nil))
	assert.ErrorContains(t, bf1.Union(nil), "cannot union incompatible bloom filters")
	assert.ErrorContains(t, bf1.Intersect(nil), "cannot intersect incompatible bloom filters")
	assert.ErrorContains(t, bf1.Difference(nil), "cannot difference incompatible bloom filters")
}

func TestBasicUnion(t *testing.T) {
	n := uint64(1000)
	bf1, _ := NewBloomFilterBySize(12288, 4, WithSeed(123))
	bf2, _ := NewBloomFilterBySize(12288, 4, WithSeed(123))

	// bf1: items 0 to n-1
	for i := uint64(0); i < n; i++ {
		err := bf1.UpdateUInt64(i)
		assert.NoError(t, err)
	}

	// bf2: items n/2 to 3n/2-1 (overlap in middle)
	for i := n / 2; i < 3*n/2; i++ {
		err := bf2.UpdateUInt64(i)
		assert.NoError(t, err)
	}

	// Union bf2 into bf1
	err := bf1.Union(bf2)
	assert.NoError(t, err)

	// All items from 0 to 3n/2-1 should be present
	for i := uint64(0); i < 3*n/2; i++ {
		assert.True(t, bf1.QueryUInt64(i), "Item %d should be in union", i)
	}

	// Count false positives on items beyond range
	falsePositives := 0
	testRange := 1000
	for i := 3 * n / 2; i < 3*n/2+uint64(testRange); i++ {
		if bf1.QueryUInt64(i) {
			falsePositives++
		}
	}

	fppRate := float64(falsePositives) / float64(testRange)
	assert.Less(t, fppRate, 0.20) // Should be reasonable
}

func TestBasicIntersection(t *testing.T) {
	n := uint64(1000)
	bf1, _ := NewBloomFilterBySize(12288, 4, WithSeed(456))
	bf2, _ := NewBloomFilterBySize(12288, 4, WithSeed(456))

	// bf1: items 0 to n-1
	for i := uint64(0); i < n; i++ {
		err := bf1.UpdateUInt64(i)
		assert.NoError(t, err)
	}

	// bf2: items n/2 to 3n/2-1
	for i := n / 2; i < 3*n/2; i++ {
		err := bf2.UpdateUInt64(i)
		assert.NoError(t, err)
	}

	// Intersect
	err := bf1.Intersect(bf2)
	assert.NoError(t, err)

	// Items in overlap (n/2 to n-1) should be present
	for i := n / 2; i < n; i++ {
		assert.True(t, bf1.QueryUInt64(i), "Item %d should be in intersection", i)
	}

	// Items outside overlap should mostly not be present
	presentOutside := 0
	for i := uint64(0); i < n/2; i++ {
		if bf1.QueryUInt64(i) {
			presentOutside++
		}
	}
	// Allow some false positives
	assert.Less(t, presentOutside, int(n/10))
}

func TestBasicDifference(t *testing.T) {
	const n = 1024
	bf1, err := NewBloomFilterBySize(8192, 5)
	assert.NoError(t, err)
	bf2, err := NewBloomFilterBySize(8192, 5)
	assert.NoError(t, err)

	// bf1 has [0, n) and bf2 has [n/2, 3n/2)
	for i := int64(0); i < n; i++ {
		assert.NoError(t, bf1.UpdateInt64(i))
		assert.NoError(t, bf2.UpdateInt64(n/2+i))
	}
	bitsBefore := bf1.BitsUsed()
	otherBefore, err := bf2.ToCompactSlice()
	assert.NoError(t, err)

	assert.NoError(t, bf1.Difference(bf2))
	assert.Less(t, bf1.BitsUsed(), bitsBefore)

	// Everything added to bf2 is gone, without exception.
	for i := int64(n / 2); i < 3*n/2; i++ {
		assert.False(t, bf1.QueryInt64(i), "item %d should be removed", i)
	}

	// Items only in bf1 are kept with probability (1-f)^k.
	expected := n / 2 * math.Pow(1-float64(bf2.BitsUsed())/float64(bf2.Capacity()), float64(bf2.NumHashes()))
	kept := 0
	for i := int64(0); i < n/2; i++ {
		if bf1.QueryInt64(i) {
			kept++
		}
	}
	assert.InDelta(t, expected, kept, expected/2)

	// The other filter is unchanged, and the cached bit count is exact.
	otherAfter, err := bf2.ToCompactSlice()
	assert.NoError(t, err)
	assert.Equal(t, otherBefore, otherAfter)
	image, err := bf1.ToCompactSlice()
	assert.NoError(t, err)
	_, err = NewBloomFilterFromSlice(image)
	assert.NoError(t, err)
}

func TestDifferenceWithSelf(t *testing.T) {
	bf, err := NewBloomFilterBySize(4096, 4)
	assert.NoError(t, err)
	for i := int64(0); i < 200; i++ {
		assert.NoError(t, bf.UpdateInt64(i))
	}

	assert.NoError(t, bf.Difference(bf))
	assert.True(t, bf.IsEmpty())
	assert.False(t, bf.QueryInt64(0))

	// The filter can be used again.
	assert.NoError(t, bf.UpdateInt64(1))
	assert.True(t, bf.QueryInt64(1))
	assert.False(t, bf.QueryInt64(0))
}

func TestQueryAndUpdate(t *testing.T) {
	bf, _ := NewBloomFilterBySize(256, 5, WithSeed(789))

	// First call should return false (not present)
	wasPresent := bf.QueryAndUpdateUInt64(42)
	assert.False(t, wasPresent)

	// Second call should return true (now present)
	wasPresent = bf.QueryAndUpdateUInt64(42)
	assert.True(t, wasPresent)

	// Regular query should also return true
	assert.True(t, bf.QueryUInt64(42))
}

func TestMultipleDataTypes(t *testing.T) {
	bf, _ := NewBloomFilterBySize(512, 7)

	// Test int64
	err := bf.UpdateInt64(-123)
	assert.NoError(t, err)
	assert.True(t, bf.QueryInt64(-123))
	assert.False(t, bf.QueryInt64(-124))

	// Test string
	err = bf.UpdateString("hello world")
	assert.NoError(t, err)
	assert.True(t, bf.QueryString("hello world"))
	assert.False(t, bf.QueryString("hello"))

	// Test byte slice
	data := []byte{1, 2, 3, 4, 5}
	err = bf.UpdateSlice(data)
	assert.NoError(t, err)
	assert.True(t, bf.QuerySlice(data))
	assert.False(t, bf.QuerySlice([]byte{1, 2, 3}))

	// Test float64
	err = bf.UpdateFloat64(3.14159)
	assert.NoError(t, err)
	assert.True(t, bf.QueryFloat64(3.14159))
	assert.False(t, bf.QueryFloat64(2.71828))

	// Test NaN handling (NaN should be canonicalized)
	err = bf.UpdateFloat64(math.NaN())
	assert.NoError(t, err)
	assert.True(t, bf.QueryFloat64(math.NaN()))

	// Test -0.0 and 0.0 are treated the same
	err = bf.UpdateFloat64(0.0)
	assert.NoError(t, err)
	assert.True(t, bf.QueryFloat64(math.Copysign(0, -1)))
	assert.True(t, bf.QueryFloat64(0.0))
}

func TestSerializationRoundtrip(t *testing.T) {
	bf, _ := NewBloomFilterBySize(256, 5, WithSeed(999))

	// Insert some items
	for i := uint64(0); i < 50; i++ {
		err := bf.UpdateUInt64(i)
		assert.NoError(t, err)
	}

	// Serialize
	bytes, err := bf.ToCompactSlice()
	assert.NoError(t, err)
	assert.NotNil(t, bytes)

	// Verify we can deserialize and properties match
	bf2, err := NewBloomFilterFromSlice(bytes)
	assert.NoError(t, err)
	assert.Equal(t, bf.Seed(), bf2.Seed())
	assert.Equal(t, bf.NumHashes(), bf2.NumHashes())
	assert.Equal(t, bf.Capacity(), bf2.Capacity())
	assert.Equal(t, bf.BitsUsed(), bf2.BitsUsed())
}

func TestEmptySerializationFormat(t *testing.T) {
	bf, _ := NewBloomFilterBySize(256, 5, WithSeed(111))

	// Serialize empty filter
	bytes, err := bf.ToCompactSlice()
	assert.NoError(t, err)

	// Empty filter should have shorter serialization (24 bytes)
	assert.Equal(t, 24, len(bytes))

	// Should be able to deserialize
	bf2, err := NewBloomFilterFromSlice(bytes)
	assert.NoError(t, err)
	assert.True(t, bf2.IsEmpty())
	assert.Equal(t, bf.Seed(), bf2.Seed())
	assert.Equal(t, bf.NumHashes(), bf2.NumHashes())
}

func TestSuggestFunctions(t *testing.T) {
	// Test SuggestNumFilterBits
	bits := SuggestNumFilterBits(10000, 0.01)
	assert.Greater(t, bits, uint64(0))

	// For 10000 items at 1% FPP, should be around 95850 bits
	assert.InDelta(t, 95850, bits, 1000)

	// Test SuggestNumHashes
	hashes := SuggestNumHashes(0.01)
	assert.Greater(t, hashes, uint16(0))
	// For 1% FPP, should be around 7 hashes
	assert.InDelta(t, 7, hashes, 1)

	// Test SuggestNumHashesFromSize
	hashes2 := SuggestNumHashesFromSize(10000, bits)
	assert.Greater(t, hashes2, uint16(0))
	// Should also be around 7
	assert.InDelta(t, 7, hashes2, 1)
}

func TestLoadFactor(t *testing.T) {
	bf, err := NewBloomFilterBySize(64, 5)
	assert.NoError(t, err)
	assert.Equal(t, 0.0, bf.LoadFactor())

	assert.NoError(t, bf.UpdateInt64(1))
	assert.Equal(t, float64(bf.BitsUsed())/64, bf.LoadFactor())

	for i := int64(0); i < 1000; i++ {
		assert.NoError(t, bf.UpdateInt64(i))
	}
	assert.Equal(t, 1.0, bf.LoadFactor())

	assert.NoError(t, bf.Reset())
	assert.Equal(t, 0.0, bf.LoadFactor())
}

func TestSerializedSizeBytes(t *testing.T) {
	assertSize := func(t *testing.T, expected int, bf BloomFilter) {
		t.Helper()
		assert.Equal(t, expected, bf.SerializedSizeBytes())
		image, err := bf.ToCompactSlice()
		assert.NoError(t, err)
		assert.Len(t, image, expected)
	}

	bf, err := NewBloomFilterBySize(1000, 5) // rounded up to 1024 bits
	assert.NoError(t, err)
	assertSize(t, 24, bf)

	assert.NoError(t, bf.UpdateInt64(1))
	assertSize(t, 32+1024/8, bf)

	// Size depends on whether the filter is empty, not on whether it has a bit array.
	assert.NoError(t, bf.Reset())
	assertSize(t, 24, bf)
}

func TestCapacityRounding(t *testing.T) {
	// Test that capacity is always rounded to multiple of 64
	testCases := []struct {
		input    uint64
		expected uint64
	}{
		{1, 64},
		{63, 64},
		{64, 64},
		{65, 128},
		{127, 128},
		{128, 128},
		{129, 192},
		{1000, 1024},
	}

	for _, tc := range testCases {
		result := roundCapacity(tc.input)
		assert.Equal(t, tc.expected, result, "roundCapacity(%d) should be %d", tc.input, tc.expected)
		assert.Equal(t, uint64(0), result%64, "Result should be multiple of 64")
	}
}

func TestDeserializationRoundtrip(t *testing.T) {
	// Create and populate a filter
	bf1, err := NewBloomFilterBySize(512, 7, WithSeed(12345))
	assert.NoError(t, err)

	for i := uint64(0); i < 100; i++ {
		err = bf1.UpdateUInt64(i)
		assert.NoError(t, err)
	}

	// Serialize
	bytes, err := bf1.ToCompactSlice()
	assert.NoError(t, err)

	// Deserialize
	bf2, err := NewBloomFilterFromSlice(bytes)
	assert.NoError(t, err)

	// Verify properties match
	assert.Equal(t, bf1.Seed(), bf2.Seed())
	assert.Equal(t, bf1.NumHashes(), bf2.NumHashes())
	assert.Equal(t, bf1.Capacity(), bf2.Capacity())
	assert.Equal(t, bf1.BitsUsed(), bf2.BitsUsed())
	assert.Equal(t, bf1.IsEmpty(), bf2.IsEmpty())

	// Verify all inserted items are found
	for i := uint64(0); i < 100; i++ {
		assert.True(t, bf2.QueryUInt64(i), "Item %d should be found after deserialization", i)
	}

	// Verify queries match
	for i := uint64(100); i < 200; i++ {
		assert.Equal(t, bf1.QueryUInt64(i), bf2.QueryUInt64(i), "Query results should match for item %d", i)
	}
}

func TestDeserializeEmptyFilter(t *testing.T) {
	// Create empty filter
	bf1, err := NewBloomFilterBySize(256, 5, WithSeed(999))
	assert.NoError(t, err)

	// Serialize
	bytes, err := bf1.ToCompactSlice()
	assert.NoError(t, err)
	assert.Equal(t, 24, len(bytes)) // Empty filter is 24 bytes

	// Deserialize
	bf2, err := NewBloomFilterFromSlice(bytes)
	assert.NoError(t, err)

	// Verify properties
	assert.True(t, bf2.IsEmpty())
	assert.Equal(t, uint64(0), bf2.BitsUsed())
	assert.Equal(t, bf1.Seed(), bf2.Seed())
	assert.Equal(t, bf1.NumHashes(), bf2.NumHashes())
	assert.Equal(t, bf1.Capacity(), bf2.Capacity())
}

func TestDeserializeInvalidData(t *testing.T) {
	// Too small
	_, err := NewBloomFilterFromSlice([]byte{1, 2, 3})
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "insufficient data")

	// Wrong serialization version
	bytes := make([]byte, 24)
	insertPreambleLongs(bytes, preambleLongsEmpty)
	insertSerVer(bytes)
	bytes[serVerOffset] = 99 // Invalid version
	insertFamilyID(bytes)
	insertFlags(bytes, setEmptyFlag(0))
	_, err = NewBloomFilterFromSlice(bytes)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "unsupported serialization version")

	// Wrong family ID
	bytes = make([]byte, 24)
	insertPreambleLongs(bytes, preambleLongsEmpty)
	insertSerVer(bytes)
	bytes[familyIDOffset] = 99 // Invalid family
	insertFlags(bytes, setEmptyFlag(0))
	_, err = NewBloomFilterFromSlice(bytes)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "invalid family ID")

	// Zero numHashes
	bytes = make([]byte, 24)
	insertPreambleLongs(bytes, preambleLongsEmpty)
	insertSerVer(bytes)
	insertFamilyID(bytes)
	insertFlags(bytes, setEmptyFlag(0))
	insertNumHashes(bytes, 0)
	_, err = NewBloomFilterFromSlice(bytes)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "numHashes must be positive")
}

func allocatedBytes(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

func newTestImage(size int, empty bool, numHashes uint16, bitArrayLength uint32) []byte {
	image := make([]byte, size)
	insertPreambleLongs(image, preambleLongsStandard)
	if empty {
		insertPreambleLongs(image, preambleLongsEmpty)
		insertFlags(image, setEmptyFlag(0))
	}
	insertSerVer(image)
	insertFamilyID(image)
	insertNumHashes(image, numHashes)
	insertSeed(image, DefaultSeed)
	insertBitArrayLength(image, bitArrayLength)
	return image
}

func TestDeserializeRejectsCorruptImages(t *testing.T) {
	maxLongs := uint32(maxBits / 64)

	testCases := []struct {
		name  string
		image []byte
		err   string
	}{
		{"empty, zero length", newTestImage(24, true, 5, 0), "bit array length must be positive"},
		{"non-empty, zero length", newTestImage(32, false, 5, 0), "bit array length must be positive"},
		{"empty, above maximum size", newTestImage(24, true, 5, maxLongs+1), "exceeds the maximum"},
		{"empty, largest length", newTestImage(24, true, 5, math.MaxUint32), "exceeds the maximum"},
		{"non-empty, length without data", newTestImage(32, false, 5, 1<<24), "non-empty filter size mismatch: got 32 bytes, expected 134217760"},
		{"non-empty, largest length", newTestImage(32, false, 5, math.MaxUint32), "non-empty filter size mismatch: got 32 bytes, expected 34359738392"},
		{"non-empty, header only", newTestImage(24, false, 5, 1), "non-empty filter size mismatch: got 24 bytes, expected 40"},
		{"non-empty, truncated", newTestImage(39, false, 5, 1), "non-empty filter size mismatch: got 39 bytes, expected 40"},
		{"non-empty, trailing byte", newTestImage(41, false, 5, 1), "non-empty filter size mismatch: got 41 bytes, expected 40"},
		{"empty, trailing data", newTestImage(32, true, 5, 1<<24), "empty filter size mismatch: got 32 bytes, expected 24"},
		{"empty, numHashes 32768", newTestImage(24, true, 32768, 1), "numHashes must be at most 32767, got 32768"},
		{"empty, numHashes 65535", newTestImage(24, true, 65535, 1), "numHashes must be at most 32767, got 65535"},
		{"non-empty, numHashes 32768", newTestImage(40, false, 32768, 1), "numHashes must be at most 32767, got 32768"},
		{"non-empty, numHashes 65535", newTestImage(40, false, 65535, 1), "numHashes must be at most 32767, got 65535"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var bf BloomFilter
			var err error
			allocated := allocatedBytes(func() {
				bf, err = NewBloomFilterFromSlice(tc.image)
			})
			assert.ErrorContains(t, err, tc.err)
			assert.Nil(t, bf)
			assert.Less(t, allocated, uint64(1<<20))
		})
	}
}

func TestMaxNumHashes(t *testing.T) {
	bf, err := NewBloomFilterBySize(1<<20, math.MaxInt16)
	assert.NoError(t, err)
	assert.NoError(t, bf.UpdateInt64(1))
	assert.True(t, bf.QueryInt64(1))

	image, err := bf.ToCompactSlice()
	assert.NoError(t, err)
	decoded, err := NewBloomFilterFromSlice(image)
	assert.NoError(t, err)
	assert.Equal(t, uint16(math.MaxInt16), decoded.NumHashes())
	assert.True(t, decoded.QueryInt64(1))
}

func TestDeserializeJavaMemorySegmentEmptyImage(t *testing.T) {
	standard := newTestImage(24, true, 5, 4)
	segment := newTestImage(24, true, 5, 4)
	insertPreambleLongs(segment, preambleLongsStandard)

	bf, err := NewBloomFilterFromSlice(segment)
	assert.NoError(t, err)
	assert.True(t, bf.IsEmpty())
	assert.Equal(t, uint64(256), bf.Capacity())
	assert.Equal(t, uint16(5), bf.NumHashes())
	assert.Equal(t, DefaultSeed, bf.Seed())

	image, err := bf.ToCompactSlice()
	assert.NoError(t, err)
	assert.Equal(t, standard, image)

	assert.NoError(t, bf.UpdateInt64(1))
	assert.True(t, bf.QueryInt64(1))

	insertPreambleLongs(segment, 5)
	_, err = NewBloomFilterFromSlice(segment)
	assert.ErrorContains(t, err, "invalid preamble longs: 5 (expected 3 for empty=true)")

	nonEmpty := newTestImage(40, false, 5, 1)
	insertPreambleLongs(nonEmpty, preambleLongsEmpty)
	_, err = NewBloomFilterFromSlice(nonEmpty)
	assert.ErrorContains(t, err, "invalid preamble longs: 3 (expected 4 for empty=false)")
}

func TestEmptyFilterDoesNotAllocateBitArray(t *testing.T) {
	const numBits = 1 << 30 // 128 MiB once allocated

	allocated := allocatedBytes(func() {
		bf, err := NewBloomFilterBySize(numBits, 5)
		assert.NoError(t, err)
		image, err := bf.ToCompactSlice()
		assert.NoError(t, err)
		assert.Len(t, image, preambleEmptyBytes)

		decoded, err := NewBloomFilterFromSlice(image)
		assert.NoError(t, err)
		assert.Equal(t, uint64(numBits), decoded.Capacity())
		assert.True(t, decoded.IsEmpty())
		assert.False(t, decoded.QueryInt64(1))

		assert.NoError(t, bf.Union(decoded))
		assert.NoError(t, bf.Intersect(decoded))
		assert.NoError(t, bf.Difference(decoded))
		assert.NoError(t, bf.Reset())
		assert.True(t, bf.IsEmpty())
	})
	assert.Less(t, allocated, uint64(1<<20))
}

func TestOperationsOnUnallocatedFilter(t *testing.T) {
	newEmpty := func(t *testing.T) BloomFilter {
		t.Helper()
		bf, err := NewBloomFilterBySize(1024, 5)
		assert.NoError(t, err)
		return bf
	}
	newWithItem := func(t *testing.T) BloomFilter {
		t.Helper()
		bf := newEmpty(t)
		assert.NoError(t, bf.UpdateInt64(1))
		return bf
	}

	t.Run("query and update", func(t *testing.T) {
		bf := newEmpty(t)
		assert.False(t, bf.QueryAndUpdateInt64(1))
		assert.True(t, bf.QueryAndUpdateInt64(1))
		assert.Equal(t, newWithItem(t).BitsUsed(), bf.BitsUsed())
	})

	t.Run("union with non-empty", func(t *testing.T) {
		bf, other := newEmpty(t), newWithItem(t)
		assert.NoError(t, bf.Union(other))
		assert.True(t, bf.QueryInt64(1))
		assert.Equal(t, other.BitsUsed(), bf.BitsUsed())

		// The two filters do not share a bit array.
		assert.NoError(t, bf.UpdateInt64(2))
		assert.False(t, other.QueryInt64(2))
	})

	t.Run("non-empty union with empty", func(t *testing.T) {
		bf := newWithItem(t)
		bitsUsed := bf.BitsUsed()
		assert.NoError(t, bf.Union(newEmpty(t)))
		assert.True(t, bf.QueryInt64(1))
		assert.Equal(t, bitsUsed, bf.BitsUsed())
	})

	t.Run("intersect with non-empty", func(t *testing.T) {
		bf := newEmpty(t)
		assert.NoError(t, bf.Intersect(newWithItem(t)))
		assert.True(t, bf.IsEmpty())
		assert.False(t, bf.QueryInt64(1))
	})

	t.Run("non-empty intersect with empty", func(t *testing.T) {
		bf := newWithItem(t)
		assert.NoError(t, bf.Intersect(newEmpty(t)))
		assert.True(t, bf.IsEmpty())

		// The old bits must be gone, not just hidden behind a zero count.
		assert.NoError(t, bf.UpdateInt64(2))
		assert.False(t, bf.QueryInt64(1))
		assert.True(t, bf.QueryInt64(2))
	})

	t.Run("difference with non-empty", func(t *testing.T) {
		bf := newEmpty(t)
		assert.NoError(t, bf.Difference(newWithItem(t)))
		assert.True(t, bf.IsEmpty())
		assert.False(t, bf.QueryInt64(1))
	})

	t.Run("non-empty difference with empty", func(t *testing.T) {
		bf := newWithItem(t)
		before, err := bf.ToCompactSlice()
		assert.NoError(t, err)
		assert.NoError(t, bf.Difference(newEmpty(t)))
		after, err := bf.ToCompactSlice()
		assert.NoError(t, err)
		assert.Equal(t, before, after)
	})
}

func TestEmptyInput(t *testing.T) {
	bf, err := NewBloomFilterBySize(1024, 5)
	assert.NoError(t, err)

	// Empty strings, byte slices and int64 arrays are ignored.
	assert.NoError(t, bf.UpdateString(""))
	assert.NoError(t, bf.UpdateSlice(nil))
	assert.NoError(t, bf.UpdateSlice([]byte{}))
	assert.NoError(t, bf.UpdateInt64Array(nil))
	assert.NoError(t, bf.UpdateInt64Array([]int64{}))
	assert.False(t, bf.QueryAndUpdateString(""))
	assert.False(t, bf.QueryAndUpdateSlice(nil))
	assert.False(t, bf.QueryAndUpdateSlice([]byte{}))
	assert.False(t, bf.QueryAndUpdateInt64Array(nil))
	assert.True(t, bf.IsEmpty())

	// Queries return false even when every bit is set.
	full, err := NewBloomFilterBySize(64, 5)
	assert.NoError(t, err)
	for i := int64(0); i < 1000; i++ {
		assert.NoError(t, full.UpdateInt64(i))
	}
	assert.Equal(t, full.Capacity(), full.BitsUsed())
	assert.False(t, full.QueryString(""))
	assert.False(t, full.QuerySlice(nil))
	assert.False(t, full.QuerySlice([]byte{}))
	assert.False(t, full.QueryInt64Array(nil))
}

func TestDeserializeRejectsMismatchedNumBitsSet(t *testing.T) {
	bf, err := NewBloomFilterBySize(256, 5, WithSeed(777))
	assert.NoError(t, err)

	for i := uint64(0); i < 50; i++ {
		err = bf.UpdateUInt64(i)
		assert.NoError(t, err)
	}

	serialized, err := bf.ToCompactSlice()
	assert.NoError(t, err)
	actualNumBitsSet := bf.BitsUsed()
	assert.Greater(t, actualNumBitsSet, uint64(1))

	testCases := []struct {
		name             string
		cachedNumBitsSet uint64
	}{
		{name: "zero count", cachedNumBitsSet: 0},
		{name: "undercount", cachedNumBitsSet: actualNumBitsSet - 1},
		{name: "overcount", cachedNumBitsSet: actualNumBitsSet + 1},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			corrupt := append([]byte(nil), serialized...)
			insertNumBitsSet(corrupt, tc.cachedNumBitsSet)

			_, err := NewBloomFilterFromSlice(corrupt)
			assert.ErrorContains(t, err, "numBitsSet mismatch")
		})
	}
}

func TestDeserializeWithDirtyBits(t *testing.T) {
	// Create and populate a filter
	bf1, err := NewBloomFilterBySize(256, 5, WithSeed(777))
	assert.NoError(t, err)

	for i := uint64(0); i < 50; i++ {
		err := bf1.UpdateUInt64(i)
		assert.NoError(t, err)
	}

	// Serialize
	bytes, err := bf1.ToCompactSlice()
	assert.NoError(t, err)

	// Manually set numBitsSet to dirty value (0xFFFFFFFFFFFFFFFF)
	insertNumBitsSet(bytes, dirtyBitsValue)

	// Deserialize - should recount bits
	bf2, err := NewBloomFilterFromSlice(bytes)
	assert.NoError(t, err)

	// Should have correct bit count (recalculated)
	assert.Equal(t, bf1.BitsUsed(), bf2.BitsUsed())
	assert.Greater(t, bf2.BitsUsed(), uint64(0))
	for i := uint64(0); i < 50; i++ {
		assert.True(t, bf2.QueryUInt64(i), "Item %d should be found after dirty-count deserialization", i)
	}
}

func TestSerializeDeserializeConsistency(t *testing.T) {
	// Test multiple serialize-deserialize cycles
	bf, err := NewBloomFilterBySize(512, 7, WithSeed(42))
	assert.NoError(t, err)

	for i := uint64(0); i < 100; i++ {
		err := bf.UpdateUInt64(i)
		assert.NoError(t, err)
	}

	// First cycle
	bytes1, err := bf.ToCompactSlice()
	assert.NoError(t, err)

	bf2, err := NewBloomFilterFromSlice(bytes1)
	assert.NoError(t, err)

	// Second cycle
	bytes2, err := bf2.ToCompactSlice()
	assert.NoError(t, err)

	// Bytes should be identical
	assert.Equal(t, bytes1, bytes2)

	// Third cycle
	bf3, err := NewBloomFilterFromSlice(bytes2)
	assert.NoError(t, err)

	bytes3, err := bf3.ToCompactSlice()
	assert.NoError(t, err)

	// Still identical
	assert.Equal(t, bytes1, bytes3)
}

func TestHashFunctionConsistency(t *testing.T) {
	// Test that hash function produces consistent results
	seed := uint64(12345)
	bf, err := NewBloomFilterBySize(1024, 5, WithSeed(seed))
	assert.NoError(t, err)

	// Insert an item
	err = bf.UpdateInt64(42)
	assert.NoError(t, err)

	// Query it back immediately
	assert.True(t, bf.QueryInt64(42), "Item should be found immediately after insertion")

	// Serialize and deserialize
	bytes, err := bf.ToCompactSlice()
	assert.NoError(t, err)

	bf2, err := NewBloomFilterFromSlice(bytes)
	assert.NoError(t, err)

	// Still found after deserialization
	assert.True(t, bf2.QueryInt64(42), "Item should be found after deserialization")

	// Create a new filter with the same seed
	bf3, err := NewBloomFilterBySize(1024, 5, WithSeed(seed))
	assert.NoError(t, err)
	err = bf3.UpdateInt64(42)
	assert.NoError(t, err)

	// Should produce identical serialization
	bytes3, err := bf3.ToCompactSlice()
	assert.NoError(t, err)
	assert.Equal(t, bytes, bytes3, "Same seed and items should produce identical binary output")
}

func TestArrayMethods(t *testing.T) {
	seed := uint64(99999)

	// Test int64 arrays
	intArray := []int64{1, 2, 3, 4, 5}
	bf1, _ := NewBloomFilterBySize(512, 5, WithSeed(seed))

	// Update with array
	err := bf1.UpdateInt64Array(intArray)
	assert.NoError(t, err)
	assert.False(t, bf1.IsEmpty())

	// Query array should return true
	assert.True(t, bf1.QueryInt64Array(intArray), "Should find array after update")

	// QueryAndUpdate should return true (already present)
	wasPresent := bf1.QueryAndUpdateInt64Array(intArray)
	assert.True(t, wasPresent, "Array should be present")

	// Different array should not be found
	differentArray := []int64{10, 20, 30}
	assert.False(t, bf1.QueryInt64Array(differentArray), "Different array should not be found")

	// Test float64 arrays
	floatArray := []float64{1.1, 2.2, 3.3}
	bf2, _ := NewBloomFilterBySize(512, 5, WithSeed(seed))

	err = bf2.UpdateFloat64Array(floatArray)
	assert.NoError(t, err)

	assert.True(t, bf2.QueryFloat64Array(floatArray), "Should find float array after update")

	wasPresent = bf2.QueryAndUpdateFloat64Array(floatArray)
	assert.True(t, wasPresent)

	// Empty arrays should be no-op
	bf3, _ := NewBloomFilterBySize(512, 5, WithSeed(seed))
	err = bf3.UpdateInt64Array([]int64{})
	assert.NoError(t, err)
	assert.True(t, bf3.IsEmpty(), "Empty array update should not change filter")

	err = bf3.UpdateFloat64Array([]float64{})
	assert.NoError(t, err)
	assert.True(t, bf3.IsEmpty(), "Empty array update should not change filter")

	// Nil arrays should be no-op
	err = bf3.UpdateInt64Array(nil)
	assert.NoError(t, err)
	assert.True(t, bf3.IsEmpty(), "Nil array update should not change filter")
}

// TestBasicUpdateMethods replicates Java's testBasicUpdateMethods
func TestBasicUpdateMethods(t *testing.T) {
	numDistinct := uint64(100)
	fpp := 1e-6
	bf, err := NewBloomFilterByAccuracy(numDistinct, fpp)
	assert.NoError(t, err)

	// Empty string should do nothing (no update)
	err = bf.UpdateString("")
	assert.NoError(t, err)
	// Querying empty string should return false (not inserted)
	wasPresent := bf.QueryAndUpdateString("")
	assert.False(t, wasPresent)
	assert.Equal(t, uint64(0), bf.BitsUsed())

	// Update with non-empty string
	err = bf.UpdateString("abc")
	assert.NoError(t, err)

	// Query different string (should not be present)
	wasPresent = bf.QueryAndUpdateString("def")
	assert.False(t, wasPresent)

	// Update with int
	err = bf.UpdateInt64(932)
	assert.NoError(t, err)

	// Query different int (should not be present)
	wasPresent = bf.QueryAndUpdateInt64(543)
	assert.False(t, wasPresent)

	// Update with NaN
	err = bf.UpdateFloat64(math.NaN())
	assert.NoError(t, err)

	// Query positive infinity (should not be present)
	wasPresent = bf.QueryAndUpdateFloat64(math.Inf(1))
	assert.False(t, wasPresent)

	// Bits used should be reasonable (at most numHashes * 6 for 6 distinct updates)
	assert.LessOrEqual(t, bf.BitsUsed(), uint64(bf.NumHashes())*6)
	assert.False(t, bf.IsEmpty())
}

// TestArrayUpdateMethods replicates Java's testArrayUpdateMethods
func TestArrayUpdateMethods(t *testing.T) {
	// Test data: 3 doubles = 24 bytes
	rawData := []float64{1.414, 2.71, 3.1415926538}

	numDistinct := uint64(100)
	fpp := 1e-6

	// Test UpdateFloat64Array (matches Java's update(double[]))
	bfDoubles, err := NewBloomFilterByAccuracy(numDistinct, fpp)
	assert.NoError(t, err)

	err = bfDoubles.UpdateFloat64Array(rawData)
	assert.NoError(t, err)

	wasPresent := bfDoubles.QueryAndUpdateFloat64Array(rawData)
	assert.True(t, wasPresent, "Should find array after update")

	found := bfDoubles.QueryFloat64Array(rawData)
	assert.True(t, found, "Query should return true")

	numBitsSet := bfDoubles.BitsUsed()
	seed := bfDoubles.Seed()

	// Test with byte slice (matches Java's update(byte[]))
	bytes := make([]byte, len(rawData)*8)
	for i, val := range rawData {
		bits := math.Float64bits(val)
		binary.LittleEndian.PutUint64(bytes[i*8:], bits)
	}

	bfBytes, err := NewBloomFilterByAccuracy(numDistinct, fpp, WithSeed(seed))
	assert.NoError(t, err)

	err = bfBytes.UpdateSlice(bytes)
	assert.NoError(t, err)

	wasPresent = bfBytes.QueryAndUpdateSlice(bytes)
	assert.True(t, wasPresent)

	found = bfBytes.QuerySlice(bytes)
	assert.True(t, found)

	// Both should have same number of bits set (same data, same seed)
	assert.Equal(t, numBitsSet, bfBytes.BitsUsed())

	// Test with int64 array (matches Java's update(long[]))
	intData := []int64{12345, 67890, -11111}
	bfInts, err := NewBloomFilterByAccuracy(numDistinct, fpp, WithSeed(seed))
	assert.NoError(t, err)

	err = bfInts.UpdateInt64Array(intData)
	assert.NoError(t, err)

	wasPresent = bfInts.QueryAndUpdateInt64Array(intData)
	assert.True(t, wasPresent)

	found = bfInts.QueryInt64Array(intData)
	assert.True(t, found)

	// Intersect all filters (each with different data but same seed)
	bf := &bloomFilterImpl{
		seed:         seed,
		numHashes:    bfDoubles.NumHashes(),
		capacityBits: bfDoubles.Capacity(),
		numBitsSet:   0,
		bitArray:     make([]uint64, bfDoubles.Capacity()/64),
	}

	// Manually create a filter by intersecting
	err = bf.Union(bfDoubles)
	assert.NoError(t, err)
	err = bf.Intersect(bfBytes)
	assert.NoError(t, err)

	// After intersecting with itself (same data), should have same bit count
	assert.Equal(t, numBitsSet, bf.BitsUsed(),
		"Intersection of identical data should preserve bit count")
}

// TestNegativeQueries verifies that items NOT inserted are (usually) not found
func TestNegativeQueries(t *testing.T) {
	bf, err := NewBloomFilterBySize(1024, 5, WithSeed(42))
	assert.NoError(t, err)

	// Insert items 0-99
	for i := int64(0); i < 100; i++ {
		err = bf.UpdateInt64(i)
		assert.NoError(t, err)
	}

	// Test negative cases - items that were NOT inserted
	negativeItems := []int64{-1, -10, -100, 100, 101, 200, 1000, 10000}

	foundCount := 0
	for _, item := range negativeItems {
		if bf.QueryInt64(item) {
			foundCount++
		}
	}

	// Should not find ALL negative items (that would be a bug)
	assert.Less(t, foundCount, len(negativeItems),
		"Should not find all non-inserted items")

	// Specifically, -1 should almost certainly not be found
	// (allowing for small probability of false positive)
	found := bf.QueryInt64(-1)
	t.Logf("Item -1 found: %v (false positive)", found)
}

// The Float64Array methods must canonicalize each element the same way the
// scalar Float64 methods do: -0.0 and +0.0 are the same item, and all NaN
// forms are the same item. Otherwise an inserted array can query as absent.
func TestBloomFilterFloat64ArrayCanonicalization(t *testing.T) {
	negZero := math.Copysign(0, -1)
	nonCanonicalNaN := math.Float64frombits(0xfff8000000000001)

	bf, err := NewBloomFilterBySize(1024, 7)
	assert.NoError(t, err)
	assert.NoError(t, bf.UpdateFloat64Array([]float64{negZero, 1.5}))
	assert.True(t, bf.QueryFloat64Array([]float64{0, 1.5}),
		"array inserted with -0.0 should be found when querying +0.0")
	assert.True(t, bf.QueryAndUpdateFloat64Array([]float64{0, 1.5}))

	bf2, err := NewBloomFilterBySize(1024, 7)
	assert.NoError(t, err)
	assert.NoError(t, bf2.UpdateFloat64Array([]float64{0, 1.5}))
	assert.True(t, bf2.QueryFloat64Array([]float64{negZero, 1.5}),
		"array inserted with +0.0 should be found when querying -0.0")

	bf3, err := NewBloomFilterBySize(1024, 7)
	assert.NoError(t, err)
	assert.NoError(t, bf3.UpdateFloat64Array([]float64{nonCanonicalNaN}))
	assert.True(t, bf3.QueryFloat64Array([]float64{math.NaN()}),
		"array inserted with a non-canonical NaN should be found when querying NaN")
	assert.True(t, bf3.QueryAndUpdateFloat64Array([]float64{math.NaN()}))
}
