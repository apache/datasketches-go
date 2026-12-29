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

package count

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"math/rand"
	"runtime"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/apache/datasketches-go/internal"
)

func Test_CountMinSketch(t *testing.T) {
	seed := int64(1234567)
	t.Run("CM init - throws", func(t *testing.T) {
		cms, err := NewCountMinSketch(5, 1, seed)
		assert.Error(t, err)
		assert.ErrorContains(t, err, "using fewer than 3 buckets incurs relative error greater than 1.0")
		assert.Nil(t, cms)

		cms, err = NewCountMinSketch(4, 268435456, seed)
		assert.Error(t, err)
		assert.ErrorContains(t, err, "these parameters generate a sketch that exceeds 2^30 elements")
		assert.Nil(t, cms)

		cms, err = NewCountMinSketch(0, 64, seed)
		assert.ErrorContains(t, err, "number of hashes must be positive")
		assert.Nil(t, cms)

		// numBuckets * numHashes wraps to 0 in 32-bit arithmetic
		cms, err = NewCountMinSketch(8, 1<<29, seed)
		assert.ErrorContains(t, err, "these parameters generate a sketch that exceeds 2^30 elements")
		assert.Nil(t, cms)
	})

	t.Run("CM Init", func(t *testing.T) {
		numHashes := uint8(3)
		numBuckets := int32(5)
		cms, err := NewCountMinSketch(numHashes, numBuckets, seed)
		assert.NoError(t, err)

		assert.Equal(t, numHashes, cms.GetNumHashes())
		assert.Equal(t, numBuckets, cms.GetNumBuckets())
		assert.Equal(t, seed, cms.GetSeed())
		assert.True(t, cms.IsEmpty())
	})

	t.Run("CM default seed", func(t *testing.T) {
		cms, err := NewCountMinSketchWithDefaultSeed(uint8(3), int32(5))
		if !assert.NoError(t, err) {
			return
		}
		assert.Equal(t, int64(internal.DEFAULT_UPDATE_SEED), cms.GetSeed())

		err = cms.UpdateUint64(7, 1)
		if !assert.NoError(t, err) {
			return
		}

		var b bytes.Buffer
		err = cms.Serialize(&b)
		if !assert.NoError(t, err) {
			return
		}

		d, err := NewCountMinSketchFromSliceWithDefaultSeed(b.Bytes())
		if !assert.NoError(t, err) {
			return
		}
		assert.Equal(t, cms, d)
	})

	t.Run("CM parameter suggestion", func(t *testing.T) {
		var (
			numBuckets int32
			numHashes  uint8
			err        error
		)

		// Bucket suggestions
		numBuckets, err = SuggestNumBuckets(-1.0)
		assert.Error(t, err)
		assert.ErrorContains(t, err, "relative error must be greater than 0.0")
		assert.Equal(t, int32(0), numBuckets)

		numBuckets, err = SuggestNumBuckets(0.2)
		assert.NoError(t, err)
		assert.Equal(t, int32(14), numBuckets)

		numBuckets, err = SuggestNumBuckets(0.1)
		assert.NoError(t, err)
		assert.Equal(t, int32(28), numBuckets)

		numBuckets, err = SuggestNumBuckets(0.05)
		assert.NoError(t, err)
		assert.Equal(t, int32(55), numBuckets)

		numBuckets, err = SuggestNumBuckets(0.01)
		assert.NoError(t, err)
		assert.Equal(t, int32(272), numBuckets)

		// Check that the sketch get_epsilon acts inversely to suggest_num_buckets
		numHashes = uint8(3)
		cms, err := NewCountMinSketch(numHashes, int32(14), seed)
		assert.NoError(t, err)
		assert.Less(t, cms.GetRelativeError(), 0.2)

		cms, err = NewCountMinSketch(numHashes, int32(28), seed)
		assert.NoError(t, err)
		assert.Less(t, cms.GetRelativeError(), 0.1)

		cms, err = NewCountMinSketch(numHashes, int32(55), seed)
		assert.NoError(t, err)
		assert.Less(t, cms.GetRelativeError(), 0.05)

		cms, err = NewCountMinSketch(numHashes, int32(272), seed)
		assert.NoError(t, err)
		assert.Less(t, cms.GetRelativeError(), 0.01)

		// Hash suggestion
		numHashes, err = SuggestNumHashes(-1.0)
		assert.Error(t, err)
		assert.ErrorContains(t, err, "confidence must be between 0 and 1.0")
		assert.Equal(t, uint8(0), numHashes)

		numHashes, err = SuggestNumHashes(10.0)
		assert.Error(t, err)
		assert.ErrorContains(t, err, "confidence must be between 0 and 1.0")
		assert.Equal(t, uint8(0), numHashes)

		numHashes, err = SuggestNumHashes(0.682689492)
		assert.NoError(t, err)
		assert.Equal(t, uint8(2), numHashes)

		numHashes, err = SuggestNumHashes(0.954499736)
		assert.NoError(t, err)
		assert.Equal(t, uint8(4), numHashes)

		numHashes, err = SuggestNumHashes(0.997300204)
		assert.NoError(t, err)
		assert.Equal(t, uint8(6), numHashes)

		numHashes, err = SuggestNumHashes(1.0)
		assert.NoError(t, err)
		assert.Equal(t, uint8(127), numHashes)

		numHashes, err = SuggestNumHashes(0.0)
		assert.NoError(t, err)
		assert.Equal(t, uint8(1), numHashes)

		for _, confidence := range []float64{0, 1e-17, 1e-15, 0.5, 0.99, 1.0} {
			numHashes, err = SuggestNumHashes(confidence)
			assert.NoError(t, err)
			_, err = NewCountMinSketch(numHashes, 14, seed)
			assert.NoError(t, err, "confidence %v suggests %d hashes", confidence, numHashes)
		}
	})

	t.Run("CM bucket suggestion is accepted by the constructor", func(t *testing.T) {
		testCases := []struct {
			relativeError float64
			numBuckets    int32
		}{
			{math.Inf(1), 3},
			{math.MaxFloat64, 3},
			{2.0, 3},
			{math.E / 2, 3}, // needs exactly 2 buckets
			{1.0, 3},
			{0.9, 4},
			{0.01, 272},
			{1e-5, 271829},
		}
		for _, tc := range testCases {
			numBuckets, err := SuggestNumBuckets(tc.relativeError)
			assert.NoError(t, err, "relative error %v", tc.relativeError)
			assert.Equal(t, tc.numBuckets, numBuckets, "relative error %v", tc.relativeError)

			cms, err := NewCountMinSketch(1, numBuckets, seed)
			if assert.NoError(t, err, "relative error %v", tc.relativeError) {
				assert.LessOrEqual(t, cms.GetRelativeError(), tc.relativeError)
			}
		}

		// 2^30 - 1 is the most buckets the constructor accepts. That sketch takes 8 GiB, so it is not created here.
		numBuckets, err := SuggestNumBuckets(math.E / (1<<30 - 1.5))
		assert.NoError(t, err)
		assert.Equal(t, int32(1<<30-1), numBuckets)

		_, err = NewCountMinSketch(1, 1<<30, seed)
		assert.ErrorContains(t, err, "exceeds 2^30 elements")
		for _, relativeError := range []float64{math.E / (1 << 30), 1e-9, 1e-12, math.SmallestNonzeroFloat64} {
			numBuckets, err = SuggestNumBuckets(relativeError)
			assert.ErrorContains(t, err, "relative error is too small", "relative error %v", relativeError)
			assert.Equal(t, int32(0), numBuckets)
		}
	})

	t.Run("CM parameter suggestion rejects NaN", func(t *testing.T) {
		numBuckets, err := SuggestNumBuckets(math.NaN())
		assert.ErrorContains(t, err, "relative error must be greater than 0.0")
		assert.Equal(t, int32(0), numBuckets)

		numHashes, err := SuggestNumHashes(math.NaN())
		assert.ErrorContains(t, err, "confidence must be between 0 and 1.0")
		assert.Equal(t, uint8(0), numHashes)
	})

	t.Run("CM one update: uint64_t", func(t *testing.T) {
		numHashes := uint8(3)
		numBuckets := int32(5)
		insertedWeights := int64(0)
		cms, err := NewCountMinSketch(numHashes, numBuckets, seed)
		assert.NoError(t, err)
		x := "x"

		assert.True(t, cms.IsEmpty())
		estimate := cms.GetEstimateString(x)
		assert.Equal(t, int64(0), estimate) // no items in sketch so estimate should be zero

		err = cms.UpdateString(x, int64(1))
		assert.NoError(t, err)
		assert.False(t, cms.IsEmpty())
		insertedWeights += 1
		estimate = cms.GetEstimateString(x)
		assert.Equal(t, insertedWeights, estimate)

		weight := int64(9)
		insertedWeights += 9
		err = cms.UpdateString(x, weight)
		assert.NoError(t, err)

		estimate = cms.GetEstimateString(x)
		assert.Equal(t, insertedWeights, estimate)
	})

	t.Run("CM frequency cancellation", func(t *testing.T) {
		// "x" and "y" share a bucket with 5 buckets, so 6 keeps them apart.
		cms, err := NewCountMinSketch(uint8(1), int32(6), seed)
		assert.NoError(t, err)
		err = cms.UpdateString("x", 1)
		assert.NoError(t, err)
		err = cms.UpdateString("y", -1)
		assert.NoError(t, err)
		assert.Equal(t, int64(2), cms.GetTotalWeight())
		assert.Equal(t, int64(1), cms.GetEstimateString("x"))
		assert.Equal(t, int64(-1), cms.GetEstimateString("y"))
	})

	t.Run("CM frequency estimates", func(t *testing.T) {
		numItems := 10
		data := make([]uint64, numItems)
		frequencies := make([]int64, numItems)

		// Populate data slices
		for i := range numItems {
			data[i] = uint64(i)
			frequencies[i] = int64(uint64(1) << (uint64(numItems) - uint64(i)))
		}

		relativeError := 0.1
		confidence := 0.99
		numBuckets, err := SuggestNumBuckets(relativeError)
		assert.NoError(t, err)
		numHashes, err := SuggestNumHashes(confidence)
		assert.NoError(t, err)

		cms, err := NewCountMinSketch(numHashes, numBuckets, seed)
		assert.NoError(t, err)
		for i := range numItems {
			value := data[i]
			freq := frequencies[i]
			err = cms.UpdateUint64(value, freq)
			assert.NoError(t, err)
		}

		for i, d := range data {
			est := cms.GetEstimateUint64(d)
			upp := cms.GetUpperBoundUint64(d)
			low := cms.GetLowerBoundUint64(d)
			assert.Equal(t, est, upp)
			assert.GreaterOrEqual(t, est, frequencies[i])
			assert.LessOrEqual(t, low, est)
		}
	})

	t.Run("CM bounds under collisions", func(t *testing.T) {
		const numKeys = 10_000
		cms, err := NewCountMinSketchWithDefaultSeed(5, 128)
		assert.NoError(t, err)
		frequency := func(key uint64) int64 {
			if key%1_000 == 0 {
				return 1_000
			}
			return 1
		}
		for key := range uint64(numKeys) {
			assert.NoError(t, cms.UpdateUint64(key, frequency(key)))
		}

		misses := 0
		for key := range uint64(numKeys) {
			freq := frequency(key)
			estimate := cms.GetEstimateUint64(key)
			lower := cms.GetLowerBoundUint64(key)
			assert.GreaterOrEqual(t, estimate, freq)
			assert.GreaterOrEqual(t, lower, int64(0))
			assert.Equal(t, estimate, cms.GetUpperBoundUint64(key))
			if freq == 1_000 {
				assert.GreaterOrEqual(t, lower, int64(500))
			}
			if lower > freq {
				misses++
			}
		}
		assert.LessOrEqual(t, float64(misses), float64(numKeys)*math.Exp(-5.0))

		negative, err := NewCountMinSketchWithDefaultSeed(5, 128)
		assert.NoError(t, err)
		item := []byte("x")
		assert.NoError(t, negative.Update(item, -10))
		assert.Equal(t, int64(-10), negative.GetEstimate(item))
		assert.Equal(t, int64(-10), negative.GetLowerBound(item))
		assert.Equal(t, int64(-10), negative.GetUpperBound(item))
	})

	t.Run("CM merge - reject", func(t *testing.T) {
		relativeError := 0.25
		confidence := 0.9
		numBuckets, err := SuggestNumBuckets(relativeError)
		assert.NoError(t, err)
		numHashes, err := SuggestNumHashes(confidence)
		assert.NoError(t, err)

		cms, err := NewCountMinSketch(numHashes, numBuckets, seed)
		assert.NoError(t, err)
		err = cms.Merge(cms)
		assert.Error(t, err)
		assert.ErrorContains(t, err, "cannot merge sketch with itself")

		s1, err := NewCountMinSketch(numHashes+1, numBuckets, seed)
		assert.NoError(t, err)
		err = cms.Merge(s1)
		assert.Error(t, err)
		assert.ErrorContains(t, err, "sketches are incompatible")

		s2, err := NewCountMinSketch(numHashes, numBuckets+1, seed)
		assert.NoError(t, err)
		err = cms.Merge(s2)
		assert.Error(t, err)
		assert.ErrorContains(t, err, "sketches are incompatible")

		s3, err := NewCountMinSketch(numHashes, numBuckets, 1)
		assert.NoError(t, err)
		err = cms.Merge(s3)
		assert.Error(t, err)
		assert.ErrorContains(t, err, "sketches are incompatible")
	})

	t.Run("CM merge - pass", func(t *testing.T) {
		relativeError := 0.25
		confidence := 0.9
		numBuckets, err := SuggestNumBuckets(relativeError)
		assert.NoError(t, err)
		numHashes, err := SuggestNumHashes(confidence)
		assert.NoError(t, err)

		cms, err := NewCountMinSketch(numHashes, numBuckets, seed)
		assert.NoError(t, err)

		otherCms, err := NewCountMinSketch(cms.GetNumHashes(), cms.GetNumBuckets(), seed)
		assert.NoError(t, err)

		err = cms.Merge(otherCms)
		assert.NoError(t, err)
		assert.Equal(t, int64(0), cms.GetTotalWeight())

		data := []uint64{2, 3, 5, 7}
		for _, d := range data {
			err = cms.UpdateUint64(d, int64(1))
			assert.NoError(t, err)
			err = otherCms.UpdateUint64(d, int64(1))
			assert.NoError(t, err)
		}
		err = cms.Merge(otherCms)
		assert.NoError(t, err)
		assert.Equal(t, cms.GetTotalWeight(), 2*otherCms.GetTotalWeight())

		for _, d := range data {
			assert.GreaterOrEqual(t, cms.GetEstimateUint64(d), int64(2))
			assert.Equal(t, cms.GetEstimateUint64(d), cms.GetUpperBoundUint64(d))
			assert.LessOrEqual(t, cms.GetLowerBoundUint64(d), int64(2))
		}
	})

	t.Run("CM merge with an empty sketch", func(t *testing.T) {
		c, err := NewCountMinSketch(3, 5, seed)
		assert.NoError(t, err)
		assert.NoError(t, c.UpdateUint64(1, 7))
		image := serialize(t, c)

		empty, err := NewCountMinSketch(3, 5, seed)
		assert.NoError(t, err)
		assert.NoError(t, c.Merge(empty))
		assert.Equal(t, image, serialize(t, c))

		assert.NoError(t, empty.Merge(c))
		assert.Equal(t, image, serialize(t, empty))
		assert.NoError(t, empty.UpdateUint64(1, 1))
		assert.Equal(t, image, serialize(t, c))
	})

	t.Run("CM serialize-deserialize", func(t *testing.T) {
		numHashes := uint8(3)
		numBuckets := int32(5)
		c, err := NewCountMinSketch(numHashes, numBuckets, seed)
		assert.NoError(t, err)
		var buf []byte
		b := bytes.NewBuffer(buf)
		err = c.Serialize(b)
		assert.NoError(t, err)

		d, err := NewCountMinSketchFromSlice(b.Bytes(), seed)
		assert.NoError(t, err)
		assert.Equal(t, c, d)
		assert.NotEqual(t, &c, d)

		data := []uint64{2, 3, 5, 7}
		for _, d := range data {
			err = c.UpdateUint64(d, int64(1))
			assert.NoError(t, err)
		}

		b.Reset()
		err = c.Serialize(b)
		assert.NoError(t, err)

		d, err = NewCountMinSketchFromSlice(b.Bytes(), seed)
		assert.NoError(t, err)
		assert.Equal(t, c, d)
		assert.NotEqual(t, &c, d)

		_, err = NewCountMinSketchFromSlice(b.Bytes(), seed+1)
		assert.Error(t, err)
	})

	t.Run("CM deserialize truncated non-empty", func(t *testing.T) {
		c, err := NewCountMinSketch(5, 64, seed)
		assert.NoError(t, err)
		for i := range uint64(10) {
			assert.NoError(t, c.UpdateUint64(i, int64(10*i*i)))
		}
		var b bytes.Buffer
		assert.NoError(t, c.Serialize(&b))
		data := b.Bytes()

		for trim := 1; trim <= 24; trim++ {
			d, err := NewCountMinSketchFromSlice(data[:len(data)-trim], seed)
			assert.ErrorContains(t, err, "bytes expected", "trim %d", trim)
			assert.Nil(t, d)
		}
	})

	t.Run("CM deserialize rejects a short image before allocating the table", func(t *testing.T) {
		c, err := NewCountMinSketch(3, 5, seed)
		assert.NoError(t, err)
		assert.NoError(t, c.UpdateUint64(1, 1))
		var b bytes.Buffer
		assert.NoError(t, c.Serialize(&b))
		data := b.Bytes()
		binary.LittleEndian.PutUint32(data[8:], 1<<20)

		allocated := allocatedBytes(func() {
			d, err := NewCountMinSketchFromSlice(data, seed)
			assert.ErrorContains(t, err, "bytes expected")
			assert.Nil(t, d)
		})
		assert.Less(t, allocated, uint64(1<<20))
	})

	t.Run("CM empty sketch does not allocate the table", func(t *testing.T) {
		allocated := allocatedBytes(func() {
			c, err := NewCountMinSketch(3, 1<<20, seed)
			assert.NoError(t, err)
			d, err := NewCountMinSketchFromSlice(serialize(t, c), seed)
			assert.NoError(t, err)
			assert.NoError(t, c.Merge(d))
			assert.Equal(t, int64(0), c.GetEstimateUint64(1))
		})
		assert.Less(t, allocated, uint64(1<<20))
	})

	t.Run("CM deserialize ignores trailing bytes", func(t *testing.T) {
		c, err := NewCountMinSketch(5, 64, seed)
		assert.NoError(t, err)
		assert.NoError(t, c.UpdateUint64(1, 1))
		var b bytes.Buffer
		assert.NoError(t, c.Serialize(&b))

		data := append(b.Bytes(), make([]byte, 8)...)
		d, err := NewCountMinSketchFromSlice(data, seed)
		assert.NoError(t, err)
		assert.Equal(t, c, d)
	})

	t.Run("CM deserialize rejects invalid dimensions", func(t *testing.T) {
		c, err := NewCountMinSketch(2, 64, seed)
		assert.NoError(t, err)
		assert.NoError(t, c.UpdateUint64(1, 1))
		var b bytes.Buffer
		assert.NoError(t, c.Serialize(&b))
		data := b.Bytes()

		// numBuckets * numHashes wraps to 0 in 32-bit arithmetic
		overflow := bytes.Clone(data)
		binary.LittleEndian.PutUint32(overflow[8:], 1<<29)
		overflow[12] = 8
		d, err := NewCountMinSketchFromSlice(overflow, seed)
		assert.ErrorContains(t, err, "these parameters generate a sketch that exceeds 2^30 elements")
		assert.Nil(t, d)

		zeroHashes := bytes.Clone(data)
		zeroHashes[12] = 0
		d, err = NewCountMinSketchFromSlice(zeroHashes, seed)
		assert.ErrorContains(t, err, "number of hashes must be positive")
		assert.Nil(t, d)
	})

	t.Run("CM deserialize rejects a wrong header", func(t *testing.T) {
		c, err := NewCountMinSketch(3, 64, seed)
		assert.NoError(t, err)
		assert.NoError(t, c.UpdateUint64(1, 1))
		var b bytes.Buffer
		assert.NoError(t, c.Serialize(&b))

		for _, tc := range []struct {
			name   string
			offset int
			value  byte
		}{
			{"preamble longs 3", 0, 3},
			{"serial version 0", 1, 0},
			{"serial version 3", 1, 3},
			{"REQ family ID", 2, byte(internal.FamilyEnum.REQ.Id)},
		} {
			data := bytes.Clone(b.Bytes())
			data[tc.offset] = tc.value
			d, err := NewCountMinSketchFromSlice(data, seed)
			assert.ErrorContains(t, err, "possible corruption", tc.name)
			assert.Nil(t, d, tc.name)
		}
	})

	t.Run("CM number of hashes range", func(t *testing.T) {
		for _, bad := range []uint8{128, 255} {
			c, err := NewCountMinSketch(bad, 3, seed)
			assert.ErrorContains(t, err, "number of hashes must be at most 127", "numHashes %d", bad)
			assert.Nil(t, c)
		}

		c, err := NewCountMinSketch(127, 3, seed)
		assert.NoError(t, err)
		assert.NoError(t, c.UpdateUint64(1, 7))
		var b bytes.Buffer
		assert.NoError(t, c.Serialize(&b))
		assert.Equal(t, byte(127), b.Bytes()[12])
		d, err := NewCountMinSketchFromSlice(b.Bytes(), seed)
		assert.NoError(t, err)
		assert.Equal(t, c, d)

		tooMany := bytes.Clone(b.Bytes())
		tooMany[12] = 128
		d, err = NewCountMinSketchFromSlice(tooMany, seed)
		assert.ErrorContains(t, err, "number of hashes must be at most 127")
		assert.Nil(t, d)
	})

	t.Run("CM version 1 images with up to 255 hashes are read", func(t *testing.T) {
		c, err := newCountMinSketch(255, 3, seed, SerialVersion1)
		assert.NoError(t, err)
		assert.NoError(t, c.UpdateUint64(1, 7))
		var b bytes.Buffer
		assert.NoError(t, c.Serialize(&b))
		assert.Equal(t, byte(SerialVersion1), b.Bytes()[1])
		assert.Equal(t, byte(255), b.Bytes()[12])

		d, err := NewCountMinSketchFromSlice(b.Bytes(), seed)
		assert.NoError(t, err)
		assert.Equal(t, c, d)
		assert.Equal(t, int64(7), d.GetEstimateUint64(1))
	})
}

const specSeed = int64(9001)

func TestCountMinSketchV2SpecVectors(t *testing.T) {
	t.Run("XXH64", func(t *testing.T) {
		assert.Equal(t, uint64(0xEF46DB3751D8E999), xxh64(nil, 0))
		assert.Equal(t, uint64(0xD24EC4F1A98C6E5B), xxh64([]byte("a"), 0))
		assert.Equal(t, uint64(0x44BC2CF5AD770999), xxh64([]byte("abc"), 0))
	})

	t.Run("row seeds", func(t *testing.T) {
		for _, tc := range []struct {
			seed     int64
			expected []uint64
		}{
			{9001, []uint64{0xD71D64972584A288, 0xEFE8454A6499F311, 0x23819BE21B1B1D9E}},
			{42, []uint64{0xB71B47EBDA15746C, 0x9ED50FD59358D232, 0xD19FE30002B9A3CD}},
		} {
			c, err := NewCountMinSketch(3, 1000, tc.seed)
			assert.NoError(t, err)
			assert.Equal(t, tc.expected, c.hashSeeds, "seed %d", tc.seed)
		}
	})

	t.Run("buckets", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			seed    int64
			update  func(c *CountMinSketch) error
			buckets []int
		}{
			{"integer 1", 9001, func(c *CountMinSketch) error { return c.UpdateUint64(1, 1) }, []int{185, 898, 4}},
			{"integer 9", 9001, func(c *CountMinSketch) error { return c.UpdateUint64(9, 1) }, []int{490, 217, 440}},
			{"integer -1", 9001, func(c *CountMinSketch) error { return c.UpdateUint64(math.MaxUint64, 1) }, []int{256, 641, 308}},
			{"integer 0x8000000000000000", 9001, func(c *CountMinSketch) error { return c.UpdateUint64(1<<63, 1) }, []int{951, 0, 298}},
			{"string apple", 9001, func(c *CountMinSketch) error { return c.UpdateString("apple", 1) }, []int{130, 747, 144}},
			{"string été", 9001, func(c *CountMinSketch) error { return c.UpdateString("été", 1) }, []int{806, 491, 163}},
			{"seed 42, integer 1", 42, func(c *CountMinSketch) error { return c.UpdateUint64(1, 1) }, []int{468, 459, 696}},
			{"seed 42, integer 9", 42, func(c *CountMinSketch) error { return c.UpdateUint64(9, 1) }, []int{841, 428, 322}},
		} {
			c, err := NewCountMinSketch(3, 1000, tc.seed)
			assert.NoError(t, err)
			assert.NoError(t, tc.update(c))
			expected := make([]int64, 3*1000)
			for row, bucket := range tc.buckets {
				expected[row*1000+bucket] = 1
			}
			assert.Equal(t, expected, c.sketchSlice, tc.name)
		}
	})

	t.Run("images", func(t *testing.T) {
		empty, err := NewCountMinSketch(2, 9, specSeed)
		assert.NoError(t, err)
		assert.Equal(t, uint8(SerialVersion2), empty.serialVersion)
		assert.Equal(t, mustHex(t, "02021201000000000900000002cc9300"), serialize(t, empty))

		c, err := NewCountMinSketch(2, 9, specSeed)
		assert.NoError(t, err)
		assert.NoError(t, c.UpdateUint64(1, 10))
		assert.NoError(t, c.UpdateUint64(9, 810))
		assert.NoError(t, c.UpdateString("apple", 5))

		expected := make([]byte, 168)
		copy(expected, mustHex(t, "02021200000000000900000002cc9300"))
		binary.LittleEndian.PutUint64(expected[16:], 825)
		for _, counter := range []struct {
			index int // row * numBuckets + bucket
			value uint64
		}{
			{0, 810}, {4, 5}, {6, 10}, // row 0
			{9 + 1, 5}, {9 + 2, 810}, {9 + 7, 10}, // row 1
		} {
			binary.LittleEndian.PutUint64(expected[24+8*counter.index:], counter.value)
		}
		assert.Equal(t, expected, serialize(t, c))

		read, err := NewCountMinSketchFromSlice(expected, specSeed)
		assert.NoError(t, err)
		assert.Equal(t, uint8(SerialVersion2), read.serialVersion)
		assert.Equal(t, int64(10), read.GetEstimateUint64(1))
		assert.Equal(t, int64(810), read.GetEstimateUint64(9))
		assert.Equal(t, int64(5), read.GetEstimateString("apple"))
		assert.Equal(t, expected, serialize(t, read))
	})
}

func TestCountMinSketchV2(t *testing.T) {
	t.Run("uint64 items hash as their little-endian bytes", func(t *testing.T) {
		a, err := NewCountMinSketch(4, 101, specSeed)
		assert.NoError(t, err)
		b, err := NewCountMinSketch(4, 101, specSeed)
		assert.NoError(t, err)
		for _, item := range []uint64{0, 1, math.MaxUint64, 1 << 63, math.MaxInt64, 0x0123456789ABCDEF} {
			le := binary.LittleEndian.AppendUint64(nil, item)
			assert.NoError(t, a.UpdateUint64(item, 3))
			assert.NoError(t, b.Update(le, 3))
		}
		assert.Equal(t, serialize(t, a), serialize(t, b))
	})

	t.Run("version 1 images keep the legacy hashing", func(t *testing.T) {
		seed := int64(1234)
		numHashes, numBuckets := 3, 17
		empty, err := NewCountMinSketch(uint8(numHashes), int32(numBuckets), seed)
		assert.NoError(t, err)
		emptyV1 := serialize(t, empty)
		emptyV1[1] = SerialVersion1

		v1, err := NewCountMinSketchFromSlice(emptyV1, seed)
		assert.NoError(t, err)
		assert.Equal(t, uint8(SerialVersion1), v1.serialVersion)
		assert.NoError(t, v1.UpdateUint64(7, 11))
		assert.NoError(t, v1.UpdateString("legacy", 13))

		image := serialize(t, v1)
		assert.Equal(t, byte(SerialVersion1), image[1])

		// Independent version 1 computation.
		rng := rand.New(rand.NewSource(seed))
		expected := make([]int64, numHashes*numBuckets)
		item7 := binary.LittleEndian.AppendUint64(nil, 7)
		for i := range numHashes {
			rowSeed := uint64(int64(rng.Int()) + seed)
			h7, _ := internal.HashByteArrMurmur3(item7, 0, len(item7), rowSeed)
			hLegacy, _ := internal.HashByteArrMurmur3([]byte("legacy"), 0, len("legacy"), rowSeed)
			expected[i*numBuckets+int(h7%uint64(numBuckets))] += 11
			expected[i*numBuckets+int(hLegacy%uint64(numBuckets))] += 13
		}
		for k, value := range expected {
			assert.Equal(t, value, int64(binary.LittleEndian.Uint64(image[24+8*k:])), "counter %d", k)
		}

		reread, err := NewCountMinSketchFromSlice(image, seed)
		assert.NoError(t, err)
		assert.Equal(t, uint8(SerialVersion1), reread.serialVersion)
		assert.Equal(t, v1.GetEstimateUint64(7), reread.GetEstimateUint64(7))
		assert.Equal(t, v1.GetEstimateString("legacy"), reread.GetEstimateString("legacy"))
		assert.Equal(t, image, serialize(t, reread))
	})

	t.Run("version 1 and version 2 can't be merged", func(t *testing.T) {
		seed := int64(1234)
		v2, err := NewCountMinSketch(3, 17, seed)
		assert.NoError(t, err)
		emptyV1 := serialize(t, v2)
		emptyV1[1] = SerialVersion1
		v1, err := NewCountMinSketchFromSlice(emptyV1, seed)
		assert.NoError(t, err)

		assert.ErrorContains(t, v1.Merge(v2), "cannot merge sketches with different serial versions: 1 and 2")
		assert.ErrorContains(t, v2.Merge(v1), "cannot merge sketches with different serial versions: 2 and 1")
	})

	t.Run("empty items are ignored", func(t *testing.T) {
		c, err := NewCountMinSketch(3, 17, specSeed)
		assert.NoError(t, err)
		assert.NoError(t, c.Update(nil, 5))
		assert.NoError(t, c.Update([]byte{}, 5))
		assert.NoError(t, c.UpdateString("", 5))
		assert.True(t, c.IsEmpty())

		// Checked on a non-empty sketch, where the bounds of a real item are nonzero.
		assert.NoError(t, c.UpdateString("x", 100))
		assert.Equal(t, int64(100), c.GetUpperBound([]byte("x")))
		lower := c.GetLowerBound([]byte("x"))
		assert.Greater(t, lower, int64(0))
		assert.Less(t, lower, int64(100))
		for _, item := range [][]byte{nil, {}, []byte("missing")} {
			assert.Equal(t, int64(0), c.GetEstimate(item))
			assert.Equal(t, int64(0), c.GetLowerBound(item))
			assert.Equal(t, int64(0), c.GetUpperBound(item))
		}
		assert.Equal(t, int64(0), c.GetEstimateString(""))
	})

	t.Run("default seed is 9001", func(t *testing.T) {
		c, err := NewCountMinSketchWithDefaultSeed(2, 9)
		assert.NoError(t, err)
		assert.Equal(t, specSeed, c.GetSeed())
		assert.Equal(t, uint8(SerialVersion2), c.serialVersion)
		expected, err := NewCountMinSketch(2, 9, specSeed)
		assert.NoError(t, err)
		assert.Equal(t, serialize(t, expected), serialize(t, c))
	})
}

func TestCountMinSketch_GetSerializedSizeBytes(t *testing.T) {
	const (
		emptySize = 16
		fullSize  = 16 + 8 + 3*17*8
	)

	c, err := NewCountMinSketchWithDefaultSeed(3, 17)
	assert.NoError(t, err)
	image := serialize(t, c)
	assert.Equal(t, emptySize, c.GetSerializedSizeBytes())
	assert.Len(t, image, emptySize)

	image[1] = SerialVersion1
	v1, err := NewCountMinSketchFromSliceWithDefaultSeed(image)
	assert.NoError(t, err)
	assert.Equal(t, emptySize, v1.GetSerializedSizeBytes())

	for _, sketch := range []*CountMinSketch{c, v1} {
		assert.NoError(t, sketch.UpdateString("x", 5))
		assert.Equal(t, fullSize, sketch.GetSerializedSizeBytes())
		assert.Len(t, serialize(t, sketch), fullSize)
	}
}

func serialize(t *testing.T, c *CountMinSketch) []byte {
	t.Helper()
	var b bytes.Buffer
	assert.NoError(t, c.Serialize(&b))
	return b.Bytes()
}

func allocatedBytes(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	assert.NoError(t, err)
	return b
}

func BenchmarkCountMinSketch_Update(b *testing.B) {
	cms, err := NewCountMinSketch(uint8(3), int32(1024), int64(1234567))
	if err != nil {
		b.Fatal(err)
	}
	item := []byte("benchmark-item")

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := cms.Update(item, 1); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCountMinSketch_GetEstimate(b *testing.B) {
	cms, err := NewCountMinSketch(uint8(3), int32(1024), int64(1234567))
	if err != nil {
		b.Fatal(err)
	}
	item := []byte("benchmark-item")
	if err := cms.Update(item, 1); err != nil {
		b.Fatal(err)
	}

	var sink int64
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		sink = cms.GetEstimate(item)
	}
	_ = sink
}

func BenchmarkCountMinSketchFromSlice(b *testing.B) {
	for _, buckets := range []int32{16, 1024, 65536} {
		b.Run(fmt.Sprintf("buckets=%d", buckets), func(b *testing.B) {
			s, err := NewCountMinSketchWithDefaultSeed(5, buckets)
			if err != nil {
				b.Fatal(err)
			}
			if err := s.UpdateString("key", 42); err != nil {
				b.Fatal(err)
			}
			var buf bytes.Buffer
			if err := s.Serialize(&buf); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				if _, err := NewCountMinSketchFromSliceWithDefaultSeed(buf.Bytes()); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
