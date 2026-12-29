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

// Package count is intended for implementations of the Count Sketch and the Count-min Sketch both
// of which can be used to estimate frequency-moments of a stream of distinct elements. They are
// different from the unique counting sketches (HLL, Theta, CPC, etc.) and different from the
// Frequent-Items Sketch.
//
// See https://en.wikipedia.org/wiki/Count_sketch and
// https://en.wikipedia.org/wiki/Count%E2%80%93min_sketch
package count

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"strings"

	"github.com/cespare/xxhash/v2"

	"github.com/apache/datasketches-go/internal"
)

// Implementation of the CountMin sketch data structure of Cormode and Muthukrishnan.
// [1] - http://dimacs.rutgers.edu/~graham/pubs/papers/cm-full.pdf
type CountMinSketch struct {
	numBuckets    int32 // counter array size for each of the hashing function
	numHashes     uint8 // number of hashing functions
	serialVersion uint8
	sketchSlice   []int64 // nil until the first update or merge
	seed          int64
	totalWeight   int64
	hashSeeds     []uint64
}

// NewCountMinSketch creates an instance of the CountMin sketch given parameters numHashes, numBuckets and hash seed.
// numHashes must be from 1 to 127, and numBuckets at least 3. SuggestNumHashes and SuggestNumBuckets give suitable
// values for a desired confidence and relative error.
func NewCountMinSketch(numHashes uint8, numBuckets int32, seed int64) (*CountMinSketch, error) {
	return newCountMinSketch(numHashes, numBuckets, seed, SerialVersion2)
}

func newCountMinSketch(numHashes uint8, numBuckets int32, seed int64, serialVersion uint8) (*CountMinSketch, error) {
	if numBuckets < minNumBuckets {
		return nil, errors.New("using fewer than 3 buckets incurs relative error greater than 1.0")
	}

	if numHashes == 0 {
		return nil, errors.New("number of hashes must be positive")
	}

	if serialVersion == SerialVersion2 && numHashes > maxNumHashes {
		return nil, fmt.Errorf("number of hashes must be at most %d: %d", maxNumHashes, numHashes)
	}

	if int64(numBuckets)*int64(numHashes) >= maxNumElements {
		return nil, errors.New("these parameters generate a sketch that exceeds 2^30 elements")
	}

	hashSeeds := make([]uint64, numHashes)
	if serialVersion == SerialVersion1 {
		rng := rand.New(rand.NewSource(seed))
		for i := range int(numHashes) {
			hashSeeds[i] = uint64(int64(rng.Int()) + seed)
		}
	} else {
		// rowSeed[i] = XXH64(LE64(i), seed)
		var b [8]byte
		for i := range int(numHashes) {
			binary.LittleEndian.PutUint64(b[:], uint64(i))
			hashSeeds[i] = xxh64(b[:], uint64(seed))
		}
	}

	return &CountMinSketch{
		numBuckets:    numBuckets,
		numHashes:     numHashes,
		serialVersion: serialVersion,
		seed:          seed,
		hashSeeds:     hashSeeds,
	}, nil
}

func xxh64(b []byte, seed uint64) uint64 {
	var d xxhash.Digest
	d.ResetWithSeed(seed)
	_, _ = d.Write(b)
	return d.Sum64()
}

// NewCountMinSketchWithDefaultSeed creates an instance of the CountMin sketch given parameters numHashes and numBuckets,
// using the library default seed (9001).
func NewCountMinSketchWithDefaultSeed(numHashes uint8, numBuckets int32) (*CountMinSketch, error) {
	return NewCountMinSketch(numHashes, numBuckets, int64(internal.DEFAULT_UPDATE_SEED))
}

func (c *CountMinSketch) GetNumBuckets() int32 {
	return c.numBuckets
}

func (c *CountMinSketch) GetNumHashes() uint8 {
	return c.numHashes
}

func (c *CountMinSketch) GetTotalWeight() int64 {
	return c.totalWeight
}

func (c *CountMinSketch) GetSeed() int64 {
	return c.seed
}

func (c *CountMinSketch) GetRelativeError() float64 {
	return math.Exp(1.0) / float64(c.numBuckets)
}

// IsEmpty returns true if the total weight is 0.
func (c *CountMinSketch) IsEmpty() bool {
	return c.totalWeight == 0
}

func (c *CountMinSketch) ensureTable() {
	if c.sketchSlice == nil {
		c.sketchSlice = make([]int64, int(c.numBuckets)*int(c.numHashes))
	}
}

func (c *CountMinSketch) hashLocation(item []byte, i int, seed uint64) int64 {
	var bucketIndex uint64
	if c.serialVersion == SerialVersion1 {
		h1, _ := internal.HashByteArrMurmur3(item, 0, len(item), seed)
		bucketIndex = h1 % uint64(c.numBuckets)
	} else {
		// The shift clears the top bit, so languages with signed 64-bit integers get the same bucket.
		bucketIndex = (xxh64(item, seed) >> 1) % uint64(c.numBuckets)
	}
	return int64(i)*int64(c.numBuckets) + int64(bucketIndex)
}

func (c *CountMinSketch) Update(item []byte, weight int64) error {
	if len(item) == 0 {
		return nil
	}

	c.ensureTable()
	if weight < 0 {
		c.totalWeight += -weight
	} else {
		c.totalWeight += weight
	}

	for i, s := range c.hashSeeds {
		c.sketchSlice[c.hashLocation(item, i, s)] += weight
	}
	return nil
}

func (c *CountMinSketch) UpdateUint64(item uint64, weight int64) error {
	b := make([]byte, 8)
	binary.LittleEndian.PutUint64(b, item)
	return c.Update(b, weight)
}

func (c *CountMinSketch) UpdateString(item string, weight int64) error {
	if len(item) == 0 {
		return nil
	}

	return c.Update([]byte(item), weight)
}

func (c *CountMinSketch) GetEstimate(item []byte) int64 {
	table := c.sketchSlice
	if len(item) == 0 || table == nil {
		return 0
	}

	estimate := int64(math.MaxInt64)
	for i, s := range c.hashSeeds {
		estimate = min(estimate, table[c.hashLocation(item, i, s)])
	}
	return estimate
}

func (c *CountMinSketch) GetEstimateUint64(item uint64) int64 {
	b := make([]byte, 8)
	binary.LittleEndian.PutUint64(b, item)
	return c.GetEstimate(b)
}

func (c *CountMinSketch) GetEstimateString(item string) int64 {
	if len(item) == 0 {
		return 0
	}
	return c.GetEstimate([]byte(item))
}

// GetUpperBound returns the estimate for item. When every item has a nonnegative
// net frequency, collisions can only raise bucket counters, so the estimate is
// a deterministic upper bound on the true frequency. If any item has a negative
// net frequency, no upper bound is guaranteed.
func (c *CountMinSketch) GetUpperBound(item []byte) int64 {
	return c.GetEstimate(item)
}

func (c *CountMinSketch) GetUpperBoundUint64(item uint64) int64 {
	b := make([]byte, 8)
	binary.LittleEndian.PutUint64(b, item)
	return c.GetUpperBound(b)
}

// GetLowerBound returns the estimate for item minus
// int64(GetRelativeError() * float64(GetTotalWeight())), clamped at zero.
// When every item has a nonnegative net frequency, this lower bound holds
// for a given item with probability at least 1 - e^(-numHashes).
// Negative estimates are returned unchanged. If any item has a negative net
// frequency, no confidence bound is guaranteed.
func (c *CountMinSketch) GetLowerBound(item []byte) int64 {
	estimate := c.GetEstimate(item)
	if estimate <= 0 || c.totalWeight <= 0 {
		return estimate
	}
	errorAllowance := int64(c.GetRelativeError() * float64(c.GetTotalWeight()))
	if estimate > errorAllowance {
		return estimate - errorAllowance
	}
	return 0
}

func (c *CountMinSketch) GetLowerBoundUint64(item uint64) int64 {
	b := make([]byte, 8)
	binary.LittleEndian.PutUint64(b, item)
	return c.GetLowerBound(b)
}

func (c *CountMinSketch) Merge(otherSketch *CountMinSketch) error {
	if c == otherSketch {
		return errors.New("cannot merge sketch with itself")
	}

	canMerge := c.GetNumHashes() == otherSketch.GetNumHashes() &&
		c.GetNumBuckets() == otherSketch.GetNumBuckets() &&
		c.GetSeed() == otherSketch.GetSeed()

	if !canMerge {
		return errors.New("sketches are incompatible")
	}

	if c.serialVersion != otherSketch.serialVersion {
		return fmt.Errorf("cannot merge sketches with different serial versions: %d and %d",
			c.serialVersion, otherSketch.serialVersion)
	}

	if otherSketch.sketchSlice == nil {
		return nil
	}

	c.ensureTable()
	for i := range c.sketchSlice {
		c.sketchSlice[i] += otherSketch.sketchSlice[i]
	}
	c.totalWeight += otherSketch.totalWeight

	return nil
}

// GetSerializedSizeBytes returns the number of bytes Serialize writes for the current sketch.
func (c *CountMinSketch) GetSerializedSizeBytes() int {
	if c.IsEmpty() {
		return PreambleLongsShort * 8
	}
	// preamble + total weight + table
	return PreambleLongsShort*8 + 8*(1+int(c.numBuckets)*int(c.numHashes))
}

func (c *CountMinSketch) Serialize(w io.Writer) error {
	preambleLongs := byte(PreambleLongsShort)
	serVer := c.serialVersion
	familyID := byte(internal.FamilyEnum.CountMinSketch.Id)

	var flagsByte byte
	if c.IsEmpty() {
		flagsByte |= 1 << IsEmpty
	}
	unused32 := uint32(Null32)

	if err := binary.Write(w, binary.LittleEndian, preambleLongs); err != nil {
		return err
	}
	if err := binary.Write(w, binary.LittleEndian, serVer); err != nil {
		return err
	}
	if err := binary.Write(w, binary.LittleEndian, familyID); err != nil {
		return err
	}
	if err := binary.Write(w, binary.LittleEndian, flagsByte); err != nil {
		return err
	}
	if err := binary.Write(w, binary.LittleEndian, unused32); err != nil {
		return err
	}

	seedHash, err := internal.ComputeSeedHash(c.seed)
	if err != nil {
		return err
	}

	if err := binary.Write(w, binary.LittleEndian, c.numBuckets); err != nil {
		return err
	}
	if err := binary.Write(w, binary.LittleEndian, c.numHashes); err != nil {
		return err
	}
	if err := binary.Write(w, binary.LittleEndian, seedHash); err != nil {
		return err
	}
	unused8 := byte(Null8)
	if err := binary.Write(w, binary.LittleEndian, unused8); err != nil {
		return err
	}

	// Skip rest if sketch is empty
	if c.IsEmpty() {
		return nil
	}

	if err := binary.Write(w, binary.LittleEndian, c.totalWeight); err != nil {
		return err
	}

	return binary.Write(w, binary.LittleEndian, c.sketchSlice)
}

// String returns a human-readable summary of this sketch.
func (c *CountMinSketch) String() string {
	capacity := int(c.numBuckets) * int(c.numHashes)
	filled := 0
	for _, count := range c.sketchSlice {
		if count != 0 {
			filled++
		}
	}

	var sb strings.Builder
	sb.WriteString("### CountMinSketch SUMMARY:\n")
	fmt.Fprintf(&sb, "   Num hashes     : %d\n", c.numHashes)
	fmt.Fprintf(&sb, "   Num buckets    : %d\n", c.numBuckets)
	fmt.Fprintf(&sb, "   Total weight   : %d\n", c.totalWeight)
	fmt.Fprintf(&sb, "   Capacity bins  : %d\n", capacity)
	fmt.Fprintf(&sb, "   Filled bins    : %d\n", filled)
	fmt.Fprintf(&sb, "   Pct filled     : %.3f%%\n", float64(filled)*100/float64(capacity))
	sb.WriteString("### END SKETCH SUMMARY\n")
	return sb.String()
}

// NewCountMinSketchFromSlice deserializes a Count-Min sketch from a byte slice.
func NewCountMinSketchFromSlice(b []byte, seed int64) (*CountMinSketch, error) {
	r := bytes.NewReader(b)
	var err error

	var preamble byte
	err = binary.Read(r, binary.LittleEndian, &preamble)
	if err != nil {
		return nil, err
	}

	var serVe byte
	err = binary.Read(r, binary.LittleEndian, &serVe)
	if err != nil {
		return nil, err
	}

	var familyID byte
	err = binary.Read(r, binary.LittleEndian, &familyID)
	if err != nil {
		return nil, err
	}

	var flag byte
	err = binary.Read(r, binary.LittleEndian, &flag)
	if err != nil {
		return nil, err
	}

	err = checkHeaderValidity(preamble, serVe, familyID)
	if err != nil {
		return nil, err
	}

	unused32 := make([]byte, 4)
	_, err = r.Read(unused32)
	if err != nil {
		return nil, err
	}

	var numBuckets int32
	err = binary.Read(r, binary.LittleEndian, &numBuckets)
	if err != nil {
		return nil, err
	}

	var numHashes uint8
	err = binary.Read(r, binary.LittleEndian, &numHashes)
	if err != nil {
		return nil, err
	}

	var seedHash int16
	err = binary.Read(r, binary.LittleEndian, &seedHash)
	if err != nil {
		return nil, err
	}

	expectedSeedHash, err := internal.ComputeSeedHash(seed)
	if err != nil {
		return nil, err
	}
	if seedHash != expectedSeedHash {
		return nil, fmt.Errorf("incompatible seed hashes: %d, %d", seedHash, expectedSeedHash)
	}

	var unused8 int8
	err = binary.Read(r, binary.LittleEndian, &unused8)
	if err != nil {
		return nil, err
	}

	cms, err := newCountMinSketch(numHashes, numBuckets, seed, serVe)
	if err != nil {
		return nil, err
	}

	isEmpty := (flag & (1 << IsEmpty)) > 0
	if isEmpty {
		return cms, nil
	}

	// preamble (already read) + total weight + table
	expectedBytes := PreambleLongsShort*8 + 8*(1+int64(numBuckets)*int64(numHashes))
	if int64(len(b)) < expectedBytes {
		return nil, fmt.Errorf("at least %d bytes expected, actual %d", expectedBytes, len(b))
	}
	cms.ensureTable()

	// Decode directly from the validated input to avoid a table-sized
	// temporary buffer in binary.Read.
	payload := b[PreambleLongsShort*8:]
	cms.totalWeight = int64(binary.LittleEndian.Uint64(payload))
	for i := range cms.sketchSlice {
		payload = payload[8:]
		cms.sketchSlice[i] = int64(binary.LittleEndian.Uint64(payload))
	}

	return cms, nil
}

// NewCountMinSketchFromSliceWithDefaultSeed deserializes a Count-Min sketch from a byte slice
// that was serialized with the library default seed (9001).
func NewCountMinSketchFromSliceWithDefaultSeed(b []byte) (*CountMinSketch, error) {
	return NewCountMinSketchFromSlice(b, int64(internal.DEFAULT_UPDATE_SEED))
}

// Deserialize deserializes a Count-Min sketch from a byte slice.
//
// Deprecated: use NewCountMinSketchFromSlice instead.
func (c *CountMinSketch) Deserialize(b []byte, seed int64) (*CountMinSketch, error) {
	return NewCountMinSketchFromSlice(b, seed)
}
