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

package sampling

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"strings"

	"github.com/apache/datasketches-go/common"
	"github.com/apache/datasketches-go/internal"
)

const (
	defaultResizeFactor = ResizeX8
	minK                = 2

	// smallest sampling array allocated: 16
	minLgArrItems = 4

	// Using 48 bits to capture number of items seen,
	// so sketch cannot process more after this many items capacity
	maxItemsSeen = 0xFFFFFFFFFFFF
)

var (
	ErrSketchExceedsMaxCapacity = fmt.Errorf("sketch cannot process more than %d items", maxItemsSeen)
)

// ReservoirItemsSketch provides a reservoir sample over an input stream of items. The sketch contains a
// uniform random sample of unweighted items from the stream.
type ReservoirItemsSketch[T any] struct {
	k    int   // maximum reservoir size
	n    int64 // total items seen
	rf   ResizeFactor
	data []T // reservoir storage
}

type reservoirItemsSketchOptions struct {
	resizeFactor ResizeFactor
}

// ReservoirItemsSketchOptionFunc defines a functional option for configuring reservoirItemsSketchOptions.
type ReservoirItemsSketchOptionFunc func(reservoirItemsSketchOptions) reservoirItemsSketchOptions

// WithReservoirItemsSketchResizeFactor sets the resize factor for the internal array.
func WithReservoirItemsSketchResizeFactor(rf ResizeFactor) ReservoirItemsSketchOptionFunc {
	return func(r reservoirItemsSketchOptions) reservoirItemsSketchOptions {
		r.resizeFactor = rf
		return r
	}
}

// NewReservoirItemsSketch creates a new reservoir sketch with the given capacity k.
func NewReservoirItemsSketch[T any](
	k int, opts ...ReservoirItemsSketchOptionFunc,
) (*ReservoirItemsSketch[T], error) {
	if k < minK {
		return nil, errors.New("k must be at least 2")
	}

	options := reservoirItemsSketchOptions{
		resizeFactor: defaultResizeFactor,
	}
	for _, opt := range opts {
		options = opt(options)
	}

	ceilingLgK, _ := internal.ExactLog2(common.CeilingPowerOf2(k))
	initialLgSize := startingSubMultiple(
		ceilingLgK, int(float64(options.resizeFactor)), minLgArrItems,
	)
	return &ReservoirItemsSketch[T]{
		k:    k,
		n:    0,
		rf:   options.resizeFactor,
		data: make([]T, 0, adjustedSamplingAllocationSize(k, 1<<initialLgSize)),
	}, nil
}

// Update adds randomly whether to include an item in the sample set.
//
// If the sketch contains string values and the caller cares about
// cross-language compatibility, it is the caller's responsibility to ensure
// that the input string is encoded as valid UTF-8.
func (s *ReservoirItemsSketch[T]) Update(item T) error {
	if s.n == maxItemsSeen {
		return ErrSketchExceedsMaxCapacity
	}
	if internal.IsNil(item) {
		return nil
	}

	if s.n < int64(s.k) {
		// Initial phase: store all items until reservoir is full
		if s.n >= int64(cap(s.data)) {
			s.growReservoir()
		}
		if s.n >= int64(cap(s.data)) {
			return ErrSketchExceedsMaxCapacity
		}

		s.data = append(s.data, item)
	} else {
		// Steady state: replace with probability k/n
		j := rand.Int63n(s.n + 1)
		if j < int64(s.k) {
			s.data[j] = item
		}
	}
	s.n++

	return nil
}

func (s *ReservoirItemsSketch[T]) growReservoir() {
	adjustedSize := adjustedSamplingAllocationSize(s.k, cap(s.data)<<int(s.rf))
	s.data = slices.Grow(s.data, adjustedSize)
}

// K returns the maximum reservoir capacity.
// The current number of items in the sketch may be lower.
func (s *ReservoirItemsSketch[T]) K() int {
	return s.k
}

// N returns the number of items processed from the input stream
func (s *ReservoirItemsSketch[T]) N() int64 {
	return s.n
}

// NumSamples returns the number of items currently in the reservoir.
func (s *ReservoirItemsSketch[T]) NumSamples() int {
	return len(s.data)
}

// Samples returns a copy of the items in the reservoir.
func (s *ReservoirItemsSketch[T]) Samples() []T {
	result := make([]T, len(s.data))
	copy(result, s.data)
	return result
}

func (s *ReservoirItemsSketch[T]) isEmpty() bool {
	return s.n == 0
}

// Reset clears the sketch while preserving capacity k.
func (s *ReservoirItemsSketch[T]) Reset() {
	ceilingLgK, _ := internal.ExactLog2(common.CeilingPowerOf2(s.k))
	initialLgSize := startingSubMultiple(
		ceilingLgK, int(float64(s.rf)), minLgArrItems,
	)

	s.n = 0
	s.data = make([]T, 0, adjustedSamplingAllocationSize(s.k, 1<<initialLgSize))
}

func (s *ReservoirItemsSketch[T]) implicitSampleWeight() float64 {
	if s.n < int64(s.k) {
		return 1.0
	}
	return float64(s.n) / float64(s.k)
}

// Copy returns a deep copy of the sketch.
func (s *ReservoirItemsSketch[T]) Copy() *ReservoirItemsSketch[T] {
	dataCopy := make([]T, len(s.data), cap(s.data))
	copy(dataCopy, s.data)
	return &ReservoirItemsSketch[T]{
		k:    s.k,
		n:    s.n,
		rf:   s.rf,
		data: dataCopy,
	}
}

// EstimateSubsetSum computes an estimated subset sum from the entire stream for objects matching a given
// predicate. Provides a lower bound, estimate, and upper bound using a target of 2 standard deviations.
//
// NOTE: This is technically a heuristic method, and tries to err on the conservative side.
//
// predicate: A predicate to use when identifying items.
// Returns a summary object containing the estimate, upper and lower bounds, and the total sketch weight.
func (s *ReservoirItemsSketch[T]) EstimateSubsetSum(predicate func(T) bool) (SampleSubsetSummary, error) {
	if s.n == 0 {
		return SampleSubsetSummary{}, nil
	}

	numSamples := s.NumSamples()
	samplingRate := float64(numSamples) / float64(s.n)

	trueCount := 0
	for _, sample := range s.data {
		if predicate(sample) {
			trueCount++
		}
	}

	if s.n <= int64(s.k) { // exact mode.
		return SampleSubsetSummary{
			LowerBound:        float64(trueCount),
			Estimate:          float64(trueCount),
			UpperBound:        float64(trueCount),
			TotalSketchWeight: float64(numSamples),
		}, nil
	}

	lowerBoundTrueFraction, err := pseudoHypergeometricLowerBoundOnP(uint64(numSamples), uint64(trueCount), samplingRate)
	if err != nil {
		return SampleSubsetSummary{}, err
	}
	upperBoundTrueFraction, err := pseudoHypergeometricUpperBoundOnP(uint64(numSamples), uint64(trueCount), samplingRate)
	if err != nil {
		return SampleSubsetSummary{}, err
	}
	estimatedTrueFraction := (1.0 * float64(trueCount)) / float64(numSamples)
	return SampleSubsetSummary{
		LowerBound:        float64(s.n) * lowerBoundTrueFraction,
		Estimate:          float64(s.n) * estimatedTrueFraction,
		UpperBound:        float64(s.n) * upperBoundTrueFraction,
		TotalSketchWeight: float64(s.n),
	}, nil
}

// Note: the downsampling approach may appear strange but avoids several edge cases
//
//	Q1: Why not just permute samples and then take the first "newK" of them?
//	A1: We're assuming the sketch source is read-only
//	Q2: Why not copy the source sketch, permute samples, then truncate the sample array and
//	    reduce k?
//	A2: That would involve allocating a MemorySegment proportional to the old k. Even if only a
//	    temporary violation of maxK, we're avoiding violating it at all.
func (s *ReservoirItemsSketch[T]) downsampledCopy(newK int) (*ReservoirItemsSketch[T], error) {
	result, err := NewReservoirItemsSketch[T](newK, WithReservoirItemsSketchResizeFactor(s.rf))
	if err != nil {
		return nil, err
	}

	for _, item := range s.Samples() {
		if err := result.Update(item); err != nil {
			return nil, err
		}
	}

	// Adjust N to preserve correct implicit weights
	if result.n < s.n {
		if err := result.forceIncrementItemsSeen(s.n - result.n); err != nil {
			return nil, err
		}
	}

	return result, nil
}

// valueAtPosition returns the item at the given position.
func (s *ReservoirItemsSketch[T]) valueAtPosition(pos int) (T, error) {
	if s.n == 0 {
		var zeroValue T
		return zeroValue, errors.New("sketch is empty")
	}

	if pos < 0 || pos >= s.NumSamples() {
		var zeroValue T
		return zeroValue, fmt.Errorf("position out of range. size: %d, pos: %d", s.NumSamples(), pos)
	}

	return s.data[pos], nil
}

// insertValueAtPosition replaces the item at the given position.
func (s *ReservoirItemsSketch[T]) insertValueAtPosition(item T, pos int) error {
	if pos < 0 || pos >= s.NumSamples() {
		return fmt.Errorf("position out of range. size: %d, pos: %d", s.NumSamples(), pos)
	}

	s.data[pos] = item

	return nil
}

// forceIncrementItemsSeen adds delta to the items seen count.
func (s *ReservoirItemsSketch[T]) forceIncrementItemsSeen(delta int64) error {
	s.n += delta

	if s.n > maxItemsSeen {
		return fmt.Errorf("n (%d) exceeds maxItemsSeen (%d)", s.n, maxItemsSeen)
	}
	return nil
}

// Serialization constants
const (
	preambleIntsEmpty                 = 1
	reservoirItemsSketchSerialVersion = 2
	flagEmpty                         = 0x04
	resizeFactorMask                  = 0xC0
)

func resizeFactorBitsFor(rf ResizeFactor) (byte, error) {
	switch rf {
	case ResizeX1:
		return 0x00, nil
	case ResizeX2:
		return 0x40, nil
	case ResizeX4:
		return 0x80, nil
	case ResizeX8:
		return 0xC0, nil
	default:
		return 0, errors.New("unsupported resize factor")
	}
}

func resizeFactorFromHeaderByte(b byte) (ResizeFactor, error) {
	switch ((b & resizeFactorMask) >> 6) & 0x3 {
	case 0:
		return ResizeX1, nil
	case 1:
		return ResizeX2, nil
	case 2:
		return ResizeX4, nil
	case 3:
		return ResizeX8, nil
	default:
		return 0, errors.New("unsupported resize factor bits")
	}
}

// ToSlice serializes the sketch to a byte slice.
//
// If the sketch contains string values and the caller cares about
// cross-language compatibility, it is the caller's responsibility to ensure
// that the serialized string data is encoded as valid UTF-8.
func (s *ReservoirItemsSketch[T]) ToSlice(serde common.ItemSketchSerde[T]) ([]byte, error) {
	rfBits, err := resizeFactorBitsFor(s.rf)
	if err != nil {
		return nil, err
	}

	if s.isEmpty() {
		buf := make([]byte, 8)
		buf[0] = rfBits | preambleIntsEmpty
		buf[1] = reservoirItemsSketchSerialVersion
		buf[2] = byte(internal.FamilyEnum.ReservoirItems.Id)
		buf[3] = flagEmpty
		binary.LittleEndian.PutUint32(buf[4:], uint32(s.k))
		return buf, nil
	}

	itemsBytes := serde.SerializeManyToSlice(s.data)

	preLongs := internal.FamilyEnum.ReservoirItems.MaxPreLongs
	preBytes := preLongs * 8
	buf := make([]byte, preBytes+len(itemsBytes))

	buf[0] = rfBits | byte(preLongs)
	buf[1] = reservoirItemsSketchSerialVersion
	buf[2] = byte(internal.FamilyEnum.ReservoirItems.Id)
	buf[3] = 0
	binary.LittleEndian.PutUint32(buf[4:], uint32(s.k))
	binary.LittleEndian.PutUint64(buf[8:], uint64(s.n))

	copy(buf[preBytes:], itemsBytes)

	return buf, nil
}

// String returns human-readable summary of the sketch, without items.
func (s *ReservoirItemsSketch[T]) String() string {
	var sb strings.Builder
	sb.WriteString("\n")
	sb.WriteString("### ")
	sb.WriteString("ReservoirItemsSketch")
	sb.WriteString(" SUMMARY: \n")
	sb.WriteString("   k            : ")
	fmt.Fprintf(&sb, "%d", s.k)
	sb.WriteString("\n")
	sb.WriteString("   n            : ")
	fmt.Fprintf(&sb, "%d", s.n)
	sb.WriteString("\n")
	sb.WriteString("   Current size : ")
	fmt.Fprintf(&sb, "%d", cap(s.data))
	sb.WriteString("\n")
	sb.WriteString("   Resize factor: ")
	fmt.Fprintf(&sb, "%d", s.rf)
	sb.WriteString("\n")
	sb.WriteString("### END SKETCH SUMMARY\n")

	return sb.String()
}

// NewReservoirItemsSketchFromSlice deserializes a sketch from a byte slice.
//
// If the sketch contains string values and the caller cares about
// cross-language compatibility, it is the caller's responsibility to ensure
// that the serialized string data is encoded as valid UTF-8.
func NewReservoirItemsSketchFromSlice[T any](data []byte, serde common.ItemSketchSerde[T]) (*ReservoirItemsSketch[T], error) {
	if len(data) < 8 {
		return nil, errors.New("data too short")
	}

	preambleLong := int(data[0] & 0x3F)
	rf, err := resizeFactorFromHeaderByte(data[0])
	if err != nil {
		return nil, err
	}
	if preambleLong != preambleIntsEmpty && preambleLong != internal.FamilyEnum.ReservoirItems.MaxPreLongs {
		return nil, fmt.Errorf("possible corruption: Non-empty sketch with only %d preamble ints", preambleIntsEmpty)
	}

	ver := data[1]

	family := data[2]
	if family != byte(internal.FamilyEnum.ReservoirItems.Id) {
		return nil, errors.New("wrong sketch family")
	}

	flags := data[3]
	isEmpty := (flags & flagEmpty) != 0

	k := int(binary.LittleEndian.Uint32(data[4:]))

	if ver != reservoirItemsSketchSerialVersion {
		if ver == 1 {
			encK := binary.LittleEndian.Uint16(data[4:])
			decodedK, err := decodeReservoirSize(encK)
			if err != nil {
				return nil, err
			}
			k = decodedK
		} else {
			return nil, errors.New("unsupported serialization version")
		}
	}

	if isEmpty {
		return NewReservoirItemsSketch[T](k, WithReservoirItemsSketchResizeFactor(rf))
	}

	if preambleLong == preambleIntsEmpty {
		return nil, fmt.Errorf("possible corruption: Non-empty sketch with only %d preamble ints", preambleIntsEmpty)
	}

	preambleLongBytes := internal.FamilyEnum.ReservoirItems.MaxPreLongs * 8
	if len(data) < preambleLongBytes {
		return nil, errors.New("data too short for non-empty sketch")
	}
	n := int(binary.LittleEndian.Uint64(data[8:]))

	capacity := k
	if n < k {
		ceilingLgK, _ := internal.ExactLog2(common.CeilingPowerOf2(k))
		minLgSize, _ := internal.ExactLog2(common.CeilingPowerOf2(n))
		initialLgSize := startingSubMultiple(ceilingLgK, int(rf), max(minLgSize, minLgArrItems))
		capacity = adjustedSamplingAllocationSize(k, 1<<initialLgSize)
	}

	numSamples := min(n, k)
	items, err := serde.DeserializeManyFromSlice(data, preambleLongBytes, numSamples)
	if err != nil {
		return nil, err
	}

	sketch, err := newReservoirItemsSketchFromStates(items, int64(n), rf, k)
	if err != nil {
		return nil, err
	}

	sketch.data = slices.Grow(sketch.data, capacity)

	return &ReservoirItemsSketch[T]{
		k:    k,
		n:    int64(n),
		rf:   rf,
		data: items,
	}, nil
}

func newReservoirItemsSketchFromStates[T any](
	items []T, n int64, rf ResizeFactor, k int,
) (*ReservoirItemsSketch[T], error) {
	if k < 2 {
		return nil, errors.New("k must be at least 2")
	}
	if k < len(items) {
		return nil, fmt.Errorf("k must be at least as large as the number of items, got %d < %d", k, len(items))
	}
	if (n >= int64(k) && len(items) < k) || (n < int64(k) && int64(len(items)) < n) {
		return nil, fmt.Errorf("sketch with too few items. items seen: %d, max size: %d, current items count: %d", n, k, len(items))
	}

	return &ReservoirItemsSketch[T]{
		k:    k,
		n:    n,
		rf:   rf,
		data: items,
	}, nil
}
