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

package tuple

import (
	"encoding/binary"
	"io"

	"github.com/apache/datasketches-go/internal"
	"github.com/apache/datasketches-go/theta"
)

// ArrayOfNumbersSketchDecoder decodes a compact ArrayOfNumbersSketch from the given reader.
type ArrayOfNumbersSketchDecoder[V Number] struct {
	seed uint64
	read func(r io.Reader, numberOfValuesInSummary uint8) (*ArrayOfNumbersSummary[V], error)
}

// NewArrayOfNumbersSketchDecoderDecoder creates a new decoder.
func NewArrayOfNumbersSketchDecoderDecoder[V Number](seed uint64) ArrayOfNumbersSketchDecoder[V] {
	return ArrayOfNumbersSketchDecoder[V]{
		seed: seed,
		read: func(r io.Reader, numberOfValuesInSummary uint8) (*ArrayOfNumbersSummary[V], error) {
			values := make([]V, 0, numberOfValuesInSummary)
			for i := 0; i < int(numberOfValuesInSummary); i++ {
				var value V
				if err := binary.Read(r, binary.LittleEndian, &value); err != nil {
					return nil, err
				}

				values = append(values, value)
			}

			return newArrayOfNumbersSummaryFromValues[V](values, numberOfValuesInSummary), nil
		},
	}
}

// Decode decodes a compact sketch from the given reader.
func (dec *ArrayOfNumbersSketchDecoder[V]) Decode(r io.Reader) (*ArrayOfNumbersCompactSketch[V], error) {
	var preambleLongs uint8
	if err := binary.Read(r, binary.LittleEndian, &preambleLongs); err != nil {
		return nil, err
	}

	var serialVersion uint8
	if err := binary.Read(r, binary.LittleEndian, &serialVersion); err != nil {
		return nil, err
	}

	var family uint8
	if err := binary.Read(r, binary.LittleEndian, &family); err != nil {
		return nil, err
	}

	var sketchType uint8
	if err := binary.Read(r, binary.LittleEndian, &sketchType); err != nil {
		return nil, err
	}

	var flags uint8
	if err := binary.Read(r, binary.LittleEndian, &flags); err != nil {
		return nil, err
	}

	var numberOfValuesInSummary uint8
	if err := binary.Read(r, binary.LittleEndian, &numberOfValuesInSummary); err != nil {
		return nil, err
	}

	var seedHash uint16
	if err := binary.Read(r, binary.LittleEndian, &seedHash); err != nil {
		return nil, err
	}

	hasEntries := (flags & (1 << arrayOfNumbersSketchFlagHasEntries)) != 0
	if err := validateArrayOfNumbersCompactSketchHeader(
		serialVersion, family, sketchType, seedHash, hasEntries, dec.seed,
	); err != nil {
		return nil, err
	}

	var thetaVal uint64
	if err := binary.Read(r, binary.LittleEndian, &thetaVal); err != nil {
		return nil, err
	}

	var entries []entry[*ArrayOfNumbersSummary[V]]
	if hasEntries {
		var numEntries uint32
		if err := binary.Read(r, binary.LittleEndian, &numEntries); err != nil {
			return nil, err
		}

		var unused uint32
		if err := binary.Read(r, binary.LittleEndian, &unused); err != nil {
			return nil, err
		}

		// numEntries is untrusted, so grow as hashes are read.
		hashes := []uint64{}
		var hashBuf [8]byte
		for i := uint32(0); i < numEntries; i++ {
			if _, err := io.ReadFull(r, hashBuf[:]); err != nil {
				return nil, err
			}

			hashes = append(hashes, binary.LittleEndian.Uint64(hashBuf[:]))
		}

		entries = make([]entry[*ArrayOfNumbersSummary[V]], 0, numEntries)
		for i := uint32(0); i < numEntries; i++ {
			summary, err := dec.read(r, numberOfValuesInSummary)
			if err != nil {
				return nil, err
			}

			entries = append(entries, entry[*ArrayOfNumbersSummary[V]]{
				Hash:    hashes[i],
				Summary: summary,
			})
		}
	}

	isEmpty := (flags & (1 << arrayOfNumbersSketchFlagIsEmpty)) != 0
	isOrdered := (flags & (1 << arrayOfNumbersSketchFlagIsOrdered)) != 0

	return newArrayOfNumbersCompactSketch[V](
		isEmpty, isOrdered, seedHash, thetaVal, entries, numberOfValuesInSummary,
	), nil
}

func validateArrayOfNumbersCompactSketchHeader(
	serialVersion, family, sketchType uint8, seedHash uint16, hasEntries bool, seed uint64,
) error {
	if err := theta.CheckSerialVersionEqual(serialVersion, ArrayOfNumbersSketchSerialVersion); err != nil {
		return err
	}

	if err := theta.CheckSketchFamilyEqual(family, uint8(internal.FamilyEnum.Tuple.Id)); err != nil {
		return err
	}

	if err := theta.CheckSketchTypeEqual(sketchType, uint8(SketchTypeArrayOfNumbers)); err != nil {
		return err
	}

	if !hasEntries {
		return nil
	}
	expectedSeedHash, err := internal.ComputeSeedHash(int64(seed))
	if err != nil {
		return err
	}
	return theta.CheckSeedHashEqual(seedHash, uint16(expectedSeedHash))
}

// DecodeArrayOfNumbersCompactSketch reconstructs an ArrayOfNumbersCompactSketch from a byte slice using a specified seed.
func DecodeArrayOfNumbersCompactSketch[V Number](b []byte, seed uint64) (*ArrayOfNumbersCompactSketch[V], error) {
	if err := validateMemorySize(b, 8); err != nil {
		return nil, err
	}
	serialVersion, family, sketchType, flags, numberOfValuesInSummary := b[1], b[2], b[3], b[4], b[5]
	seedHash := binary.LittleEndian.Uint16(b[6:])

	hasEntries := (flags & (1 << arrayOfNumbersSketchFlagHasEntries)) != 0
	if err := validateArrayOfNumbersCompactSketchHeader(
		serialVersion, family, sketchType, seedHash, hasEntries, seed,
	); err != nil {
		return nil, err
	}

	if err := validateMemorySize(b, 16); err != nil {
		return nil, err
	}
	thetaVal := binary.LittleEndian.Uint64(b[8:])

	var entries []entry[*ArrayOfNumbersSummary[V]]
	if hasEntries {
		var err error
		entries, err = decodeArrayOfNumbersEntriesFromBytes[V](b, numberOfValuesInSummary)
		if err != nil {
			return nil, err
		}
	}

	isEmpty := (flags & (1 << arrayOfNumbersSketchFlagIsEmpty)) != 0
	isOrdered := (flags & (1 << arrayOfNumbersSketchFlagIsOrdered)) != 0

	return newArrayOfNumbersCompactSketch[V](
		isEmpty, isOrdered, seedHash, thetaVal, entries, numberOfValuesInSummary,
	), nil
}

func decodeArrayOfNumbersEntriesFromBytes[V Number](
	b []byte, numberOfValuesInSummary uint8,
) ([]entry[*ArrayOfNumbersSummary[V]], error) {
	if err := validateMemorySize(b, 24); err != nil {
		return nil, err
	}
	numEntries := binary.LittleEndian.Uint32(b[16:])

	var zero V
	summarySize := int(numberOfValuesInSummary) * binary.Size(zero)
	if err := validateMemorySize(b, 24+uint64(numEntries)*uint64(8+summarySize)); err != nil {
		return nil, err
	}

	hashes := b[24:]
	summaries := hashes[int(numEntries)*8:]
	entries := make([]entry[*ArrayOfNumbersSummary[V]], numEntries)
	for i := range entries {
		values := make([]V, numberOfValuesInSummary)
		summary := summaries[i*summarySize : (i+1)*summarySize]
		if _, err := binary.Decode(summary, binary.LittleEndian, values); err != nil {
			return nil, err
		}

		entries[i] = entry[*ArrayOfNumbersSummary[V]]{
			Hash:    binary.LittleEndian.Uint64(hashes[i*8:]),
			Summary: newArrayOfNumbersSummaryFromValues[V](values, numberOfValuesInSummary),
		}
	}
	return entries, nil
}
