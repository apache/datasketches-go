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
	"errors"
	"fmt"
	"math"

	"github.com/apache/datasketches-go/internal"
)

// SuggestNumBuckets returns the number of buckets needed for the given relative error, and at least the 3 buckets that
// NewCountMinSketch requires. It returns an error if relativeError is not greater than 0, or is so small that no sketch
// could hold the buckets it needs.
func SuggestNumBuckets(relativeError float64) (int32, error) {
	if math.IsNaN(relativeError) || relativeError <= 0 {
		return 0, errors.New("relative error must be greater than 0.0")
	}
	numBuckets := max(minNumBuckets, math.Ceil(math.Exp(1.0)/relativeError))
	if numBuckets >= maxNumElements {
		return 0, fmt.Errorf("relative error is too small, it needs a sketch that exceeds 2^30 elements: %g", relativeError)
	}
	return int32(numBuckets), nil
}

// SuggestNumHashes returns the number of hashes needed for the given confidence, from 1 to 127. It returns an error if
// confidence is not between 0 and 1.0 (inclusive).
func SuggestNumHashes(confidence float64) (uint8, error) {
	if math.IsNaN(confidence) || confidence < 0 || confidence > 1.0 {
		return 0, errors.New("confidence must be between 0 and 1.0 (inclusive)")
	}
	return uint8(max(1.0, min(math.Ceil(math.Log(1.0/(1.0-confidence))), maxNumHashes))), nil
}

func checkHeaderValidity(preambleLongs, serVer, familyID byte) error {
	if preambleLongs != PreambleLongsShort {
		return fmt.Errorf("possible corruption: preamble longs must be %d: %d", PreambleLongsShort, preambleLongs)
	}
	if serVer != SerialVersion1 && serVer != SerialVersion2 {
		return fmt.Errorf("possible corruption: serial version must be %d: %d", SerialVersion1, serVer)
	}
	if int(familyID) != internal.FamilyEnum.CountMinSketch.Id {
		return fmt.Errorf("possible corruption: family ID must be %d: %d", internal.FamilyEnum.CountMinSketch.Id, familyID)
	}
	return nil
}

const (
	PreambleLongsShort = 2
	SerialVersion1     = 1
	SerialVersion2     = 2
	Null8              = 0
	Null32             = 0
	IsEmpty            = 0
)

// maxNumHashes limits version 2 sketches
const maxNumHashes = 127

// minNumBuckets is the smallest number of buckets that keeps the relative error below 1.0
const minNumBuckets = 3

// maxNumElements is the exclusive limit on numBuckets * numHashes
const maxNumElements = 1 << 30
