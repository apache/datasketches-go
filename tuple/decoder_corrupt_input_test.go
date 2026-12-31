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
	"bytes"
	"encoding/binary"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/datasketches-go/theta"
)

// The decoders must not preallocate based on the entry count claimed by the
// input: a small corrupt input claiming billions of entries used to force a
// huge allocation (fatal out of memory) instead of returning an error.
func TestDecodeArrayOfNumbersCorruptNumEntries(t *testing.T) {
	sketch, err := NewArrayOfNumbersUpdateSketch[float64](3)
	require.NoError(t, err)
	for i := 0; i < 10; i++ {
		require.NoError(t, sketch.UpdateInt64(int64(i), []float64{1, 2, 3}))
	}
	compact, err := sketch.Compact(true)
	require.NoError(t, err)

	var buf bytes.Buffer
	encoder := NewArrayOfNumbersSketchEncoder[float64](&buf)
	require.NoError(t, encoder.Encode(compact))

	data := buf.Bytes()
	// numEntries is the uint32 at offset 16 (8-byte preamble + 8-byte theta).
	require.Equal(t, uint32(10), binary.LittleEndian.Uint32(data[16:]))
	binary.LittleEndian.PutUint32(data[16:], 0xffffffff)

	_, err = DecodeArrayOfNumbersCompactSketch[float64](data, theta.DefaultSeed)
	assert.Error(t, err)
}

func TestDecodeCorruptNumEntries(t *testing.T) {
	sketch, err := NewUpdateSketch[*ArrayOfStringsSummary, []string](NewArrayOfStringsSummaryFunc)
	require.NoError(t, err)
	for i := 0; i < 10; i++ {
		s := strconv.Itoa(i)
		require.NoError(t, sketch.UpdateUint64(GenerateHashKeyFromStrings([]string{s}), []string{"value" + s}))
	}
	compact, err := sketch.Compact(false)
	require.NoError(t, err)

	var buf bytes.Buffer
	encoder := NewEncoder[*ArrayOfStringsSummary](&buf, ArrayOfStringsSummaryWriter)
	require.NoError(t, encoder.Encode(compact))

	data := buf.Bytes()
	// numEntries is the uint32 at offset 8, right after the preamble.
	require.Equal(t, uint32(10), binary.LittleEndian.Uint32(data[8:]))
	binary.LittleEndian.PutUint32(data[8:], 0xffffffff)

	_, err = Decode[*ArrayOfStringsSummary](data, theta.DefaultSeed, ArrayOfStringsSummaryReader)
	assert.Error(t, err)
}

func TestArrayOfStringsSummaryReaderCorruptLength(t *testing.T) {
	var buf bytes.Buffer
	summary := &ArrayOfStringsSummary{values: []string{"hello"}}
	require.NoError(t, ArrayOfStringsSummaryWriter(&buf, summary))

	data := buf.Bytes()
	// Layout: totalBytes (4) + numNodes (1) + length (4) + bytes.
	require.Equal(t, uint32(5), binary.LittleEndian.Uint32(data[5:]))
	binary.LittleEndian.PutUint32(data[5:], 0xffffffff)

	_, err := ArrayOfStringsSummaryReader(bytes.NewReader(data))
	assert.Error(t, err)
}
