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
	"fmt"
	"os"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/apache/datasketches-go/internal"
	"github.com/apache/datasketches-go/internal/testutil"
)

const (
	v2CaseNumHashes  = 3
	v2CaseNumBuckets = 1000
)

type v2Case struct {
	name string
	seed int64
	n    int
}

var v2Cases = []v2Case{
	{"n0", 9001, 0},
	{"n1", 9001, 1},
	{"n10", 9001, 10},
	{"n100", 9001, 100},
	{"n1000", 9001, 1000},
	{"n10000", 9001, 10000},
	{"seed42_n1000", 42, 1000},
}

func (c v2Case) fileName(dir, language string) string {
	return fmt.Sprintf("%s/count_min_v2_%s_%s.sk", dir, c.name, language)
}

func (c v2Case) build(t *testing.T) *CountMinSketch {
	t.Helper()
	sketch, err := NewCountMinSketch(v2CaseNumHashes, v2CaseNumBuckets, c.seed)
	if err != nil {
		t.Fatal(err)
	}
	for i := range c.n {
		if err := sketch.UpdateUint64(uint64(i), int64(i)+1); err != nil {
			t.Fatal(err)
		}
		if err := sketch.UpdateString(strconv.Itoa(i), 1); err != nil {
			t.Fatal(err)
		}
	}
	return sketch
}

func TestGenerateGoSnapshots(t *testing.T) {
	if len(os.Getenv(internal.DSketchTestGenerateGo)) == 0 {
		t.Skipf("%s not set", internal.DSketchTestGenerateGo)
	}

	err := os.MkdirAll(internal.GoPath, os.ModePerm)
	if !assert.NoError(t, err) {
		return
	}
	for _, c := range v2Cases {
		t.Run(c.name, func(t *testing.T) {
			var buf bytes.Buffer
			if !assert.NoError(t, c.build(t).Serialize(&buf)) {
				return
			}
			assert.NoError(t, os.WriteFile(c.fileName(internal.GoPath, "go"), buf.Bytes(), 0644))
		})
	}
}

func TestJavaCompat(t *testing.T) {
	checkV2Snapshots(t, internal.JavaPath, "java")
}

func TestCPPCompat(t *testing.T) {
	checkV2Snapshots(t, internal.CppPath, "cpp")

	t.Run("seed mismatch", func(t *testing.T) {
		b := testutil.ReadSnapshot(t, v2Cases[4].fileName(internal.CppPath, "cpp"))
		_, err := NewCountMinSketchFromSlice(b, v2Cases[4].seed+1)
		assert.Error(t, err)
	})
}

// checkV2Snapshots runs the checks in section 8.2 of the spec on another language's files.
func checkV2Snapshots(t *testing.T, dir, language string) {
	for _, c := range v2Cases {
		t.Run(c.name, func(t *testing.T) {
			b := testutil.ReadSnapshot(t, c.fileName(dir, language))

			sketch, err := NewCountMinSketchFromSlice(b, c.seed)
			if !assert.NoError(t, err) {
				return
			}
			assert.Equal(t, uint8(SerialVersion2), sketch.serialVersion)
			assert.Equal(t, uint8(v2CaseNumHashes), sketch.GetNumHashes())
			assert.Equal(t, int32(v2CaseNumBuckets), sketch.GetNumBuckets())
			assert.Equal(t, c.n == 0, sketch.isEmpty())
			n := int64(c.n)
			assert.Equal(t, n*(n+1)/2+n, sketch.GetTotalWeight())
			for i := range c.n {
				item := uint64(i)
				s := []byte(strconv.Itoa(i))
				assert.GreaterOrEqual(t, sketch.GetEstimateUint64(item), int64(i)+1, "integer %d", i)
				assert.LessOrEqual(t, sketch.GetEstimateUint64(item), sketch.GetUpperBoundUint64(item), "integer %d", i)
				assert.GreaterOrEqual(t, sketch.GetEstimate(s), int64(1), "string %s", s)
				assert.LessOrEqual(t, sketch.GetEstimate(s), sketch.GetUpperBound(s), "string %s", s)
			}

			// Version 2 is deterministic, so the file must equal the image Go builds for the same case.
			var buf bytes.Buffer
			if !assert.NoError(t, c.build(t).Serialize(&buf)) {
				return
			}
			assert.Equal(t, buf.Bytes(), b)
		})
	}
}
