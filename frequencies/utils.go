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

package frequencies

import (
	"fmt"
	"math"
	"math/rand"
	"reflect"
	"strconv"
	"unsafe"

	"github.com/apache/datasketches-go/internal"
)

const (
	// _LG_MIN_MAP_SIZE constant controle the size of the initial data structure for the
	// frequencies sketches and its value is somewhat arbitrary.
	_LG_MIN_MAP_SIZE = 3
	// _SAMPLE_SIZE constant is large enough so that computing the median of SAMPLE_SIZE
	// randomly selected entries from a list of numbers and outputting
	// the empirical median will give a constant-factor approximation to the
	// true median with high probability.
	_SAMPLE_SIZE = 1024
)

type errorType struct {
	id   int
	Name string
}

type errorTypes struct {
	NoFalsePositives errorType
	NoFalseNegatives errorType
}

var ErrorTypeEnum = &errorTypes{
	NoFalsePositives: errorType{
		id:   1,
		Name: "NO_FALSE_POSITIVES",
	},
	NoFalseNegatives: errorType{
		id:   2,
		Name: "NO_FALSE_NEGATIVES",
	},
}

// hashFn returns an index into the hashFn table.
// This hashFn function is taken from the internals of Austin Appleby's MurmurHash3 algorithm.
// It is also used by the Trove for Java libraries.
func hashFn(okey int64) int64 {
	key := uint64(okey)
	key ^= key >> 33
	key *= 0xff51afd7ed558ccd
	key ^= key >> 33
	key *= 0xc4ceb9fe1a85ec53
	key ^= key >> 33
	return int64(key)
}

// checkStreamWeight checks the stream weight read from the serialized image of a
// non-empty sketch, which must be positive.
func checkStreamWeight(streamWeight int64) error {
	if streamWeight <= 0 {
		return fmt.Errorf("possible corruption: stream weight of a non-empty sketch must be positive: %d", streamWeight)
	}
	return nil
}

func randomGeometricDist(prob float64) int64 {
	if prob <= 0.0 || prob >= 1.0 {
		panic("prob must be in (0, 1)")
	}
	return int64(1 + math.Log(rand.Float64())/math.Log(1.0-prob))
}

// fastItemIsNil mirrors internal.IsNil without reflection for common non-nillable built-in
// key types. Only nillable kinds (pointers, interfaces, slices, maps, chans, funcs) and
// unusual user-defined types fall back to the shared implementation.
func fastItemIsNil[C comparable](item C) bool {
	switch any(item).(type) {
	case string, bool,
		int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64, uintptr,
		float32, float64, complex64, complex128:
		return false
	default:
		return internal.IsNil(item)
	}
}

const twoDigitTable = "00010203040506070809101112131415161718192021222324252627282930313233343536373839404142434445464748495051525354555657585960616263646566676869707172737475767778798081828384858687888990919293949596979899"

// appendUintTo appends the base-10 representation of u using two-digit table lookup.
func appendUintTo(dst []byte, u uint64) []byte {
	if u < 100 {
		if u < 10 {
			return append(dst, byte('0'+u))
		}
		i := u * 2
		return append(dst, twoDigitTable[i], twoDigitTable[i+1])
	}
	if u < 100000 {
		if u < 1000 {
			q := u / 100
			r := (u - q*100) * 2
			return append(dst, byte('0'+q), twoDigitTable[r], twoDigitTable[r+1])
		}
		if u < 10000 {
			q := u / 100
			r := (u - q*100) * 2
			return append(dst, twoDigitTable[q*2], twoDigitTable[q*2+1], twoDigitTable[r], twoDigitTable[r+1])
		}
		hi := u / 10000
		rem := u - hi*10000
		q := rem / 100
		r := (rem - q*100) * 2
		return append(dst, byte('0'+hi), twoDigitTable[q*2], twoDigitTable[q*2+1], twoDigitTable[r], twoDigitTable[r+1])
	}
	var tmp [20]byte
	i := len(tmp)
	for u >= 100 {
		q := u / 100
		r := (u - q*100) * 2
		i -= 2
		tmp[i] = twoDigitTable[r]
		tmp[i+1] = twoDigitTable[r+1]
		u = q
	}
	if u >= 10 {
		i -= 2
		r := u * 2
		tmp[i] = twoDigitTable[r]
		tmp[i+1] = twoDigitTable[r+1]
	} else {
		i--
		tmp[i] = byte('0' + u)
	}
	return append(dst, tmp[i:]...)
}

// appendIntTo appends the base-10 representation of v without fmt overhead.
func appendIntTo(dst []byte, v int64) []byte {
	if v >= 0 {
		return appendUintTo(dst, uint64(v))
	}
	return strconv.AppendInt(dst, v, 10)
}

// appendIntFast is the small, inlineable fast path for counters and ids below 10000;
// larger and negative values delegate to appendIntTo.
func appendIntFast(dst []byte, v int64) []byte {
	if v >= 0 && v < 10000 {
		if v < 100 {
			if v < 10 {
				return append(dst, byte('0'+v))
			}
			i := uint64(v) * 2
			return append(dst, twoDigitTable[i], twoDigitTable[i+1])
		}
		hi := uint64(v) / 100
		lo := (uint64(v) - hi*100) * 2
		if hi < 10 {
			return append(dst, byte('0'+hi), twoDigitTable[lo], twoDigitTable[lo+1])
		}
		return append(dst, twoDigitTable[hi*2], twoDigitTable[hi*2+1], twoDigitTable[lo], twoDigitTable[lo+1])
	}
	return appendIntTo(dst, v)
}

const spacePad = "                                                                "

// appendPadIntTo appends v right-aligned in a field of at least width bytes, matching
// fmt's "%<width>d" formatting for integers.
func appendPadIntTo(dst []byte, v int64, width int) []byte {
	var tmp [24]byte
	b := appendIntFast(tmp[:0], v)
	pad := width - len(b)
	if pad <= 0 {
		return append(dst, b...)
	}
	start := len(dst)
	dst = append(dst, spacePad[:width]...)
	j := start + pad
	for _, c := range b {
		dst[j] = c
		j++
	}
	return dst
}

// appendItemTo appends the fmt "%v" representation of item. Common built-in key types
// are formatted directly; other types use fmt to preserve exact formatting.
func appendItemTo[C comparable](dst []byte, item C) []byte {
	switch v := any(item).(type) {
	case string:
		return append(dst, v...)
	case bool:
		if v {
			return append(dst, "true"...)
		}
		return append(dst, "false"...)
	case int:
		return appendIntTo(dst, int64(v))
	case int8:
		return appendIntTo(dst, int64(v))
	case int16:
		return appendIntTo(dst, int64(v))
	case int32:
		return appendIntTo(dst, int64(v))
	case int64:
		return appendIntTo(dst, v)
	case uint:
		return appendUintTo(dst, uint64(v))
	case uint8:
		return appendUintTo(dst, uint64(v))
	case uint16:
		return appendUintTo(dst, uint64(v))
	case uint32:
		return appendUintTo(dst, uint64(v))
	case uint64:
		return appendUintTo(dst, v)
	case uintptr:
		return appendUintTo(dst, uint64(v))
	default:
		return fmt.Appendf(dst, "%v", item)
	}
}

// bytesToString converts an owned, never-mutated byte buffer to a string without copying.
func bytesToString(buf []byte) string {
	return unsafe.String(unsafe.SliceData(buf), len(buf))
}

// parseUintFast scans a non-negative base-10 token in s[pos:end] up to the next comma or
// end. It returns the value and the position of the comma (or end). ok is false for empty,
// signed, non-digit, or overflowing tokens so callers can fall back to strconv.
func parseUintFast(s string, pos, end int) (uint64, int, bool) {
	start := pos
	var v uint64
	for pos < end {
		c := s[pos]
		if c == ',' {
			break
		}
		if c < '0' || c > '9' {
			return 0, pos, false
		}
		if v > (^uint64(0)-9)/10 {
			return 0, pos, false
		}
		v = v*10 + uint64(c-'0')
		pos++
	}
	if pos == start {
		return 0, pos, false
	}
	return v, pos, true
}

// keysAreReflexive reports whether every key of slice element type C satisfies
// k == k. NaN floats/complex values and structs or interfaces holding them do not.
// When keys are not guaranteed reflexive, callers must mirror the legacy lookup path,
// which cannot find a non-reflexive key in the table (it probes past it to an empty
// slot and returns zero counts).
func keysAreReflexive[C comparable](keys []C) bool {
	if len(keys) == 0 {
		return true
	}
	switch any(keys).(type) {
	case []string, []bool,
		[]int, []int8, []int16, []int32, []int64,
		[]uint, []uint8, []uint16, []uint32, []uint64, []uintptr:
		return true
	case []float32, []float64, []complex64, []complex128:
		return false
	}
	t := reflect.TypeOf(keys).Elem()
	switch t.Kind() {
	case reflect.Bool,
		reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
		reflect.String, reflect.Chan, reflect.Ptr, reflect.UnsafePointer:
		return true
	}
	return false
}

// freqCandidate is a candidate frequent-item row collected during a sequential table scan.
type freqCandidate struct {
	rank uint64
	slot int32
	val  int64
}

// iteratorStrideAndInverse returns the golden-ratio iterator stride for a table of n slots and its
// multiplicative inverse modulo n (n is a power of two), so the iterator position of any
// slot can be computed directly as (slot * inv) & (n - 1).
func iteratorStrideAndInverse(n int) (stride int, inv int) {
	stride = int(uint64(float64(n)*internal.InverseGolden) | 1)
	s := uint64(stride)
	x := s
	x *= 2 - s*x
	x *= 2 - s*x
	x *= 2 - s*x
	x *= 2 - s*x
	x *= 2 - s*x
	x *= 2 - s*x
	return stride, int(x & uint64(n-1))
}
