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

package hll

import (
	"encoding/binary"
	"fmt"
	"math"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestMisc(t *testing.T) {
	hll, err := NewHllSketch(10, TgtHllTypeHll4)
	assert.NoError(t, err)
	err = hll.Reset()
	assert.NoError(t, err)
	assert.Equal(t, serVer, hll.GetSerializationVersion())
}

func TestUpdateTypes(t *testing.T) {
	checkUpdateType(t, TgtHllTypeHll4)
	checkUpdateType(t, TgtHllTypeHll6)
	checkUpdateType(t, TgtHllTypeHll8)
}

func checkUpdateType(t *testing.T, tgtHllType TgtHllType) {
	hll, err := NewHllSketch(11, tgtHllType)
	assert.NoError(t, err)

	assert.NoError(t, hll.UpdateSlice(nil))
	assert.NoError(t, hll.UpdateSlice(make([]byte, 0)))
	assert.NoError(t, hll.UpdateSlice([]byte{1, 2, 3}))
	assert.NoError(t, hll.UpdateString(""))
	assert.NoError(t, hll.UpdateString("abc"))

	assert.NoError(t, hll.UpdateInt64(0))
	assert.NoError(t, hll.UpdateInt64(1))
	assert.NoError(t, hll.UpdateInt64(-1))

	assert.NoError(t, hll.UpdateUInt64(0))
	assert.NoError(t, hll.UpdateUInt64(1))
}

func TestSerializationBytes(t *testing.T) {
	type sized interface {
		GetCompactSerializationBytes() int
		GetUpdatableSerializationBytes() int
		ToCompactSlice() ([]byte, error)
		ToUpdatableSlice() ([]byte, error)
	}
	check := func(t *testing.T, sk sized, maxBytes int) {
		compact, err := sk.ToCompactSlice()
		assert.NoError(t, err)
		assert.Equal(t, len(compact), sk.GetCompactSerializationBytes())

		updatable, err := sk.ToUpdatableSlice()
		assert.NoError(t, err)
		assert.Equal(t, len(updatable), sk.GetUpdatableSerializationBytes())
		assert.LessOrEqual(t, len(updatable), maxBytes)
	}

	// lgK 4 has no SET mode. At lgK 12, 100000 items leave an aux entry in the HLL_4 sketch.
	for _, lgK := range []int{4, 12} {
		maxUnionBytes, err := GetMaxUpdatableSerializationBytes(lgK, TgtHllTypeHll8)
		assert.NoError(t, err)
		for _, tgtHllType := range []TgtHllType{TgtHllTypeHll4, TgtHllTypeHll6, TgtHllTypeHll8} {
			maxBytes, err := GetMaxUpdatableSerializationBytes(lgK, tgtHllType)
			assert.NoError(t, err)
			for _, n := range []int{0, 1, 7, 8, 100, 1000, 100000} {
				t.Run(fmt.Sprintf("lgK%d HLL%d n%d", lgK, 4+2*int(tgtHllType), n), func(t *testing.T) {
					sk, err := NewHllSketch(lgK, tgtHllType)
					assert.NoError(t, err)
					for i := 0; i < n; i++ {
						assert.NoError(t, sk.UpdateInt64(int64(i)))
					}
					check(t, sk, maxBytes)

					u, err := NewUnion(lgK)
					assert.NoError(t, err)
					assert.NoError(t, u.UpdateSketch(sk))
					check(t, u, maxUnionBytes)
				})
			}
		}
	}
}

func TestGetMaxUpdatableSerializationBytes(t *testing.T) {
	for _, tc := range []struct {
		lgK        int
		tgtHllType TgtHllType
		want       int
	}{
		{4, TgtHllTypeHll4, 64},
		{4, TgtHllTypeHll6, 53},
		{4, TgtHllTypeHll8, 56},
		{12, TgtHllTypeHll4, 2216},
		{12, TgtHllTypeHll6, 3113},
		{12, TgtHllTypeHll8, 4136},
		{21, TgtHllTypeHll4, 1081384},
		{21, TgtHllTypeHll6, 1572905},
		{21, TgtHllTypeHll8, 2097192},
	} {
		got, err := GetMaxUpdatableSerializationBytes(tc.lgK, tc.tgtHllType)
		assert.NoError(t, err)
		assert.Equal(t, tc.want, got, "lgK %d, type %d", tc.lgK, tc.tgtHllType)
	}

	for _, lgK := range []int{-1, 3, 22} {
		_, err := GetMaxUpdatableSerializationBytes(lgK, TgtHllTypeHll4)
		assert.Error(t, err, "lgK %d", lgK)
	}
	for _, tgtHllType := range []TgtHllType{-1, 3} {
		_, err := GetMaxUpdatableSerializationBytes(12, tgtHllType)
		assert.Error(t, err, "type %d", tgtHllType)
	}
}

func TestCopies(t *testing.T) {
	checkCopy(t, 14, TgtHllTypeHll4)
	checkCopy(t, 8, TgtHllTypeHll6)
	checkCopy(t, 8, TgtHllTypeHll8)
}

func checkCopy(t *testing.T, lgK int, tgtHllType TgtHllType) {
	sk, err := NewHllSketch(lgK, tgtHllType)
	assert.NoError(t, err)
	for i := 0; i < 7; i++ {
		err := sk.UpdateInt64(int64(i))
		assert.NoError(t, err)
	}
	assert.Equal(t, curModeList, sk.GetCurMode())

	skCopy, err := sk.Copy()
	assert.NoError(t, err)
	assert.Equal(t, curModeList, skCopy.GetCurMode())

	impl1 := sk.(*hllSketchState).sketch
	impl2 := skCopy.(*hllSketchState).sketch

	assert.Equal(t, impl1.(*couponListImpl).couponCount, impl2.(*couponListImpl).couponCount)

	est1, err := impl1.GetEstimate()
	assert.NoError(t, err)
	est2, err := impl2.GetEstimate()
	assert.NoError(t, err)
	assert.Equal(t, est1, est2)
	assert.False(t, impl1 == impl2)

	for i := 7; i < 24; i++ {
		err := sk.UpdateInt64(int64(i))
		assert.NoError(t, err)
	}

	assert.Equal(t, curModeSet, sk.GetCurMode())
	skCopy, err = sk.Copy()
	assert.NoError(t, err)
	assert.Equal(t, curModeSet, skCopy.GetCurMode())

	impl1 = sk.(*hllSketchState).sketch
	impl2 = skCopy.(*hllSketchState).sketch

	assert.Equal(t, impl1.(*couponHashSetImpl).couponCount, impl2.(*couponHashSetImpl).couponCount)
	est1, err = impl1.GetEstimate()
	assert.NoError(t, err)
	est2, err = impl2.GetEstimate()
	assert.NoError(t, err)
	assert.Equal(t, est1, est2)
	assert.False(t, impl1 == impl2)

	u := 25
	if tgtHllType == TgtHllTypeHll4 {
		u = 100000
	}
	for i := 24; i < u; i++ {
		err := sk.UpdateInt64(int64(i))
		assert.NoError(t, err)
	}

	assert.Equal(t, curModeHll, sk.GetCurMode())
	skCopy, err = sk.Copy()
	assert.NoError(t, err)
	assert.Equal(t, curModeHll, skCopy.GetCurMode())

	impl1 = sk.(*hllSketchState).sketch
	impl2 = skCopy.(*hllSketchState).sketch

	est1, err = impl1.GetEstimate()
	assert.NoError(t, err)
	est2, err = impl2.GetEstimate()
	assert.NoError(t, err)
	assert.Equal(t, est1, est2)
	assert.False(t, impl1 == impl2)
}

func TestCopyAs(t *testing.T) {
	checkCopyAs(t, TgtHllTypeHll4, TgtHllTypeHll4)
	checkCopyAs(t, TgtHllTypeHll4, TgtHllTypeHll6)
	checkCopyAs(t, TgtHllTypeHll4, TgtHllTypeHll8)
	checkCopyAs(t, TgtHllTypeHll6, TgtHllTypeHll4)
	checkCopyAs(t, TgtHllTypeHll6, TgtHllTypeHll6)
	checkCopyAs(t, TgtHllTypeHll6, TgtHllTypeHll8)
	checkCopyAs(t, TgtHllTypeHll8, TgtHllTypeHll4)
	checkCopyAs(t, TgtHllTypeHll8, TgtHllTypeHll6)
	checkCopyAs(t, TgtHllTypeHll8, TgtHllTypeHll8)
}

func checkCopyAs(t *testing.T, srcType TgtHllType, dstType TgtHllType) {
	var (
		lgK  = 8
		n1   = 7
		n2   = 24
		n3   = 1000
		base = 0
	)

	src, err := NewHllSketch(lgK, srcType)
	assert.NoError(t, err)
	for i := 0; i < n1; i++ {
		err := src.UpdateInt64(int64(i + base))
		assert.NoError(t, err)
	}
	dst, err := src.CopyAs(dstType)
	assert.NoError(t, err)
	srcEst, err := src.GetEstimate()
	assert.NoError(t, err)
	dstEst, err := dst.GetEstimate()
	assert.NoError(t, err)
	assert.Equal(t, srcEst, dstEst)

	for i := n1; i < n2; i++ {
		err := src.UpdateInt64(int64(i + base))
		assert.NoError(t, err)
	}
	dst, err = src.CopyAs(dstType)
	assert.NoError(t, err)
	srcEst, err = src.GetEstimate()
	assert.NoError(t, err)
	dstEst, err = dst.GetEstimate()
	assert.NoError(t, err)
	assert.Equal(t, srcEst, dstEst)

	for i := n2; i < n3; i++ {
		err := src.UpdateInt64(int64(i + base))
		assert.NoError(t, err)
	}
	dst, err = src.CopyAs(dstType)
	assert.NoError(t, err)
	srcEst, err = src.GetEstimate()
	assert.NoError(t, err)
	dstEst, err = dst.GetEstimate()
	assert.NoError(t, err)
	assert.Equal(t, srcEst, dstEst)
}

func TestNewHLLDataSketchUint(t *testing.T) {
	tgts := []TgtHllType{TgtHllTypeHll4, TgtHllTypeHll6, TgtHllTypeHll8}
	ns := []int{1, 10, 100, 1000, 10000, 100000, 1000000}
	for _, tgt := range tgts {
		hll, err := NewHllSketch(11, tgt)
		assert.NoError(t, err)
		for _, n := range ns {
			for i := 0; i < n; i++ {
				err := hll.UpdateUInt64(uint64(i))
				assert.NoError(t, err)
			}
			est, err := hll.GetEstimate()
			assert.NoError(t, err)
			assert.InDelta(t, n, est, float64(n)*0.03)
		}
	}
}

func TestNewHLLDataSketchString(t *testing.T) {
	tgts := []TgtHllType{TgtHllTypeHll4, TgtHllTypeHll6, TgtHllTypeHll8}
	ns := []int{1, 10, 100, 1000, 10000, 100000, 1000000}
	for _, tgt := range tgts {
		hll, err := NewHllSketch(11, tgt)
		assert.NoError(t, err)
		for _, n := range ns {
			for i := 0; i < n; i++ {
				err := hll.UpdateString(strconv.Itoa(i))
				assert.NoError(t, err)
			}
			est, err := hll.GetEstimate()
			assert.NoError(t, err)
			assert.InDelta(t, n, est, float64(n)*0.03)
		}
	}
}

func TestHLLDataSketchT(b *testing.T) {
	hll, err := NewHllSketch(21, TgtHllTypeHll4)
	assert.NoError(b, err)
	for i := 0; i < 1000000; i++ {
		_ = hll.UpdateUInt64(uint64(i))
	}
	est, err := hll.GetEstimate()
	assert.NoError(b, err)
	assert.InDelta(b, 1000000, est, float64(1000000)*0.03)

}

func BenchmarkHLLDataSketch(b *testing.B) {
	const iter = 2_000_000

	// HLL uint64 BenchMark
	b.Run("lgK4 HLL4 uint", func(b *testing.B) {
		hll, _ := NewHllSketch(4, TgtHllTypeHll4)
		for i := 0; i < b.N; i++ {
			for j := 0; j < iter; j++ {
				_ = hll.UpdateUInt64(uint64(j))
			}
		}
	})
	b.Run("lgK16 HLL4 uint", func(b *testing.B) {
		hll, _ := NewHllSketch(16, TgtHllTypeHll4)
		for i := 0; i < b.N; i++ {
			for j := 0; j < iter; j++ {
				_ = hll.UpdateUInt64(uint64(j))
			}
		}
	})
	b.Run("lgK21 HLL4 uint", func(b *testing.B) {
		hll, _ := NewHllSketch(21, TgtHllTypeHll4)
		for i := 0; i < b.N; i++ {
			for j := 0; j < iter; j++ {
				_ = hll.UpdateUInt64(uint64(j))
			}
		}
	})

	b.Run("lgK4 HLL6 uint", func(b *testing.B) {
		hll, _ := NewHllSketch(11, TgtHllTypeHll6)
		for i := 0; i < b.N; i++ {
			for j := 0; j < iter; j++ {
				_ = hll.UpdateUInt64(uint64(j))
			}
		}
	})
	b.Run("lgK16 HLL6 uint", func(b *testing.B) {
		hll, _ := NewHllSketch(16, TgtHllTypeHll6)
		for i := 0; i < b.N; i++ {
			for j := 0; j < iter; j++ {
				_ = hll.UpdateUInt64(uint64(j))
			}
		}
	})
	b.Run("lgK21 HLL6 uint", func(b *testing.B) {
		hll, _ := NewHllSketch(21, TgtHllTypeHll6)
		for i := 0; i < b.N; i++ {
			for j := 0; j < iter; j++ {
				_ = hll.UpdateUInt64(uint64(j))
			}
		}
	})

	b.Run("lgK4 HLL8 uint", func(b *testing.B) {
		hll, _ := NewHllSketch(11, TgtHllTypeHll8)
		for i := 0; i < b.N; i++ {
			for j := 0; j < iter; j++ {
				_ = hll.UpdateUInt64(uint64(j))
			}
		}
	})
	b.Run("lgK16 HLL8 uint", func(b *testing.B) {
		hll, _ := NewHllSketch(16, TgtHllTypeHll8)
		for i := 0; i < b.N; i++ {
			for j := 0; j < iter; j++ {
				_ = hll.UpdateUInt64(uint64(j))
			}
		}
	})
	b.Run("lgK21 HLL8 uint", func(b *testing.B) {
		hll, _ := NewHllSketch(21, TgtHllTypeHll8)
		for i := 0; i < b.N; i++ {
			for j := 0; j < iter; j++ {
				_ = hll.UpdateUInt64(uint64(j))
			}
		}
	})

	// HLL Slice BenchMark
	bs := make([]byte, 8)
	b.Run("lgK4 HLL4 slice", func(b *testing.B) {
		hll, _ := NewHllSketch(11, TgtHllTypeHll4)
		for i := 0; i < b.N; i++ {
			for j := 0; j < iter; j++ {
				binary.LittleEndian.PutUint64(bs, uint64(j))
				_ = hll.UpdateSlice(bs)
			}
		}
	})
	b.Run("lgK16 HLL4 slice", func(b *testing.B) {
		hll, _ := NewHllSketch(16, TgtHllTypeHll4)
		for i := 0; i < b.N; i++ {
			for j := 0; j < iter; j++ {
				binary.LittleEndian.PutUint64(bs, uint64(j))
				_ = hll.UpdateSlice(bs)
			}
		}
	})
	b.Run("lgK21 HLL4 slice", func(b *testing.B) {
		hll, _ := NewHllSketch(21, TgtHllTypeHll4)
		for i := 0; i < b.N; i++ {
			for j := 0; j < iter; j++ {
				binary.LittleEndian.PutUint64(bs, uint64(j))
				_ = hll.UpdateSlice(bs)
			}
		}
	})

	b.Run("lgK4 HLL6 slice", func(b *testing.B) {
		hll, _ := NewHllSketch(11, TgtHllTypeHll6)
		for i := 0; i < b.N; i++ {
			for j := 0; j < iter; j++ {
				binary.LittleEndian.PutUint64(bs, uint64(j))
				_ = hll.UpdateSlice(bs)
			}
		}
	})
	b.Run("lgK16 HLL6 slice", func(b *testing.B) {
		hll, _ := NewHllSketch(16, TgtHllTypeHll6)
		for i := 0; i < b.N; i++ {
			for j := 0; j < iter; j++ {
				binary.LittleEndian.PutUint64(bs, uint64(j))
				_ = hll.UpdateSlice(bs)
			}
		}
	})
	b.Run("lgK21 HLL6 slice", func(b *testing.B) {
		hll, _ := NewHllSketch(21, TgtHllTypeHll6)
		for i := 0; i < b.N; i++ {
			for j := 0; j < iter; j++ {
				binary.LittleEndian.PutUint64(bs, uint64(j))
				_ = hll.UpdateSlice(bs)
			}
		}
	})

	b.Run("lgK4 HLL8 slice", func(b *testing.B) {
		hll, _ := NewHllSketch(11, TgtHllTypeHll8)
		for i := 0; i < b.N; i++ {
			for j := 0; j < iter; j++ {
				binary.LittleEndian.PutUint64(bs, uint64(j))
				_ = hll.UpdateSlice(bs)
			}
		}
	})
	b.Run("lgK16 HLL8 slice", func(b *testing.B) {
		hll, _ := NewHllSketch(16, TgtHllTypeHll8)
		for i := 0; i < b.N; i++ {
			for j := 0; j < iter; j++ {
				binary.LittleEndian.PutUint64(bs, uint64(j))
				_ = hll.UpdateSlice(bs)
			}
		}
	})
	b.Run("lgK21 HLL8 slice", func(b *testing.B) {
		hll, _ := NewHllSketch(21, TgtHllTypeHll8)
		for i := 0; i < b.N; i++ {
			for j := 0; j < iter; j++ {
				binary.LittleEndian.PutUint64(bs, uint64(j))
				_ = hll.UpdateSlice(bs)
			}
		}
	})

	// Union benchmark
	b.Run("lgK4 HLL8 union", func(b *testing.B) {
		hll, _ := NewHllSketch(4, TgtHllTypeHll8)
		union, _ := NewUnion(4)
		for i := 0; i < b.N; i++ {
			_ = hll.UpdateSlice(bs)
			_ = union.UpdateSketch(hll)
		}
	})
	b.Run("lgK16 HLL8 union", func(b *testing.B) {
		hll, _ := NewHllSketch(16, TgtHllTypeHll8)
		union, _ := NewUnion(16)
		for i := 0; i < b.N; i++ {
			_ = hll.UpdateSlice(bs)
			_ = union.UpdateSketch(hll)
		}
	})
	b.Run("lgK21 HLL8 union", func(b *testing.B) {
		hll, _ := NewHllSketch(21, TgtHllTypeHll8)
		union, _ := NewUnion(21)
		for i := 0; i < b.N; i++ {
			_ = hll.UpdateSlice(bs)
			_ = union.UpdateSketch(hll)
		}
	})

}

func BenchmarkHLLDataSketchWithEstimate(b *testing.B) {
	hll, err := NewHllSketch(11, TgtHllTypeHll8)
	assert.NoError(b, err)
	for i := 0; i < b.N; i++ {
		_ = hll.UpdateString(strconv.Itoa(i))
	}
	est, err := hll.GetEstimate()
	assert.NoError(b, err)
	estimate := int64(est)
	fmt.Printf("Estimated cardinality: %d (true: %d) (error: %f)\n ", estimate, b.N, float64(int64(b.N)-estimate)*100/float64(b.N))
}

// Test the hard case for (shiftedNewValue >= AUX_TOKEN) && (rawStoredOldNibble = AUX_TOKEN)
func TestHLL4RawStoredOldNibbleAndShiftedNewValueAuxToken(t *testing.T) {
	hll, _ := NewHllSketch(21, TgtHllTypeHll4)
	for i := uint64(0); i < 29197004; i++ {
		err := hll.UpdateUInt64(i)
		assert.NoError(t, err)
	}
	err := hll.UpdateUInt64(29197004)
	assert.NoError(t, err)
}

func BenchmarkHLLMerge(b *testing.B) {
	hll1, err := NewHllSketch(11, TgtHllTypeHll8)
	assert.NoError(b, err)
	for i := uint64(0); i < 29197004; i++ {
		err = hll1.UpdateUInt64(i)
		assert.NoError(b, err)
	}
	u, _ := NewUnion(11)

	b.Run("merge", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			err := u.UpdateSketch(hll1)
			assert.NoError(b, err)
		}
	})
}

func TestUpdateMatchesJavaCoupon(t *testing.T) {
	type updater interface {
		UpdateFloat64(datum float64) error
		UpdateInt32Slice(datum []int32) error
		UpdateInt64Slice(datum []int64) error
		IsEmpty() bool
		ToCompactSlice() ([]byte, error)
	}

	tests := []struct {
		name   string
		update func(u updater) error
		coupon uint32
	}{
		{"float64 0.0", func(u updater) error { return u.UpdateFloat64(0.0) }, 0x04c2d7cb},
		{"float64 -0.0", func(u updater) error { return u.UpdateFloat64(math.Copysign(0, -1)) }, 0x04c2d7cb},
		{"float64 NaN", func(u updater) error { return u.UpdateFloat64(math.NaN()) }, 0x18bd31eb},
		{"float64 NaN with payload", func(u updater) error { return u.UpdateFloat64(math.Float64frombits(0xfff0000000000123)) }, 0x18bd31eb},
		{"float64 1.5", func(u updater) error { return u.UpdateFloat64(1.5) }, 0x142a8222},
		{"float64 -Inf", func(u updater) error { return u.UpdateFloat64(math.Inf(-1)) }, 0x0d46a3b1},
		{"int32 negative", func(u updater) error { return u.UpdateInt32Slice([]int32{-1}) }, 0x055bf0a3},
		{"int32 len 2", func(u updater) error { return u.UpdateInt32Slice([]int32{1, -2}) }, 0x13178da3},
		{"int32 len 3", func(u updater) error { return u.UpdateInt32Slice([]int32{1, -2, 3}) }, 0x0811a25d},
		{"int32 len 5", func(u updater) error { return u.UpdateInt32Slice([]int32{1, -2, 3, -4, 5}) }, 0x101acb06},
		{"int32 empty", func(u updater) error { return u.UpdateInt32Slice([]int32{}) }, 0},
		{"int32 nil", func(u updater) error { return u.UpdateInt32Slice(nil) }, 0},
		{"int64 negative", func(u updater) error { return u.UpdateInt64Slice([]int64{-1}) }, 0x0be764d9},
		{"int64 len 3", func(u updater) error { return u.UpdateInt64Slice([]int64{1, -2, 3}) }, 0x06fe676e},
		{"int64 empty", func(u updater) error { return u.UpdateInt64Slice([]int64{}) }, 0},
		{"int64 nil", func(u updater) error { return u.UpdateInt64Slice(nil) }, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sketch, err := NewHllSketchWithDefault()
			assert.NoError(t, err)
			union, err := NewUnionWithDefault()
			assert.NoError(t, err)
			for _, u := range []updater{sketch, union} {
				assert.NoError(t, tt.update(u))
				if tt.coupon == 0 {
					assert.True(t, u.IsEmpty())
					continue
				}
				b, err := u.ToCompactSlice()
				assert.NoError(t, err)
				assert.Equal(t, 1, extractListCount(b))
				assert.Equal(t, tt.coupon, binary.LittleEndian.Uint32(b[listIntArrStart:]))
			}
		})
	}
}
