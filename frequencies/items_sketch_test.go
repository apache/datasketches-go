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
	"encoding/binary"
	"math/rand"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/apache/datasketches-go/common"
)

func TestEmpty(t *testing.T) {
	h := common.ItemSketchStringHasher{}
	sketch, err := NewFrequencyItemsSketchWithMaxMapSize[string](1<<_LG_MIN_MAP_SIZE, h, nil)
	assert.NoError(t, err)
	assert.True(t, sketch.IsEmpty())
	assert.Equal(t, sketch.GetNumActiveItems(), 0)
	assert.Equal(t, sketch.GetStreamLength(), int64(0))
	lb, err := sketch.GetLowerBound("a")
	assert.NoError(t, err)
	assert.Equal(t, lb, int64(0))
	ub, err := sketch.GetUpperBound("a")
	assert.NoError(t, err)
	assert.Equal(t, ub, int64(0))
}

func TestOneItem(t *testing.T) {
	sketch, err := NewFrequencyItemsSketchWithMaxMapSize[string](1<<_LG_MIN_MAP_SIZE, common.ItemSketchStringHasher{}, nil)
	assert.NoError(t, err)
	err = sketch.Update("a")
	assert.NoError(t, err)
	assert.False(t, sketch.IsEmpty())
	assert.Equal(t, sketch.GetNumActiveItems(), 1)
	assert.Equal(t, sketch.GetStreamLength(), int64(1))
	est, err := sketch.GetEstimate("a")
	assert.NoError(t, err)
	assert.Equal(t, est, int64(1))
	lb, err := sketch.GetLowerBound("a")
	assert.NoError(t, err)
	assert.Equal(t, lb, int64(1))
}

func TestSeveralItem(t *testing.T) {
	sketch, err := NewFrequencyItemsSketchWithMaxMapSize[string](1<<_LG_MIN_MAP_SIZE, common.ItemSketchStringHasher{}, nil)
	assert.NoError(t, err)
	err = sketch.Update("a")
	assert.NoError(t, err)
	err = sketch.Update("b")
	assert.NoError(t, err)
	err = sketch.Update("c")
	assert.NoError(t, err)
	err = sketch.Update("d")
	assert.NoError(t, err)
	err = sketch.Update("b")
	assert.NoError(t, err)
	err = sketch.Update("c")
	assert.NoError(t, err)
	err = sketch.Update("b")
	assert.NoError(t, err)
	assert.False(t, sketch.IsEmpty())
	assert.Equal(t, sketch.GetNumActiveItems(), 4)
	assert.Equal(t, sketch.GetStreamLength(), int64(7))
	est, err := sketch.GetEstimate("a")
	assert.NoError(t, err)
	assert.Equal(t, est, int64(1))
	est, err = sketch.GetEstimate("b")
	assert.NoError(t, err)
	assert.Equal(t, est, int64(3))
	est, err = sketch.GetEstimate("c")
	assert.NoError(t, err)
	assert.Equal(t, est, int64(2))
	est, err = sketch.GetEstimate("d")
	assert.NoError(t, err)
	assert.Equal(t, est, int64(1))

	items, err := sketch.GetFrequentItems(ErrorTypeEnum.NoFalsePositives)
	assert.NoError(t, err)
	assert.Equal(t, len(items), 4)

	// Threshold is exclusive: b (count 3) is above 2, c (count 2) is not.
	items, err = sketch.GetFrequentItemsWithThreshold(2, ErrorTypeEnum.NoFalsePositives)
	assert.NoError(t, err)
	assert.Equal(t, len(items), 1)
	assert.Equal(t, items[0].item, "b")

	err = sketch.Reset()
	assert.NoError(t, err)
	assert.True(t, sketch.IsEmpty())
	assert.Equal(t, sketch.GetNumActiveItems(), 0)
	assert.Equal(t, sketch.GetStreamLength(), int64(0))
}

func TestEstimationMode(t *testing.T) {
	sketch, err := NewFrequencyItemsSketchWithMaxMapSize[int64](1<<_LG_MIN_MAP_SIZE, common.ItemSketchLongHasher{}, nil)
	assert.NoError(t, err)
	err = sketch.UpdateMany(1, 10)
	assert.NoError(t, err)
	err = sketch.Update(2)
	assert.NoError(t, err)
	err = sketch.Update(3)
	assert.NoError(t, err)
	err = sketch.Update(4)
	assert.NoError(t, err)
	err = sketch.Update(5)
	assert.NoError(t, err)
	err = sketch.Update(6)
	assert.NoError(t, err)
	err = sketch.UpdateMany(7, 15)
	assert.NoError(t, err)
	err = sketch.Update(8)
	assert.NoError(t, err)
	err = sketch.Update(9)
	assert.NoError(t, err)
	err = sketch.Update(10)
	assert.NoError(t, err)
	err = sketch.Update(11)
	assert.NoError(t, err)
	err = sketch.Update(12)
	assert.NoError(t, err)

	assert.False(t, sketch.IsEmpty())
	assert.Equal(t, sketch.GetStreamLength(), int64(35))

	{
		items, err := sketch.GetFrequentItems(ErrorTypeEnum.NoFalsePositives)
		assert.NoError(t, err)
		assert.Equal(t, len(items), 2)
		// only 2 items (1 and 7) should have counts more than 1
		count := 0
		for _, item := range items {
			if item.GetLowerBound() > 1 {
				count++
			}
		}
		assert.Equal(t, count, 2)
	}

	{
		items, err := sketch.GetFrequentItems(ErrorTypeEnum.NoFalseNegatives)
		assert.NoError(t, err)
		assert.True(t, len(items) >= 2)
		// only 2 items (1 and 7) should have counts more than 5
		count := 0
		for _, item := range items {
			if item.GetLowerBound() > 5 {
				count++
			}
		}
		assert.Equal(t, count, 2)
	}
}

func TestSerializeStringDeserializeNoSerde(t *testing.T) {
	sketch1, err := NewFrequencyItemsSketchWithMaxMapSize[string](1<<_LG_MIN_MAP_SIZE, common.ItemSketchStringHasher{}, nil)
	assert.NoError(t, err)
	_, err = sketch1.ToSlice()
	assert.Error(t, err)

	_, err = NewFrequencyItemsSketchFromSlice[string](nil, common.ItemSketchStringHasher{}, nil)
	assert.Error(t, err)
}

func TestSerializeStringDeserializeEmpty(t *testing.T) {
	sketch1, err := NewFrequencyItemsSketchWithMaxMapSize[string](1<<_LG_MIN_MAP_SIZE, common.ItemSketchStringHasher{}, common.ItemSketchStringSerDe{})
	assert.NoError(t, err)
	bytes, err := sketch1.ToSlice()
	assert.NoError(t, err)
	sketch2, err := NewFrequencyItemsSketchFromSlice[string](bytes, common.ItemSketchStringHasher{}, common.ItemSketchStringSerDe{})
	assert.NoError(t, err)
	assert.True(t, sketch2.IsEmpty())
	assert.Equal(t, sketch2.GetNumActiveItems(), 0)
	assert.Equal(t, sketch2.GetStreamLength(), int64(0))
}

func TestSerializeDeserializeUtf8Strings(t *testing.T) {
	sketch1, err := NewFrequencyItemsSketchWithMaxMapSize[string](1<<_LG_MIN_MAP_SIZE, common.ItemSketchStringHasher{}, common.ItemSketchStringSerDe{})
	assert.NoError(t, err)
	err = sketch1.Update("aaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	assert.NoError(t, err)
	err = sketch1.Update("bbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
	assert.NoError(t, err)
	err = sketch1.Update("ccccccccccccccccccccccccccccc")
	assert.NoError(t, err)
	err = sketch1.Update("ddddddddddddddddddddddddddddd")
	assert.NoError(t, err)

	bytes, err := sketch1.ToSlice()
	assert.NoError(t, err)
	sketch2, err := NewFrequencyItemsSketchFromSlice[string](bytes, common.ItemSketchStringHasher{}, common.ItemSketchStringSerDe{})
	assert.NoError(t, err)
	err = sketch2.Update("bbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
	assert.NoError(t, err)
	err = sketch2.Update("ccccccccccccccccccccccccccccc")
	assert.NoError(t, err)
	err = sketch2.Update("bbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
	assert.NoError(t, err)

	assert.False(t, sketch2.IsEmpty())
	assert.Equal(t, sketch2.GetNumActiveItems(), 4)
	assert.Equal(t, sketch2.GetStreamLength(), int64(7))
	est, err := sketch2.GetEstimate("aaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	assert.NoError(t, err)
	assert.Equal(t, est, int64(1))
	est, err = sketch2.GetEstimate("bbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
	assert.NoError(t, err)
	assert.Equal(t, est, int64(3))
	est, err = sketch2.GetEstimate("ccccccccccccccccccccccccccccc")
	assert.NoError(t, err)
	assert.Equal(t, est, int64(2))
	est, err = sketch2.GetEstimate("ddddddddddddddddddddddddddddd")
	assert.NoError(t, err)
	assert.Equal(t, est, int64(1))
}

func TestSerializeDeserializeLong(t *testing.T) {
	sketch1, err := NewFrequencyItemsSketchWithMaxMapSize[int64](1<<_LG_MIN_MAP_SIZE, common.ItemSketchLongHasher{}, common.ItemSketchLongSerDe{})
	assert.NoError(t, err)
	err = sketch1.Update(1)
	assert.NoError(t, err)
	err = sketch1.Update(2)
	assert.NoError(t, err)
	err = sketch1.Update(3)
	assert.NoError(t, err)
	err = sketch1.Update(4)
	assert.NoError(t, err)

	bytes, err := sketch1.ToSlice()
	assert.NoError(t, err)
	sketch2, err := NewFrequencyItemsSketchFromSlice[int64](bytes, common.ItemSketchLongHasher{}, common.ItemSketchLongSerDe{})
	assert.NoError(t, err)
	err = sketch2.Update(2)
	assert.NoError(t, err)
	err = sketch2.Update(3)
	assert.NoError(t, err)
	err = sketch2.Update(2)
	assert.NoError(t, err)

	assert.False(t, sketch2.IsEmpty())
	assert.Equal(t, sketch2.GetNumActiveItems(), 4)
	assert.Equal(t, sketch2.GetStreamLength(), int64(7))
	est, err := sketch2.GetEstimate(1)
	assert.NoError(t, err)
	assert.Equal(t, est, int64(1))
	est, err = sketch2.GetEstimate(2)
	assert.NoError(t, err)
	assert.Equal(t, est, int64(3))
	est, err = sketch2.GetEstimate(3)
	assert.NoError(t, err)
	assert.Equal(t, est, int64(2))
	est, err = sketch2.GetEstimate(4)
	assert.NoError(t, err)
	assert.Equal(t, est, int64(1))
}

func TestItemsSketchToSlicePreservesValueOrder(t *testing.T) {
	t.Run("int64", func(t *testing.T) {
		testItemsSketchToSlicePreservesValueOrder(
			t,
			common.ItemSketchLongHasher{},
			common.ItemSketchLongSerDe{},
			func(index int) int64 { return int64(index) },
		)
	})
	t.Run("string", func(t *testing.T) {
		testItemsSketchToSlicePreservesValueOrder(
			t,
			common.ItemSketchStringHasher{},
			common.ItemSketchStringSerDe{},
			func(index int) string { return "item-" + strconv.Itoa(index) },
		)
	})
}

func testItemsSketchToSlicePreservesValueOrder[C comparable](
	t *testing.T,
	hasher common.ItemSketchHasher[C],
	serde common.ItemSketchSerde[C],
	itemAt func(int) C,
) {
	const (
		mapSize     = 64
		activeItems = mapSize * 3 / 4
	)

	sketch, err := NewFrequencyItemsSketchWithMaxMapSize(mapSize, hasher, serde)
	if !assert.NoError(t, err) {
		return
	}
	for index := 0; index < activeItems; index++ {
		err = sketch.UpdateMany(itemAt(index), int64(index+1))
		if !assert.NoError(t, err) {
			return
		}
	}

	serialized, err := sketch.ToSlice()
	if !assert.NoError(t, err) {
		return
	}
	restored, err := NewFrequencyItemsSketchFromSlice(serialized, hasher, serde)
	if !assert.NoError(t, err) {
		return
	}

	assert.Equal(t, sketch.GetNumActiveItems(), restored.GetNumActiveItems())
	assert.Equal(t, sketch.GetStreamLength(), restored.GetStreamLength())
	assert.Equal(t, sketch.GetMaximumError(), restored.GetMaximumError())
	for index := 0; index < activeItems; index++ {
		actual, err := restored.GetLowerBound(itemAt(index))
		assert.NoError(t, err)
		assert.Equal(t, int64(index+1), actual)
	}
}

func TestResize(t *testing.T) {
	sketch1, err := NewFrequencyItemsSketchWithMaxMapSize[string](2<<_LG_MIN_MAP_SIZE, common.ItemSketchStringHasher{}, nil)
	assert.NoError(t, err)
	for i := 0; i < 32; i++ {
		err = sketch1.UpdateMany(strconv.Itoa(i), int64(i*i))
		assert.NoError(t, err)
	}
}

func TestMergeExact(t *testing.T) {
	sketch1, err := NewFrequencyItemsSketchWithMaxMapSize[string](1<<_LG_MIN_MAP_SIZE, common.ItemSketchStringHasher{}, nil)
	assert.NoError(t, err)
	err = sketch1.Update("a")
	assert.NoError(t, err)
	err = sketch1.Update("b")
	assert.NoError(t, err)
	err = sketch1.Update("c")
	assert.NoError(t, err)
	err = sketch1.Update("d")
	assert.NoError(t, err)

	sketch2, err := NewFrequencyItemsSketchWithMaxMapSize[string](1<<_LG_MIN_MAP_SIZE, common.ItemSketchStringHasher{}, nil)
	assert.NoError(t, err)
	err = sketch2.Update("b")
	assert.NoError(t, err)
	err = sketch2.Update("c")
	assert.NoError(t, err)
	err = sketch2.Update("b")
	assert.NoError(t, err)

	_, err = sketch1.Merge(sketch2)
	assert.NoError(t, err)
	assert.False(t, sketch1.IsEmpty())
	assert.Equal(t, sketch1.GetNumActiveItems(), 4)
	assert.Equal(t, sketch1.GetStreamLength(), int64(7))
	est, err := sketch1.GetEstimate("a")
	assert.NoError(t, err)
	assert.Equal(t, est, int64(1))
	est, err = sketch1.GetEstimate("b")
	assert.NoError(t, err)
	assert.Equal(t, est, int64(3))
	est, err = sketch1.GetEstimate("c")
	assert.NoError(t, err)
	assert.Equal(t, est, int64(2))
	est, err = sketch1.GetEstimate("d")
	assert.NoError(t, err)
	assert.Equal(t, est, int64(1))
}

func TestEmptyMapReturnsNilActiveKeys(t *testing.T) {
	map1, err := newReversePurgeItemHashMap[int64](1<<_LG_MIN_MAP_SIZE, common.ItemSketchLongHasher{}, nil)
	assert.NoError(t, err)
	assert.Nil(t, map1.getActiveKeys())
}

func TestMisc(t *testing.T) {
	sk1, err := NewFrequencyItemsSketchWithMaxMapSize[int64](1<<_LG_MIN_MAP_SIZE, common.ItemSketchLongHasher{}, nil)
	assert.NoError(t, err)
	assert.Equal(t, sk1.GetCurrentMapCapacity(), 6)
	est, err := sk1.GetEstimate(1)
	assert.NoError(t, err)
	assert.Equal(t, est, int64(0))
	sk2, err := NewFrequencyItemsSketchWithMaxMapSize[int64](8, common.ItemSketchLongHasher{}, nil)
	assert.NoError(t, err)
	_, err = sk1.Merge(sk2)
	assert.NoError(t, err)
	_, err = sk1.Merge(nil)
	assert.NoError(t, err)
	err = sk1.Update(1)
	assert.NoError(t, err)
	rows, err := sk1.GetFrequentItems(ErrorTypeEnum.NoFalseNegatives)
	assert.NoError(t, err)
	row := rows[0]
	assert.Equal(t, row.GetItem(), int64(1))
	assert.Equal(t, row.GetEstimate(), int64(1))
	assert.Equal(t, row.GetUpperBound(), int64(1))
	s := row.String()
	t.Log(s)
	assert.NotEqual(t, RowItem[int64]{}, row)
}

func TestToString(t *testing.T) {
	sk, err := NewFrequencyItemsSketchWithMaxMapSize[int64](1<<_LG_MIN_MAP_SIZE, common.ItemSketchLongHasher{}, nil)
	assert.NoError(t, err)
	err = sk.Update(1)
	assert.NoError(t, err)
	t.Log(sk.ToString())
}

func TestFrequentItems1(t *testing.T) {
	fis, err := NewFrequencyItemsSketchWithMaxMapSize[int64](1<<_LG_MIN_MAP_SIZE, common.ItemSketchLongHasher{}, nil)
	assert.NoError(t, err)
	err = fis.Update(1)
	assert.NoError(t, err)
	rows, err := fis.GetFrequentItems(ErrorTypeEnum.NoFalsePositives)
	assert.NoError(t, err)
	row := rows[0]
	assert.NotEqual(t, RowItem[int64]{}, row)
	assert.Equal(t, row.GetItem(), int64(1))
	assert.Equal(t, row.GetEstimate(), int64(1))
	assert.Equal(t, row.GetUpperBound(), int64(1))
	newRow := newRowItem[int64](row.GetItem(), row.GetEstimate()+1, row.GetUpperBound(), row.GetLowerBound())
	assert.NotEqual(t, row, newRow)
	newRow = newRowItem[int64](row.GetItem(), row.GetEstimate(), row.GetUpperBound(), row.GetLowerBound())
	assert.Equal(t, row, newRow)
}

func TestUpdateExceptions(t *testing.T) {
	sk1, err := NewFrequencyItemsSketchWithMaxMapSize[int64](1<<_LG_MIN_MAP_SIZE, common.ItemSketchLongHasher{}, nil)
	assert.NoError(t, err)
	err = sk1.UpdateMany(1, -1)
	assert.Error(t, err)
}

func TestMemExceptions(t *testing.T) {
	sk1, err := NewFrequencyItemsSketchWithMaxMapSize[int64](1<<_LG_MIN_MAP_SIZE, common.ItemSketchLongHasher{}, common.ItemSketchLongSerDe{})
	assert.NoError(t, err)
	err = sk1.Update(1)
	assert.NoError(t, err)
	bytes, err := sk1.ToSlice()
	assert.NoError(t, err)
	pre0 := binary.LittleEndian.Uint64(bytes)
	//Now start corrupting
	tryBadMem(t, bytes, _PREAMBLE_LONGS_BYTE, 2) //Corrupt
	binary.LittleEndian.PutUint64(bytes, pre0)   //restore

	tryBadMem(t, bytes, _SER_VER_BYTE, 2)      //Corrupt
	binary.LittleEndian.PutUint64(bytes, pre0) //restore

	tryBadMem(t, bytes, _FAMILY_BYTE, 2)       //Corrupt
	binary.LittleEndian.PutUint64(bytes, pre0) //restore

	tryBadMem(t, bytes, _FLAGS_BYTE, 4)        //Corrupt to true
	binary.LittleEndian.PutUint64(bytes, pre0) //restore
}

func newPurgedItemsSketch(t *testing.T) *ItemsSketch[string] {
	t.Helper()
	sk, err := NewFrequencyItemsSketchWithMaxMapSize[string](1<<8, common.ItemSketchStringHasher{}, common.ItemSketchStringSerDe{})
	assert.NoError(t, err)
	for i := 0; i < 193; i++ {
		assert.NoError(t, sk.Update(strconv.Itoa(i)))
	}
	return sk
}

func TestItemsPurgedToZeroIsNotEmpty(t *testing.T) {
	sk := newPurgedItemsSketch(t)
	assert.Equal(t, 0, sk.GetNumActiveItems())
	assert.False(t, sk.IsEmpty())
	assert.Equal(t, int64(193), sk.GetStreamLength())
	assert.Equal(t, int64(1), sk.GetMaximumError())

	str, err := sk.ToString()
	assert.NoError(t, err)
	assert.True(t, strings.HasPrefix(str, "1,10,8,0,193,1,"), str)

	bytes, err := sk.ToSlice()
	assert.NoError(t, err)
	assert.Len(t, bytes, 32)
	assert.Equal(t, byte(4), bytes[_PREAMBLE_LONGS_BYTE])
	assert.Equal(t, byte(0), bytes[_FLAGS_BYTE])

	sk2, err := NewFrequencyItemsSketchFromSlice[string](bytes, common.ItemSketchStringHasher{}, common.ItemSketchStringSerDe{})
	assert.NoError(t, err)
	assert.False(t, sk2.IsEmpty())
	assert.Equal(t, 0, sk2.GetNumActiveItems())
	assert.Equal(t, int64(193), sk2.GetStreamLength())
	assert.Equal(t, int64(1), sk2.GetMaximumError())

	sk3, err := NewFrequencyItemsSketchWithMaxMapSize[string](1<<8, common.ItemSketchStringHasher{}, common.ItemSketchStringSerDe{})
	assert.NoError(t, err)
	assert.NoError(t, sk3.Update("x"))
	_, err = sk3.Merge(sk)
	assert.NoError(t, err)
	assert.Equal(t, int64(194), sk3.GetStreamLength())
	assert.Equal(t, int64(1), sk3.GetMaximumError())
}

func TestItemsResetAfterPurge(t *testing.T) {
	sk := newPurgedItemsSketch(t)
	assert.NoError(t, sk.Reset())
	assert.True(t, sk.IsEmpty())
	assert.Equal(t, int64(0), sk.GetStreamLength())
	assert.Equal(t, int64(0), sk.GetMaximumError())
	bytes, err := sk.ToSlice()
	assert.NoError(t, err)
	assert.Len(t, bytes, 8)
}

func TestItemsThresholdIsExclusive(t *testing.T) {
	// Room for 6 items (0.75 * 8): the 7th distinct item purges all counts of 1, so the max error is 1.
	sk, err := NewFrequencyItemsSketchWithMaxMapSize[int64](8, common.ItemSketchLongHasher{}, nil)
	assert.NoError(t, err)
	for item := int64(1); item <= 8; item++ {
		assert.NoError(t, sk.Update(item))
	}
	assert.Equal(t, int64(1), sk.GetMaximumError())
	lb, err := sk.GetLowerBound(8)
	assert.NoError(t, err)
	assert.Equal(t, int64(1), lb)

	// Lower bound 1 is not above max error 1, so NoFalsePositives drops item 8.
	rows, err := sk.GetFrequentItems(ErrorTypeEnum.NoFalsePositives)
	assert.NoError(t, err)
	assert.Empty(t, rows)

	// Upper bound 2 is above threshold 1 but not above threshold 2.
	rows, err = sk.GetFrequentItemsWithThreshold(2, ErrorTypeEnum.NoFalseNegatives)
	assert.NoError(t, err)
	assert.Empty(t, rows)

	rows, err = sk.GetFrequentItemsWithThreshold(1, ErrorTypeEnum.NoFalseNegatives)
	assert.NoError(t, err)
	if assert.Len(t, rows, 1) {
		assert.Equal(t, int64(8), rows[0].GetItem())
	}
}

func TestItemsEmptyWithEitherLegacyFlag(t *testing.T) {
	sk, err := NewFrequencyItemsSketchWithMaxMapSize[string](1<<8, common.ItemSketchStringHasher{}, common.ItemSketchStringSerDe{})
	assert.NoError(t, err)
	bytes, err := sk.ToSlice()
	assert.NoError(t, err)
	assert.Len(t, bytes, 8)
	assert.Equal(t, byte(_EMPTY_FLAG_MASK), bytes[_FLAGS_BYTE])
	for _, flags := range []byte{1, 4, 5} {
		bytes[_FLAGS_BYTE] = flags
		sk2, err := NewFrequencyItemsSketchFromSlice[string](bytes, common.ItemSketchStringHasher{}, common.ItemSketchStringSerDe{})
		assert.NoError(t, err)
		assert.True(t, sk2.IsEmpty())
		assert.Equal(t, sk.GetMaximumMapCapacity(), sk2.GetMaximumMapCapacity())
	}
}

func TestItemsCorruptEmptyPreamble(t *testing.T) {
	deserialize := func(bytes []byte) error {
		_, err := NewFrequencyItemsSketchFromSlice[string](bytes, common.ItemSketchStringHasher{}, common.ItemSketchStringSerDe{})
		return err
	}
	sk, err := NewFrequencyItemsSketchWithMaxMapSize[string](1<<8, common.ItemSketchStringHasher{}, common.ItemSketchStringSerDe{})
	assert.NoError(t, err)
	empty, err := sk.ToSlice()
	assert.NoError(t, err)
	empty[_FLAGS_BYTE] = 0 //preLongs 1 without the empty flag
	assert.Error(t, deserialize(empty))

	assert.NoError(t, sk.Update("a"))
	flagged, err := sk.ToSlice()
	assert.NoError(t, err)
	flagged[_FLAGS_BYTE] = _EMPTY_FLAG_MASK //preLongs 4 with the empty flag
	assert.Error(t, deserialize(flagged))

	for _, streamWeight := range []int64{0, -1} {
		badWeight, err := sk.ToSlice()
		assert.NoError(t, err)
		binary.LittleEndian.PutUint64(badWeight[16:], uint64(streamWeight))
		assert.Error(t, deserialize(badWeight))
	}
}

func TestOneItemUtf8(t *testing.T) {
	sketch1, err := NewFrequencyItemsSketchWithMaxMapSize[string](1<<_LG_MIN_MAP_SIZE, common.ItemSketchStringHasher{}, common.ItemSketchStringSerDe{})
	assert.NoError(t, err)
	err = sketch1.Update("\u5fb5")
	assert.NoError(t, err)
	assert.False(t, sketch1.IsEmpty())
	assert.Equal(t, sketch1.GetNumActiveItems(), 1)
	assert.Equal(t, sketch1.GetStreamLength(), int64(1))
	est, err := sketch1.GetEstimate("\u5fb5")
	assert.NoError(t, err)
	assert.Equal(t, est, int64(1))

	bytes, err := sketch1.ToSlice()
	assert.NoError(t, err)
	sketch2, err := NewFrequencyItemsSketchFromSlice[string](bytes, common.ItemSketchStringHasher{}, common.ItemSketchStringSerDe{})
	assert.NoError(t, err)
	assert.False(t, sketch2.IsEmpty())
	assert.Equal(t, sketch2.GetNumActiveItems(), 1)
	assert.Equal(t, sketch2.GetStreamLength(), int64(1))
	est, err = sketch2.GetEstimate("\u5fb5")
	assert.NoError(t, err)
	assert.Equal(t, est, int64(1))
}

func TestItemGetEpsilon(t *testing.T) {
	esp, err := GetEpsilonFrequencyItemsSketch(1024)
	assert.NoError(t, err)
	assert.Equal(t, esp, 3.5/1024)

	_, err = GetEpsilonFrequencyItemsSketch(1000)
	assert.Error(t, err)
}

func TestItemGetAprioriError(t *testing.T) {
	eps := 3.5 / 1024
	apr, err := GetAprioriErrorFrequencyItemsSketch(1024, 10_000)
	assert.NoError(t, err)
	assert.Equal(t, apr, eps*10_000)
}

func TestItemsSketch_frequencies(t *testing.T) {
	sketch, err := NewFrequencyItemsSketchWithMaxMapSize[string](1<<_LG_MIN_MAP_SIZE, common.ItemSketchStringHasher{}, nil)
	assert.NoError(t, err)

	err = sketch.UpdateMany("a", 5)
	assert.NoError(t, err)
	err = sketch.UpdateMany("b", 3)
	assert.NoError(t, err)
	err = sketch.Update("c")
	assert.NoError(t, err)
	err = sketch.UpdateMany("d", 2)
	assert.NoError(t, err)

	// Test existing items
	testItems := []string{"a", "b", "c", "d"}
	for _, item := range testItems {
		expectedEst, err := sketch.GetEstimate(item)
		assert.NoError(t, err)
		expectedLower, err := sketch.GetLowerBound(item)
		assert.NoError(t, err)
		expectedUpper, err := sketch.GetUpperBound(item)
		assert.NoError(t, err)

		est, lower, upper, err := sketch.frequencies(item)
		assert.NoError(t, err)

		assert.Equal(t, expectedEst, est, "Estimate mismatch for item %s", item)
		assert.Equal(t, expectedLower, lower, "Lower bound mismatch for item %s", item)
		assert.Equal(t, expectedUpper, upper, "Upper bound mismatch for item %s", item)
	}

	// Test non-existing item
	nonExistingItem := "z"
	expectedEst, err := sketch.GetEstimate(nonExistingItem)
	assert.NoError(t, err)
	expectedLower, err := sketch.GetLowerBound(nonExistingItem)
	assert.NoError(t, err)
	expectedUpper, err := sketch.GetUpperBound(nonExistingItem)
	assert.NoError(t, err)

	est, lower, upper, err := sketch.frequencies(nonExistingItem)
	assert.NoError(t, err)

	assert.Equal(t, expectedEst, est, "Estimate mismatch for non-existing item")
	assert.Equal(t, expectedLower, lower, "Lower bound mismatch for non-existing item")
	assert.Equal(t, expectedUpper, upper, "Upper bound mismatch for non-existing item")
}

func BenchmarkItemSketch(b *testing.B) {
	sketch, err := NewFrequencyItemsSketch[int64](128, 8, common.ItemSketchLongHasher{}, nil)
	assert.NoError(b, err)
	for i := 0; i < b.N; i++ {
		err := sketch.Update(int64(i))
		assert.NoError(b, err)
	}
}

var benchmarkItemsSketchToSliceSink []byte

func BenchmarkItemsSketchToSlice(b *testing.B) {
	benchmarkItemsSketchToSlice(
		b,
		"int64",
		common.ItemSketchLongHasher{},
		common.ItemSketchLongSerDe{},
		func(index int) int64 { return int64(index) },
	)
	benchmarkItemsSketchToSlice(
		b,
		"string",
		common.ItemSketchStringHasher{},
		common.ItemSketchStringSerDe{},
		func(index int) string { return "item-" + strconv.Itoa(index) },
	)
}

func benchmarkItemsSketchToSlice[C comparable](
	b *testing.B,
	itemType string,
	hasher common.ItemSketchHasher[C],
	serde common.ItemSketchSerde[C],
	itemAt func(int) C,
) {
	for _, mapSize := range []int{64, 256, 1024} {
		activeItems := mapSize * 3 / 4
		b.Run(itemType+"/items="+strconv.Itoa(activeItems), func(b *testing.B) {
			sketch, err := NewFrequencyItemsSketchWithMaxMapSize(mapSize, hasher, serde)
			if err != nil {
				b.Fatal(err)
			}
			for index := 0; index < activeItems; index++ {
				if err := sketch.UpdateMany(itemAt(index), int64(index+1)); err != nil {
					b.Fatal(err)
				}
			}

			serialized, err := sketch.ToSlice()
			if err != nil {
				b.Fatal(err)
			}
			benchmarkItemsSketchToSliceSink = serialized
			b.SetBytes(int64(len(serialized)))
			b.ReportAllocs()
			b.ResetTimer()

			for iteration := 0; iteration < b.N; iteration++ {
				serialized, err = sketch.ToSlice()
				if err != nil {
					b.Fatal(err)
				}
				benchmarkItemsSketchToSliceSink = serialized
			}
		})
	}
}

func generateTestRowItems(n int) []RowItem[string] {
	items := make([]RowItem[string], n)
	for i := 0; i < n; i++ {
		est := rand.Int63n(10000)
		items[i] = newRowItem(
			"item"+string(rune('a'+i%26)),
			est,
			est+100,
			est-100,
		)
	}
	return items
}

func BenchmarkSortSliceRow(b *testing.B) {
	sizes := []int{10, 100, 1000, 10000}

	for _, size := range sizes {
		b.Run("size="+strconv.Itoa(size), func(b *testing.B) {
			original := generateTestRowItems(size)

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				rowList := make([]RowItem[string], len(original))
				copy(rowList, original)

				sort.Slice(rowList, func(i, j int) bool {
					return rowList[i].est > rowList[j].est
				})
			}
		})
	}
}

func BenchmarkSlicesSortFuncRow(b *testing.B) {
	sizes := []int{10, 100, 1000, 10000}

	for _, size := range sizes {
		b.Run("size="+strconv.Itoa(size), func(b *testing.B) {
			original := generateTestRowItems(size)

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				rowList := make([]RowItem[string], len(original))
				copy(rowList, original)

				slices.SortFunc(rowList, func(a, b RowItem[string]) int {
					if a.est > b.est {
						return -1
					}
					if a.est < b.est {
						return 1
					}
					return 0
				})
			}
		})
	}
}

var benchmarkItemsSketchFromSliceSink any

func BenchmarkItemsSketchFromSlice(b *testing.B) {
	benchmarkItemsSketchFromSlice(
		b,
		"int64",
		common.ItemSketchLongHasher{},
		common.ItemSketchLongSerDe{},
		func(index int) int64 { return int64(index) },
	)
	benchmarkItemsSketchFromSlice(
		b,
		"string",
		common.ItemSketchStringHasher{},
		common.ItemSketchStringSerDe{},
		func(index int) string { return "item-" + strconv.Itoa(index) },
	)
}

func benchmarkItemsSketchFromSlice[C comparable](
	b *testing.B,
	itemType string,
	hasher common.ItemSketchHasher[C],
	serde common.ItemSketchSerde[C],
	itemAt func(int) C,
) {
	for _, mapSize := range []int{64, 256, 1024} {
		activeItems := mapSize * 3 / 4
		b.Run(itemType+"/items="+strconv.Itoa(activeItems), func(b *testing.B) {
			sketch, err := NewFrequencyItemsSketchWithMaxMapSize(mapSize, hasher, serde)
			if err != nil {
				b.Fatal(err)
			}
			for index := 0; index < activeItems; index++ {
				if err := sketch.UpdateMany(itemAt(index), int64(index+1)); err != nil {
					b.Fatal(err)
				}
			}

			serialized, err := sketch.ToSlice()
			if err != nil {
				b.Fatal(err)
			}
			b.SetBytes(int64(len(serialized)))
			b.ReportAllocs()
			b.ResetTimer()

			for iteration := 0; iteration < b.N; iteration++ {
				restored, err := NewFrequencyItemsSketchFromSlice(serialized, hasher, serde)
				if err != nil {
					b.Fatal(err)
				}
				benchmarkItemsSketchFromSliceSink = restored
			}
		})
	}
}
