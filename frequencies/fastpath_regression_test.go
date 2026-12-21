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
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/apache/datasketches-go/common"
	"github.com/apache/datasketches-go/internal"
)

func fpMustLongsToString(t *testing.T, sk *LongsSketch) string {
	t.Helper()
	s, err := sk.ToString()
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func fpRefLongsToString(s *LongsSketch) string {
	var sb strings.Builder
	flags := 0
	if s.IsEmpty() {
		flags = _EMPTY_FLAG_MASK
	}
	fmt.Fprintf(&sb, "%d,%d,%d,%d,%d,%d,", _SER_VER, internal.FamilyEnum.Frequency.Id, s.lgMaxMapSize, flags, s.streamWeight, s.offset)
	fmt.Fprintf(&sb, "%d,%d,", s.hashMap.numActive, len(s.hashMap.keys))
	for i := range s.hashMap.keys {
		if s.hashMap.states[i] != 0 {
			fmt.Fprintf(&sb, "%d,%d,", s.hashMap.keys[i], s.hashMap.values[i])
		}
	}
	return sb.String()
}

func fpRefItemsToString[C comparable](i *ItemsSketch[C]) string {
	var sb strings.Builder
	flags := 0
	if i.IsEmpty() {
		flags = _EMPTY_FLAG_MASK
	}
	fmt.Fprintf(&sb, "%d,%d,%d,%d,%d,%d,", _SER_VER, internal.FamilyEnum.Frequency.Id, i.lgMaxMapSize, flags, i.streamWeight, i.offset)
	fmt.Fprintf(&sb, "%d,%d,", i.hashMap.numActive, len(i.hashMap.keys))
	for slot := range i.hashMap.keys {
		if i.hashMap.states[slot] != 0 {
			fmt.Fprintf(&sb, "%v,%d,", i.hashMap.keys[slot], i.hashMap.values[slot])
		}
	}
	return sb.String()
}

func fpRefSortLongs(s *LongsSketch, threshold int64, et errorType) []Row {
	rows := make([]Row, 0, s.hashMap.numActive)
	it := s.hashMap.iterator()
	for it.next() {
		est, lb, ub, _ := s.frequencies(it.getKey())
		if (et == ErrorTypeEnum.NoFalseNegatives && ub > threshold) || (et != ErrorTypeEnum.NoFalseNegatives && lb > threshold) {
			rows = append(rows, newRow(it.getKey(), est, ub, lb))
		}
	}
	slices.SortFunc(rows, func(a, b Row) int {
		if a.est > b.est {
			return -1
		}
		if a.est < b.est {
			return 1
		}
		return 0
	})
	return rows
}

func fpRefSortItems[C comparable](i *ItemsSketch[C], threshold int64, et errorType) []RowItem[C] {
	rows := make([]RowItem[C], 0, i.hashMap.numActive)
	it := i.hashMap.iterator()
	for it.next() {
		est, lb, ub, _ := i.frequencies(it.getKey())
		if (et == ErrorTypeEnum.NoFalseNegatives && ub > threshold) || (et != ErrorTypeEnum.NoFalseNegatives && lb > threshold) {
			rows = append(rows, newRowItem[C](it.getKey(), est, ub, lb))
		}
	}
	slices.SortFunc(rows, func(a, b RowItem[C]) int {
		if a.est > b.est {
			return -1
		}
		if a.est < b.est {
			return 1
		}
		return 0
	})
	return rows
}

func TestFrequentToStringFastPath(t *testing.T) {
	ls, _ := NewLongsSketch(6, 3)
	for i := int64(-40); i < 60; i++ {
		_ = ls.UpdateMany(i*37, (i%97+97)%97+1)
	}
	if got, want := fpMustLongsToString(t, ls), fpRefLongsToString(ls); got != want {
		t.Fatalf("Longs ToString mismatch")
	}
	if got, want := ls.String(), fmt.Sprintf("FrequentLongsSketch:\n  Stream Length    : %d\n  Max Error Offset : %d\nReversePurgeLongHashMap:\n  %12s:%11s%20s %s\n", ls.streamWeight, ls.offset, "Index", "States", "Values", "Keys")+fpRefLongMap(ls); got != want {
		t.Fatalf("Longs String mismatch")
	}
	isk, _ := NewFrequencyItemsSketchWithMaxMapSize[string](64, common.ItemSketchStringHasher{}, common.ItemSketchStringSerDe{})
	for i := 0; i < 50; i++ {
		_ = isk.UpdateMany("k"+strconv.Itoa(i%17), int64(i%9))
	}
	got, _ := isk.ToString()
	if want := fpRefItemsToString(isk); got != want {
		t.Fatalf("Items ToString mismatch")
	}
}

func fpRefLongMap(s *LongsSketch) string {
	var sb strings.Builder
	for i := range s.hashMap.keys {
		if s.hashMap.states[i] > 0 {
			fmt.Fprintf(&sb, "  %12d:%11d%20d %d\n", i, s.hashMap.states[i], s.hashMap.values[i], s.hashMap.keys[i])
		}
	}
	return sb.String()
}

func TestFrequentSelectiveOrdering(t *testing.T) {
	ls, _ := NewLongsSketchWithMaxMapSize(256)
	for i := int64(0); i < 500; i++ {
		_ = ls.UpdateMany(i%137, i%5+1)
	}
	for _, et := range []errorType{ErrorTypeEnum.NoFalseNegatives, ErrorTypeEnum.NoFalsePositives} {
		base := ls.GetMaximumError()
		for _, th := range []int64{0, 1, 2, 4, base, base + 1} {
			got, _ := ls.GetFrequentItemsWithThreshold(th, et)
			want := fpRefSortLongs(ls, max(th, base), et)
			if len(got) != len(want) {
				t.Fatalf("longs len mismatch th=%d", th)
			}
			for i := range got {
				if got[i] != want[i] {
					t.Fatalf("longs row mismatch th=%d i=%d", th, i)
				}
			}
		}
	}
	isk, _ := NewFrequencyItemsSketchWithMaxMapSize[string](256, common.ItemSketchStringHasher{}, common.ItemSketchStringSerDe{})
	for i := 0; i < 500; i++ {
		_ = isk.UpdateMany("item-"+strconv.Itoa(i%137), int64(i%5+1))
	}
	for _, et := range []errorType{ErrorTypeEnum.NoFalseNegatives, ErrorTypeEnum.NoFalsePositives} {
		base := isk.GetMaximumError()
		for _, th := range []int64{0, 1, 2, 4, base, base + 1} {
			got, _ := isk.GetFrequentItemsWithThreshold(th, et)
			want := fpRefSortItems(isk, max(th, base), et)
			if len(got) != len(want) {
				t.Fatalf("items len mismatch th=%d", th)
			}
			for i := range got {
				if got[i] != want[i] {
					t.Fatalf("items row mismatch th=%d i=%d", th, i)
				}
			}
		}
	}
}

func TestFrequentFromStringFastFallback(t *testing.T) {
	sk, _ := NewLongsSketch(6, 3)
	for i := int64(0); i < 40; i++ {
		_ = sk.UpdateMany(i*11, i%7+1)
	}
	canon := fpMustLongsToString(t, sk)
	slow, err := newLongsSketchFromStringSlow(canon)
	if err != nil {
		t.Fatal(err)
	}
	fast, err := NewLongsSketchFromString(canon)
	if err != nil {
		t.Fatal(err)
	}
	if fpMustLongsToString(t, fast) != fpMustLongsToString(t, slow) {
		t.Fatal("FromString state mismatch")
	}
	for _, bad := range []string{"", ",", canon + ",,", canon + "x", strings.Replace(canon, ",", ",,", 1)} {
		_, ef := NewLongsSketchFromString(bad)
		_, es := newLongsSketchFromStringSlow(bad)
		if (ef == nil) != (es == nil) || (ef != nil && ef.Error() != es.Error()) {
			t.Fatalf("malformed %q error mismatch: %v vs %v", bad, ef, es)
		}
	}
}

func TestFrequentFromSliceLayout(t *testing.T) {
	isk, _ := NewFrequencyItemsSketchWithMaxMapSize[string](64, common.ItemSketchStringHasher{}, common.ItemSketchStringSerDe{})
	for i := 0; i < 40; i++ {
		_ = isk.UpdateMany("key-"+strconv.Itoa(i), int64(i%11+1))
	}
	raw, _ := isk.ToSlice()
	got, err := NewFrequencyItemsSketchFromSlice[string](raw, common.ItemSketchStringHasher{}, common.ItemSketchStringSerDe{})
	if err != nil {
		t.Fatal(err)
	}
	ref, _ := NewFrequencyItemsSketch[string](6, int(raw[_LG_CUR_MAP_SIZE_BYTE]), common.ItemSketchStringHasher{}, common.ItemSketchStringSerDe{})
	ref.streamWeight = 0
	ref.offset = int64(binary.LittleEndian.Uint64(raw[24:]))
	active := extractActiveItems(int64(binary.LittleEndian.Uint64(raw[8:])))
	items, _ := common.ItemSketchStringSerDe{}.DeserializeManyFromSlice(raw[32+(active<<3):], 0, active)
	for j := 0; j < active; j++ {
		count := int64(binary.LittleEndian.Uint64(raw[32+(j<<3):]))
		_ = ref.UpdateMany(items[j], count)
	}
	ref.streamWeight = int64(binary.LittleEndian.Uint64(raw[16:]))
	if got.hashMap.numActive != ref.hashMap.numActive || got.streamWeight != ref.streamWeight || got.offset != ref.offset {
		t.Fatal("FromSlice summary mismatch")
	}
	for i := range ref.hashMap.keys {
		if got.hashMap.keys[i] != ref.hashMap.keys[i] || got.hashMap.values[i] != ref.hashMap.values[i] || got.hashMap.states[i] != ref.hashMap.states[i] {
			t.Fatalf("FromSlice slot %d mismatch", i)
		}
	}
}

func TestFrequentNaNKeyQuery(t *testing.T) {
	sk, _ := NewFrequencyItemsSketchWithMaxMapSize[float64](64, common.ItemSketchDoubleHasher{}, common.ItemSketchDoubleSerDe{})
	nan := math.NaN()
	for i := 0; i < 80; i++ {
		_ = sk.UpdateMany([]float64{nan, 1.5, -2.5, 0}[i%4], int64(i%6+1))
	}
	base := sk.GetMaximumError()
	for _, et := range []errorType{ErrorTypeEnum.NoFalseNegatives, ErrorTypeEnum.NoFalsePositives} {
		for _, th := range []int64{0, 1, base, base + 1} {
			got, _ := sk.GetFrequentItemsWithThreshold(th, et)
			want := fpRefSortItems(sk, max(th, base), et)
			if len(got) != len(want) {
				t.Fatal("NaN query len mismatch")
			}
			for i := range got {
				if got[i].est != want[i].est || got[i].ub != want[i].ub || got[i].lb != want[i].lb ||
					math.Float64bits(got[i].item) != math.Float64bits(want[i].item) {
					t.Fatal("NaN query row mismatch")
				}
			}
		}
	}
}
