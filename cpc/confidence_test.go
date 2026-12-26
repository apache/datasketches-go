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

package cpc

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestConfidenceBoundsMatchJava(t *testing.T) {
	type bounds struct{ lb, ub float64 }
	tests := []struct {
		lgK  int
		hip  [3]bounds // kappa 1, 2, 3
		icon [3]bounds
	}{
		{
			lgK:  4,
			hip:  [3]bounds{{103.9663, 140}, {89.3169, 162}, {76.6792, 187}},
			icon: [3]bounds{{100.2096, 142}, {84.2671, 169}, {70.8579, 201}},
		},
		{
			lgK:  8,
			hip:  [3]bounds{{2562.1889, 2758}, {2469.2533, 2861}, {2379.8753, 2967}},
			icon: [3]bounds{{2565.2135, 2798}, {2456.4419, 2914}, {2345.9437, 3043}},
		},
		{
			lgK:  11,
			hip:  [3]bounds{{20403.4479, 20941}, {20140.1622, 21212}, {19876.4020, 21487}},
			icon: [3]bounds{{20483.2346, 21124}, {20173.5998, 21449}, {19868.6987, 21770}},
		},
		{
			lgK:  14,
			hip:  [3]bounds{{162249.1475, 163747}, {161502.0992, 164499}, {160751.6177, 165258}},
			icon: [3]bounds{{162412.0055, 164181}, {161534.8843, 165072}, {160655.8248, 165955}},
		},
	}

	for _, tt := range tests {
		t.Run(fmt.Sprintf("lgK=%d", tt.lgK), func(t *testing.T) {
			sketch, err := NewCpcSketchWithDefault(tt.lgK)
			assert.NoError(t, err)
			for i := 0; i < 10<<tt.lgK; i++ {
				assert.NoError(t, sketch.UpdateInt64(int64(i)))
			}
			union, err := NewCpcUnionSketchWithDefault(tt.lgK)
			assert.NoError(t, err)
			assert.NoError(t, union.Update(sketch))
			merged, err := union.GetResult()
			assert.NoError(t, err)

			for i := range 3 {
				kappa := i + 1
				assert.InDelta(t, tt.hip[i].lb, sketch.GetLowerBound(kappa), 1e-4, "HIP lower bound, kappa %d", kappa)
				assert.Equal(t, tt.hip[i].ub, sketch.GetUpperBound(kappa), "HIP upper bound, kappa %d", kappa)
				assert.InDelta(t, tt.icon[i].lb, merged.GetLowerBound(kappa), 1e-4, "ICON lower bound, kappa %d", kappa)
				assert.Equal(t, tt.icon[i].ub, merged.GetUpperBound(kappa), "ICON upper bound, kappa %d", kappa)
			}
		})
	}
}
