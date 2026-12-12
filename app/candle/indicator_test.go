package candle

import (
	"encoding/json"
	"math"
	"os"
	"testing"
)

type recorded struct {
	Candles [][2]any                                 `json:"candles"`
	Want    map[string]map[string]map[string]float64 `json:"want"`
}

// The expected values were returned by the API for the same candles.
func TestIndicatorsMatchAPI(t *testing.T) {
	raw, err := os.ReadFile("testdata/api_values.json")
	if err != nil {
		t.Fatal(err)
	}
	var sets map[string]recorded
	if err := json.Unmarshal(raw, &sets); err != nil {
		t.Fatal(err)
	}
	specs := []Spec{
		{Name: "sma", Period: 20},
		{Name: "ema", Period: 20},
		{Name: "rsi", Period: 14},
		{Name: "macd", Fast: 12, Slow: 26, Signal: 9},
		{Name: "bbands", Period: 20, StdDev: 2},
		{Name: "roc", Period: 10},
	}
	for set, data := range sets {
		for _, spec := range specs {
			t.Run(set+" "+spec.Name, func(t *testing.T) {
				ind, err := New(spec)
				if err != nil {
					t.Fatal(err)
				}
				// Start as late as a warm-up would, so History is checked too.
				need := spec.History() + len(data.Want[spec.Name])
				compared := 0
				for _, c := range data.Candles[len(data.Candles)-need:] {
					ind.Update(c[1].(float64))
					for output, want := range data.Want[spec.Name][c[0].(string)] {
						got, ok := ind.Value(output)
						// The API rounds to 5 or more decimals, which matters only for values near zero.
						if tolerance := math.Max(math.Abs(want)*0.001, 2e-5); !ok || math.Abs(got-want) > tolerance {
							t.Errorf("%s %s = %v (%v), want %v", c[0], output, got, ok, want)
						}
						compared++
					}
				}
				if compared == 0 {
					t.Fatal("nothing was compared")
				}
			})
		}
	}
}

func TestIndicatorHasNoValueWhileWarmingUp(t *testing.T) {
	tests := []struct {
		spec  Spec
		first int // candles needed for the first value
	}{
		{Spec{Name: "sma", Period: 3}, 3},
		{Spec{Name: "ema", Period: 3}, 3},
		{Spec{Name: "rsi", Period: 3}, 4},
		{Spec{Name: "roc", Period: 3}, 4},
		{Spec{Name: "bbands", Period: 3, StdDev: 2}, 3},
		{Spec{Name: "macd", Fast: 2, Slow: 4, Signal: 2}, 4},
	}
	for _, tt := range tests {
		ind, err := New(tt.spec)
		if err != nil {
			t.Fatal(err)
		}
		for i := 1; i <= tt.first; i++ {
			ind.Update(float64(10 + i))
			if _, ok := ind.Value(tt.spec.Name); ok != (i == tt.first) {
				t.Errorf("%s after %d candles: has value = %v", tt.spec.Name, i, ok)
			}
		}
	}
}
