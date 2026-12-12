// Package stream holds the types shared by the parts that check rules on every tick.
package stream

import (
	"time"

	"alert-engine/app/alert"
	"alert-engine/app/candle"
)

// Tick is one price update.
type Tick struct {
	Symbol string
	Price  float64
	// Time decides which candle the price belongs to. The live stream only gives the minute.
	Time time.Time
	// Received is when the tick arrived. For a live tick that is the moment of the price.
	Received time.Time
}

// FeedStatus describes the live price stream.
type FeedStatus struct {
	State       string // connected, connecting, idle without live symbols, or off without an API key
	Connections int64
	LastTick    time.Time // when the latest live tick arrived, or zero
	Depths      []int     // ticks waiting in each queue
	Capacity    int       // of one queue
}

// State is everything saved about a symbol.
type State struct {
	Last    *Tick
	Candles map[string][]candle.Candle // closed candles by interval, oldest first
	Active  map[string]bool            // by rule ID: whether the condition held at the last check
}

// RuleState says whether a rule's condition holds for a symbol.
type RuleState struct {
	RuleID, Symbol string
	Active         bool
}

// ClosedCandle is a candle that has just closed.
type ClosedCandle struct {
	Symbol, Interval string
	candle.Candle
}

// Prune says that candles before a time are no longer needed.
type Prune struct {
	Symbol, Interval string
	Before           time.Time
}

// Changes is what a batch of ticks changed. It is saved as a whole or not at all.
type Changes struct {
	Last    []Tick
	Candles []ClosedCandle
	Prune   []Prune
	States  []RuleState
	Alerts  []alert.Alert
}

// Warmup asks for the candles before a symbol's first live tick.
type Warmup struct {
	Symbol, Interval string
	Count            int
	// Before is the start of the first candle the engine builds itself.
	Before time.Time
}
