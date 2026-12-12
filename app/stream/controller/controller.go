// Package controller serves POST /eval/ticks.
package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"alert-engine/app/httpserver"
	"alert-engine/app/rule"
	"alert-engine/app/stream"
	"alert-engine/app/stream/stats"
)

// maxBody is room for over 100000 ticks. Anyone can call this endpoint, so it must not be able to fill the memory.
const maxBody = 16 << 20

// Engine checks ticks against rules.
type Engine interface {
	Apply(ctx context.Context, ticks []stream.Tick) error
	Stats() *stats.Stats
}

// Register adds the route. It is public, as the brief asks; it only reaches EVAL: symbols.
func Register(r gin.IRouter, engine Engine) {
	r.POST("/eval/ticks", func(c *gin.Context) { ticks(c, engine) })
}

type request struct {
	Ticks []struct {
		Symbol    string   `json:"symbol"`
		Price     *float64 `json:"price"`
		Timestamp string   `json:"timestamp"`
	} `json:"ticks"`
}

func ticks(c *gin.Context, engine Engine) {
	received := time.Now()
	var in request
	if err := json.NewDecoder(http.MaxBytesReader(c.Writer, c.Request.Body, maxBody)).Decode(&in); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			httpserver.BadRequest(c, fmt.Sprintf("body: must be at most %d bytes; send the ticks in several requests", maxBody))
			return
		}
		httpserver.BadRequest(c, `body: must be {"ticks": [{"symbol", "price", "timestamp"}]}: `+err.Error())
		return
	}
	batch, err := in.parse(received)
	if err == nil && len(batch) > 0 {
		engine.Stats().Received.Add(int64(len(batch)))
		err = engine.Apply(c.Request.Context(), batch)
	}
	if err != nil {
		httpserver.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"accepted": len(batch)})
}

func (r request) parse(received time.Time) ([]stream.Tick, error) {
	if r.Ticks == nil {
		return nil, rule.Invalid("ticks", "is required and must be an array")
	}
	out := make([]stream.Tick, len(r.Ticks))
	for i, t := range r.Ticks {
		at := fmt.Sprintf("ticks[%d]", i)
		if !rule.IsEval(t.Symbol) || t.Symbol == rule.EvalPrefix {
			return nil, rule.Invalid(at+".symbol", "%q must start with %s", t.Symbol, rule.EvalPrefix)
		}
		if t.Price == nil {
			return nil, rule.Invalid(at+".price", "is required")
		}
		when, err := time.Parse(time.RFC3339, strings.TrimSpace(t.Timestamp))
		if err != nil {
			return nil, rule.Invalid(at+".timestamp", "%q must be an RFC 3339 time, for example 2026-12-12T15:00:00.120Z", t.Timestamp)
		}
		out[i] = stream.Tick{Symbol: t.Symbol, Price: *t.Price, Time: when.UTC(), Received: received}
	}
	return out, nil
}
