package controller

import (
	"net/http"
	"time"

	"github.com/gin-gonic/gin"

	"alert-engine/app/stream"
	"alert-engine/app/stream/stats"
)

// Feed describes the live price stream.
type Feed interface {
	Status() stream.FeedStatus
}

type statsResponse struct {
	UptimeSeconds  int64              `json:"uptime_seconds"`
	TicksReceived  int64              `json:"ticks_received"`
	TicksApplied   int64              `json:"ticks_applied"`
	TicksDropped   int64              `json:"ticks_dropped"`
	TicksPerSecond float64            `json:"ticks_per_second"`
	AlertsFired    int64              `json:"alerts_fired"`
	DetectionMS    *stats.Percentiles `json:"detection_ms"`
	CommitMS       *stats.Percentiles `json:"commit_ms"`
	BatchSize      int64              `json:"batch_size"`
	MaxBatchSize   int64              `json:"max_batch_size"`
	QueueDepths    []int              `json:"queue_depths"`
	QueueCapacity  int                `json:"queue_capacity"`
	QueueFullWaits int64              `json:"queue_full_waits"`
	WebSocket      webSocket          `json:"websocket"`
}

type webSocket struct {
	State              string   `json:"state"`
	Connections        int64    `json:"connections"`
	LastTickAgeSeconds *float64 `json:"last_tick_age_seconds"`
}

// RegisterStats adds GET /stats. All numbers count from the start of the process.
func RegisterStats(r gin.IRouter, s *stats.Stats, feed Feed) {
	started := time.Now()
	r.GET("/stats", func(c *gin.Context) {
		now, live := time.Now(), feed.Status()
		out := statsResponse{
			UptimeSeconds:  int64(now.Sub(started).Seconds()),
			TicksReceived:  s.Received.Load(),
			TicksApplied:   s.Applied.Load(),
			TicksDropped:   s.Dropped.Load(),
			TicksPerSecond: s.Rate.PerSecond(now),
			AlertsFired:    s.Alerts.Load(),
			DetectionMS:    s.Detection.Percentiles(),
			CommitMS:       s.Commit.Percentiles(),
			BatchSize:      s.Batch.Load(),
			MaxBatchSize:   s.MaxBatch.Load(),
			QueueDepths:    live.Depths,
			QueueCapacity:  live.Capacity,
			QueueFullWaits: s.Waits.Load(),
			WebSocket:      webSocket{State: live.State, Connections: live.Connections},
		}
		if !live.LastTick.IsZero() {
			age := float64(now.Sub(live.LastTick).Milliseconds()) / 1000
			out.WebSocket.LastTickAgeSeconds = &age
		}
		c.JSON(http.StatusOK, out)
	})
}
