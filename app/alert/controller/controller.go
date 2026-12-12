// Package controller serves the alerts API.
package controller

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"alert-engine/app/alert"
	"alert-engine/app/httpserver"
)

// Alerts finds saved alerts.
type Alerts interface {
	Since(ctx context.Context, userID string, since time.Time) ([]alert.Alert, error)
}

type response struct {
	AlertID     string         `json:"alert_id"`
	RuleID      string         `json:"rule_id"`
	Symbol      string         `json:"symbol"`
	TriggeredAt string         `json:"triggered_at"`
	ReceivedAt  string         `json:"received_at,omitempty"`
	DetectedAt  string         `json:"detected_at"`
	Values      map[string]any `json:"values"`
}

// Register adds the routes.
func Register(r gin.IRouter, alerts Alerts) {
	r.GET("/users/:user_id/alerts", func(c *gin.Context) { list(c, alerts) })
}

func list(c *gin.Context, alerts Alerts) {
	var since time.Time
	if raw := c.Query("since"); raw != "" {
		var err error
		// An unescaped + in a query string arrives as a space.
		if since, err = time.Parse(time.RFC3339, strings.ReplaceAll(raw, " ", "+")); err != nil {
			httpserver.BadRequest(c, fmt.Sprintf("since: %q must be an RFC 3339 time, for example 2026-12-12T15:00:00Z", raw))
			return
		}
	}
	found, err := alerts.Since(c.Request.Context(), c.Param("user_id"), since)
	if err != nil {
		httpserver.Fail(c, err)
		return
	}
	out := make([]response, len(found))
	for i, a := range found {
		out[i] = response{
			AlertID: a.ID, RuleID: a.RuleID, Symbol: a.Symbol, Values: a.Values,
			TriggeredAt: httpserver.FormatTime(a.TriggeredAt), DetectedAt: httpserver.FormatTime(a.DetectedAt),
		}
		if !a.ReceivedAt.IsZero() {
			out[i].ReceivedAt = httpserver.FormatTime(a.ReceivedAt)
		}
	}
	c.JSON(http.StatusOK, gin.H{"alerts": out})
}
