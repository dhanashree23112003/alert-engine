// Package controller serves backtests.
package controller

import (
	"context"
	"fmt"
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"

	"alert-engine/app/daily/service"
	"alert-engine/app/httpserver"
	"alert-engine/app/rule"
)

// Rules finds rules.
type Rules interface {
	Get(ctx context.Context, userID, id string) (*rule.Rule, error)
}

type firing struct {
	Symbol      string         `json:"symbol"`
	TriggeredAt string         `json:"triggered_at"`
	Values      map[string]any `json:"values"`
}

// Register adds the route.
func Register(r gin.IRouter, rules Rules, source service.Loader) {
	r.GET("/users/:user_id/rules/:rule_id/backtest", func(c *gin.Context) { backtest(c, rules, source) })
}

func backtest(c *gin.Context, rules Rules, source service.Loader) {
	days, err := strconv.Atoi(c.DefaultQuery("days", "30"))
	if err != nil || days < 1 || days > service.MaxDays {
		httpserver.BadRequest(c, fmt.Sprintf("days: must be a whole number from 1 to %d", service.MaxDays))
		return
	}
	r, err := rules.Get(c.Request.Context(), c.Param("user_id"), c.Param("rule_id"))
	if err != nil {
		httpserver.Fail(c, err)
		return
	}
	firings, err := service.Backtest(c.Request.Context(), source, r, days)
	if err != nil {
		httpserver.Fail(c, err)
		return
	}
	out := make([]firing, len(firings))
	for i, f := range firings {
		out[i] = firing{f.Symbol, f.Date, f.Values}
	}
	c.JSON(http.StatusOK, gin.H{"alerts": out})
}
