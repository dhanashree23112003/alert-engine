// Package controller serves the rules API.
package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/gin-gonic/gin"

	"alert-engine/app/httpserver"
	"alert-engine/app/rule"
)

const maxBody = 1 << 20

// Rules manages rules.
type Rules interface {
	Create(ctx context.Context, userID string, body []byte) (*rule.Rule, error)
	List(ctx context.Context, userID string) ([]*rule.Rule, error)
	Delete(ctx context.Context, userID, id string) error
}

type response struct {
	RuleID    string          `json:"rule_id"`
	Name      string          `json:"name"`
	Symbols   []string        `json:"symbols"`
	Condition json.RawMessage `json:"condition"`
	CheckedOn string          `json:"checked_on"`
	CreatedAt string          `json:"created_at"`
}

// Register adds the routes.
func Register(r gin.IRouter, rules Rules) {
	r.POST("/users/:user_id/rules", func(c *gin.Context) { create(c, rules) })
	r.GET("/users/:user_id/rules", func(c *gin.Context) { list(c, rules) })
	r.DELETE("/users/:user_id/rules/:rule_id", func(c *gin.Context) { remove(c, rules) })
}

func create(c *gin.Context, rules Rules) {
	body, err := io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, maxBody))
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		httpserver.BadRequest(c, fmt.Sprintf("body: must be at most %d bytes", maxBody))
		return
	}
	if err != nil {
		httpserver.BadRequest(c, "body: could not be read")
		return
	}
	created, err := rules.Create(c.Request.Context(), c.Param("user_id"), body)
	if err != nil {
		httpserver.Fail(c, err)
		return
	}
	c.JSON(http.StatusCreated, gin.H{"rule_id": created.ID})
}

func list(c *gin.Context, rules Rules) {
	found, err := rules.List(c.Request.Context(), c.Param("user_id"))
	if err != nil {
		httpserver.Fail(c, err)
		return
	}
	out := make([]response, len(found))
	for i, r := range found {
		checkedOn := "ticks"
		if r.Daily() {
			checkedOn = "daily candles"
		}
		out[i] = response{r.ID, r.Name, r.Symbols, r.Source, checkedOn, httpserver.FormatTime(r.CreatedAt)}
	}
	c.JSON(http.StatusOK, gin.H{"rules": out})
}

func remove(c *gin.Context, rules Rules) {
	if err := rules.Delete(c.Request.Context(), c.Param("user_id"), c.Param("rule_id")); err != nil {
		httpserver.Fail(c, err)
		return
	}
	c.Status(http.StatusNoContent)
}
