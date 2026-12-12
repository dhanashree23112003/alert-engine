package httpserver

import (
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"

	"alert-engine/app/rule"
)

// BadRequest answers 400 with a reason that says what to fix.
func BadRequest(c *gin.Context, reason string) {
	c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{"error": reason})
}

// Fail answers with the status that fits the error. Details of unexpected errors go to the log only.
func Fail(c *gin.Context, err error) {
	var invalid *rule.ValidationError
	switch {
	case errors.As(err, &invalid):
		BadRequest(c, invalid.Reason)
	case errors.Is(err, rule.ErrNotFound):
		c.AbortWithStatusJSON(http.StatusNotFound, gin.H{"error": "no such rule for this user"})
	default:
		slog.ErrorContext(c.Request.Context(), "request failed", "path", c.Request.URL.Path, "error", err)
		c.AbortWithStatusJSON(http.StatusInternalServerError, gin.H{"error": "internal error"})
	}
}

// FormatTime formats a time as RFC 3339 in UTC with milliseconds, or microseconds when there are any.
func FormatTime(t time.Time) string {
	if t.Nanosecond()%int(time.Millisecond) == 0 {
		return t.UTC().Format("2006-01-02T15:04:05.000Z07:00")
	}
	return t.UTC().Format("2006-01-02T15:04:05.000000Z07:00")
}
