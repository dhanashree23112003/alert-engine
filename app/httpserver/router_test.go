package httpserver

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
)

func TestRouterAnswersInJSON(t *testing.T) {
	r := NewRouter(slog.New(slog.DiscardHandler))
	r.GET("/panic", func(*gin.Context) { panic("boom") })

	tests := []struct {
		name, method, path string
		status             int
		body               string
	}{
		{"health", http.MethodGet, "/health", http.StatusOK, `{"status":"ok"}`},
		{"unknown path", http.MethodGet, "/nope", http.StatusNotFound, `{"error":"no such endpoint: GET /nope"}`},
		{"wrong method", http.MethodPost, "/health", http.StatusMethodNotAllowed, `{"error":"POST is not supported on /health"}`},
		{"panic", http.MethodGet, "/panic", http.StatusInternalServerError, `{"error":"internal error"}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			r.ServeHTTP(w, httptest.NewRequest(tt.method, tt.path, nil))
			if w.Code != tt.status || w.Body.String() != tt.body {
				t.Errorf("got %d %s, want %d %s", w.Code, w.Body, tt.status, tt.body)
			}
		})
	}
}
