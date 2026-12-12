// Package web serves the user interface and the machine-readable API description.
package web

import (
	_ "embed"
	"net/http"

	"github.com/gin-gonic/gin"
)

//go:embed index.html
var page []byte

//go:embed openapi.json
var openAPI []byte

// Register adds the routes.
func Register(r gin.IRouter) {
	r.GET("/", func(c *gin.Context) { c.Data(http.StatusOK, "text/html; charset=utf-8", page) })
	r.GET("/openapi.json", func(c *gin.Context) { c.Data(http.StatusOK, "application/json", openAPI) })
}
