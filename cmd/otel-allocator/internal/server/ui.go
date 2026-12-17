// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"embed"
	"net/http"
	"net/url"
	"strings"

	"github.com/gin-gonic/gin"
)

// UIPath is where the debug UI is served.
const UIPath = "/debug/ui/"

// UIAPIPrefix is the prefix of the read-only JSON endpoints behind the debug UI.
const UIAPIPrefix = "/api/v1/debug/"

//go:embed ui/index.html ui/app.css ui/app.js
var uiFiles embed.FS

// uiCSP keeps the UI to its own origin; inline styles carry bar widths.
const uiCSP = "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'"

// uiRedirects maps the server-rendered debug pages to the equivalent UI view.
var uiRedirects = map[string]func(q url.Values) string{
	"/":                     func(url.Values) string { return "#/overview" },
	"/debug/targets":        func(url.Values) string { return "#/targets" },
	"/debug/jobs":           func(url.Values) string { return "#/jobs" },
	"/jobs":                 func(url.Values) string { return "#/jobs" },
	"/debug/scrape_configs": func(url.Values) string { return "#/config" },
	"/scrape_configs":       func(url.Values) string { return "#/config" },
	"/debug/collector":      func(q url.Values) string { return uiDetail("collector", "collectors", q.Get("collector_id")) },
	"/debug/job":            func(q url.Values) string { return uiDetail("job", "jobs", q.Get("job_id")) },
	"/debug/target":         func(q url.Values) string { return uiDetail("target", "targets", q.Get("target_hash")) },
}

func uiDetail(view, list, id string) string {
	if id == "" {
		return "#/" + list
	}
	return "#/" + view + "/" + url.PathEscape(id)
}

// uiRedirect sends browsers from the old debug pages to the UI. Other clients keep the old behaviour.
func (*Server) uiRedirect(c *gin.Context) {
	if c.Request.Method != http.MethodGet || !strings.Contains(c.Request.Header.Get("Accept"), "text/html") {
		return
	}
	target, ok := uiRedirects[c.Request.URL.Path]
	if !ok {
		return
	}
	// Set Location directly: http.Redirect would clean the fragment as a path.
	c.Header("Location", UIPath+target(c.Request.URL.Query()))
	c.AbortWithStatus(http.StatusFound)
}

func (s *Server) registerUI(router *gin.Engine) {
	router.GET(UIPath, serveUIFile("ui/index.html", "text/html; charset=utf-8"))
	router.GET(UIPath+"app.js", serveUIFile("ui/app.js", "text/javascript; charset=utf-8"))
	router.GET(UIPath+"app.css", serveUIFile("ui/app.css", "text/css; charset=utf-8"))

	api := router.Group(UIAPIPrefix)
	api.GET("status", s.uiStatus)
	api.GET("collectors", s.uiCollectors)
	api.GET("collector", s.uiCollector)
	api.GET("targets", s.uiTargets)
	api.GET("target", s.uiTarget)
	api.GET("jobs", s.uiJobs)
	api.GET("job", s.uiJob)
	api.GET("groups", s.uiGroups)
	api.GET("moves", s.uiMoves)
	api.GET("scrape_configs", s.uiScrapeConfigs)
}

func serveUIFile(name, contentType string) gin.HandlerFunc {
	body, err := uiFiles.ReadFile(name)
	if err != nil {
		panic(err)
	}
	return func(c *gin.Context) {
		c.Header("Content-Security-Policy", uiCSP)
		c.Header("X-Content-Type-Options", "nosniff")
		c.Header("Cache-Control", "no-cache")
		c.Data(http.StatusOK, contentType, body)
	}
}
