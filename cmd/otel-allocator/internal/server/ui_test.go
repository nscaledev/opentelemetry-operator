// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/common/config"
	"github.com/prometheus/common/model"
	promconfig "github.com/prometheus/prometheus/config"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/open-telemetry/opentelemetry-operator/cmd/otel-allocator/internal/allocation"
	"github.com/open-telemetry/opentelemetry-operator/cmd/otel-allocator/internal/target"
)

// fakeAllocator serves fixed assignments, so spread and grouping results are exact.
type fakeAllocator struct {
	items map[target.ItemHash]*target.Item
	cols  map[string]*allocation.Collector
}

func (*fakeAllocator) SetCollectors(map[string]*allocation.Collector)             {}
func (*fakeAllocator) SetTargets([]*target.Item)                                  {}
func (*fakeAllocator) GetTargetsForCollectorAndJob(string, string) []*target.Item { return nil }
func (f *fakeAllocator) TargetItems() map[target.ItemHash]*target.Item            { return f.items }
func (f *fakeAllocator) Collectors() map[string]*allocation.Collector             { return f.cols }

func uiItem(job, addr, collector string, i int) *target.Item {
	ls := labels.FromStrings("__address__", addr, "__meta_kubernetes_namespace", "ns", "__meta_kubernetes_pod_name", fmt.Sprintf("pod-%d", i), "shard", strconv.Itoa(i))
	return target.NewItem(job, addr, ls, collector, target.HashLabels(ls, job))
}

// uiItems builds n targets over two jobs, plus three that share the address "shared:9100".
func uiItems(n int) []*target.Item {
	var out []*target.Item
	for i := range n {
		out = append(out, uiItem([]string{"job-a", "job-b"}[i%2], fmt.Sprintf("host-%03d:9100", i), "", i))
	}
	for i := range 3 {
		out = append(out, uiItem("shards", "shared:9100", "", n+i))
	}
	return out
}

func getUI(t *testing.T, s *Server, path string, accept string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, http.NoBody)
	if accept != "" {
		req.Header.Set("Accept", accept)
	}
	w := httptest.NewRecorder()
	s.server.Handler.ServeHTTP(w, req)
	return w
}

func getData[T any](t *testing.T, s *Server, path string) T {
	t.Helper()
	w := getUI(t, s, path, "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var body struct {
		Status string `json:"status"`
		Data   T      `json:"data"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
	require.Equal(t, "success", body.Status)
	return body.Data
}

type targetsPage struct {
	Targets []uiTargetRow `json:"targets"`
	Page    page          `json:"page"`
	Sort    string        `json:"sort"`
}

// newWeightedUI runs the weighted strategy against one fake weights endpoint that answers for every collector.
func newWeightedUI(t *testing.T, items []*target.Item, weights map[target.ItemHash]int64, collectors int, opts ...Option) (*Server, allocation.Allocator) {
	t.Helper()
	fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		var out []map[string]any
		for _, it := range items {
			if v, ok := weights[it.Hash()]; ok {
				out = append(out, map[string]any{"id": it.Hash().String(), "job": it.JobName, "samples": v, "up": true})
			}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"targets": out})
	}))
	t.Cleanup(fake.Close)
	_, port, err := net.SplitHostPort(strings.TrimPrefix(fake.URL, "http://"))
	require.NoError(t, err)
	p, _ := strconv.Atoi(port)
	alloc, err := allocation.New("weighted", logger, allocation.WithStrategyConfig(allocation.StrategyConfig{Weighted: allocation.WeightedStrategyConfig{
		WeightsPort: p, PollInterval: time.Hour, PollTimeout: 5 * time.Second,
	}}))
	require.NoError(t, err)
	alloc.SetTargets(items)
	allocation.StartBackground(t.Context(), alloc)
	cols := map[string]*allocation.Collector{}
	for i := range collectors {
		name := fmt.Sprintf("col-%d", i)
		cols[name] = &allocation.Collector{Name: name, NodeName: "node", IP: "127.0.0.1"}
	}
	alloc.SetCollectors(cols)
	require.Eventually(t, func() bool {
		w := allocation.Debug(alloc).Weighted
		return w.PollRounds > 0 && w.WeightsSeen
	}, 10*time.Second, 20*time.Millisecond)
	s, err := NewServer(logger, alloc, "", opts...)
	require.NoError(t, err)
	return s, alloc
}

func uiWeights(items []*target.Item, unknown int) map[target.ItemHash]int64 {
	w := map[target.ItemHash]int64{}
	for i, it := range items[unknown:] {
		w[it.Hash()] = int64((i + 1) * 10)
	}
	return w
}

func TestUI_AssetsServed(t *testing.T) {
	s, err := NewServer(logger, &fakeAllocator{}, "")
	require.NoError(t, err)
	for path, ct := range map[string]string{UIPath: "text/html", UIPath + "app.js": "text/javascript", UIPath + "app.css": "text/css"} {
		w := getUI(t, s, path, "")
		require.Equal(t, http.StatusOK, w.Code, path)
		assert.Contains(t, w.Header().Get("Content-Type"), ct)
		assert.Contains(t, w.Header().Get("Content-Security-Policy"), "default-src 'self'")
		assert.NotContains(t, w.Body.String(), "http://", "no external resources in %s", path)
		assert.NotContains(t, w.Body.String(), "https://", "no external resources in %s", path)
	}
	w := getUI(t, s, "/debug/ui", "text/html")
	assert.Equal(t, http.StatusMovedPermanently, w.Code)
	assert.Equal(t, UIPath, w.Header().Get("Location"))
}

func TestUI_BrowserRedirects(t *testing.T) {
	s, err := NewServer(logger, &fakeAllocator{}, "")
	require.NoError(t, err)
	require.NoError(t, s.UpdateScrapeConfigResponse(map[string]*promconfig.ScrapeConfig{}))
	for path, want := range map[string]string{
		"/":                                 "#/overview",
		"/debug/targets":                    "#/targets",
		"/debug/jobs":                       "#/jobs",
		"/jobs":                             "#/jobs",
		"/scrape_configs":                   "#/config",
		"/debug/scrape_configs":             "#/config",
		"/debug/collector?collector_id=c-1": "#/collector/c-1",
		"/debug/collector":                  "#/collectors",
		"/debug/job?job_id=a%2Fb":           "#/job/a%2Fb",
		"/debug/target?target_hash=42":      "#/target/42",
	} {
		w := getUI(t, s, path, "text/html,application/xhtml+xml,*/*;q=0.8")
		assert.Equal(t, http.StatusFound, w.Code, path)
		assert.Equal(t, UIPath+want, w.Header().Get("Location"), path)
	}
}

// Machine clients do not send Accept: text/html and must see exactly what they saw before.
func TestUI_MachineEndpointsUnchanged(t *testing.T) {
	item := uiItem("job-a", "host:1", "col-0", 1)
	s, err := NewServer(logger, &fakeAllocator{items: map[target.ItemHash]*target.Item{item.Hash(): item}}, "")
	require.NoError(t, err)
	require.NoError(t, s.UpdateScrapeConfigResponse(map[string]*promconfig.ScrapeConfig{}))

	w := getUI(t, s, "/jobs", "")
	assert.Equal(t, http.StatusOK, w.Code)
	assert.JSONEq(t, `{"job-a":{"_link":"/jobs/job-a/targets"}}`, w.Body.String())
	w = getUI(t, s, "/scrape_configs", "application/json")
	assert.Equal(t, http.StatusOK, w.Code)
	assert.JSONEq(t, `{}`, w.Body.String())
	w = getUI(t, s, "/", "")
	assert.Equal(t, http.StatusOK, w.Code)
	assert.Contains(t, w.Body.String(), "OpenTelemetry Target Allocator")
	for _, p := range []string{"/readyz", "/livez", "/metrics"} {
		assert.Equal(t, http.StatusOK, getUI(t, s, p, "text/html").Code, p)
	}
}

func TestUI_NotReady(t *testing.T) {
	s, err := NewServer(logger, &fakeAllocator{}, "", WithStartupGate(), WithReadyCheck(func() bool { return false }))
	require.NoError(t, err)
	require.NoError(t, s.UpdateScrapeConfigResponse(map[string]*promconfig.ScrapeConfig{"job-a": {JobName: "job-a"}}))
	s.MarkCollectorsSynced()

	for _, p := range []string{"/readyz", "/scrape_configs", "/jobs/job-a/targets"} {
		assert.Equal(t, http.StatusServiceUnavailable, getUI(t, s, p, "").Code, p)
	}
	st := getData[struct {
		Overall string  `json:"overall"`
		Ready   uiReady `json:"ready"`
	}](t, s, UIAPIPrefix+"status")
	assert.Equal(t, "error", st.Overall)
	assert.False(t, st.Ready.Ready)
	assert.True(t, st.Ready.Gated)
	assert.True(t, st.Ready.CollectorsSynced)
	assert.False(t, st.Ready.TargetsSynced)
	require.NotNil(t, st.Ready.Settled)
	assert.False(t, *st.Ready.Settled)
	assert.Len(t, st.Ready.Waiting, 2)
	// Reading the UI does not open the gate.
	assert.Equal(t, http.StatusServiceUnavailable, getUI(t, s, "/readyz", "").Code)
}

func TestUIAPI_TargetsPagingSortFilter(t *testing.T) {
	items := uiItems(200)
	s, _ := newWeightedUI(t, items, uiWeights(items, 7), 4)

	d := getData[targetsPage](t, s, UIAPIPrefix+"targets?limit=10")
	assert.Equal(t, "weight", d.Sort, "weighted sorts heaviest first by default")
	require.Len(t, d.Targets, 10)
	assert.Equal(t, page{Offset: 0, Limit: 10, Total: 203, Filtered: 203}, d.Page)
	assert.Equal(t, int64(1960), *d.Targets[0].Weight)
	for i := 1; i < len(d.Targets); i++ {
		assert.GreaterOrEqual(t, *d.Targets[i-1].Weight, *d.Targets[i].Weight)
	}
	// The UI sends empty parameters; they mean the default.
	blank := getData[targetsPage](t, s, UIAPIPrefix+"targets?limit=10&sort=&order=&job=&collector=&search=&unknown=&moved=")
	assert.Equal(t, d.Targets, blank.Targets)
	next := getData[targetsPage](t, s, UIAPIPrefix+"targets?limit=10&offset=10")
	assert.GreaterOrEqual(t, *d.Targets[9].Weight, *next.Targets[0].Weight)
	assert.NotEqual(t, d.Targets[0].ID, next.Targets[0].ID)

	asc := getData[targetsPage](t, s, UIAPIPrefix+"targets?sort=url&order=asc&limit=1000")
	require.Len(t, asc.Targets, 203)
	for i := 1; i < len(asc.Targets); i++ {
		assert.LessOrEqual(t, asc.Targets[i-1].URL, asc.Targets[i].URL)
	}

	job := getData[targetsPage](t, s, UIAPIPrefix+"targets?job=job-a&limit=1000")
	assert.Equal(t, 100, job.Page.Filtered)
	for _, r := range job.Targets {
		assert.Equal(t, "job-a", r.Job)
	}
	col := getData[targetsPage](t, s, UIAPIPrefix+"targets?collector=col-1&limit=1000")
	assert.Positive(t, col.Page.Filtered)
	for _, r := range col.Targets {
		assert.Equal(t, "col-1", r.Collector)
	}
	search := getData[targetsPage](t, s, UIAPIPrefix+"targets?search=SHARED")
	assert.Equal(t, 3, search.Page.Filtered)
	unknown := getData[targetsPage](t, s, UIAPIPrefix+"targets?unknown=1")
	assert.Equal(t, 7, unknown.Page.Filtered)
	for _, r := range unknown.Targets {
		assert.Equal(t, allocation.WeightEstimated, r.WeightState)
		assert.Equal(t, "job_median", r.EstimateSource)
		require.NotNil(t, r.Weight)
	}
	capped := getData[targetsPage](t, s, UIAPIPrefix+"targets?limit=50000")
	assert.Equal(t, uiMaxLimit, capped.Page.Limit)
	empty := getData[targetsPage](t, s, UIAPIPrefix+"targets?offset=9999")
	assert.Empty(t, empty.Targets)
	assert.Equal(t, 203, empty.Page.Filtered)
}

func TestUIAPI_OtherStrategyNotMeasured(t *testing.T) {
	alloc, err := allocation.New("least-weighted", logger)
	require.NoError(t, err)
	alloc.SetCollectors(map[string]*allocation.Collector{"col-0": allocation.NewCollector("col-0", "n"), "col-1": allocation.NewCollector("col-1", "n")})
	alloc.SetTargets(uiItems(10))
	s, err := NewServer(logger, alloc, "")
	require.NoError(t, err)

	d := getData[targetsPage](t, s, UIAPIPrefix+"targets")
	assert.Equal(t, "job", d.Sort)
	for _, r := range d.Targets {
		assert.Nil(t, r.Weight, "weights are not measured, not zero")
		assert.Equal(t, allocation.WeightNotMeasured, r.WeightState)
	}
	st := getData[map[string]any](t, s, UIAPIPrefix+"status")
	assert.Equal(t, "least-weighted", st["strategy"])
	assert.Nil(t, st["weighted"])
	for _, c := range st["collectors"].([]any) {
		assert.Nil(t, c.(map[string]any)["weight"])
	}
	assert.True(t, getUI(t, s, UIAPIPrefix+"unknown", "").Code == http.StatusNotFound)
}

func TestUIAPI_StatusWeighted(t *testing.T) {
	items := uiItems(40)
	s, _ := newWeightedUI(t, items, uiWeights(items, 3), 3)
	st := getData[struct {
		Strategy   string           `json:"strategy"`
		Counts     map[string]int   `json:"counts"`
		Weighted   uiWeighted       `json:"weighted"`
		Collectors []uiCollectorRow `json:"collectors"`
		Moves      map[string]any   `json:"moves"`
	}](t, s, UIAPIPrefix+"status")
	assert.Equal(t, "weighted", st.Strategy)
	assert.Equal(t, 43, st.Counts["targets"])
	assert.Equal(t, 3, st.Counts["jobs"])
	assert.Equal(t, 3, st.Weighted.Unknown)
	assert.Positive(t, st.Weighted.FairShare)
	assert.Positive(t, st.Weighted.LastPollMs)
	assert.Equal(t, allocation.DefaultRebalanceThreshold, st.Weighted.Config.RebalanceThreshold)
	require.Len(t, st.Collectors, 3)
	var sum int64
	for _, c := range st.Collectors {
		require.NotNil(t, c.Weight)
		require.NotNil(t, c.Poll)
		assert.Empty(t, c.Poll.LastError)
		assert.Equal(t, "127.0.0.1", c.IP)
		sum += *c.Weight
	}
	assert.Equal(t, st.Weighted.TotalWeight, sum)
	assert.EqualValues(t, allocation.MoveLogSize, st.Moves["capacity"])
}

func TestUIAPI_TargetDetail(t *testing.T) {
	items := uiItems(20)
	s, _ := newWeightedUI(t, items, uiWeights(items, 1), 2)
	id := items[5].Hash().String()
	d := getData[struct {
		Target uiTargetRow `json:"target"`
		Labels [][2]string `json:"labels"`
		Why    []string    `json:"why"`
	}](t, s, UIAPIPrefix+"target?id="+id)
	assert.Equal(t, id, d.Target.ID)
	assert.Contains(t, d.Labels, [2]string{TargetIDLabel, id})
	assert.NotEmpty(t, d.Why)
	assert.Equal(t, http.StatusBadRequest, getUI(t, s, UIAPIPrefix+"target?id=abc", "").Code)
	assert.Equal(t, http.StatusNotFound, getUI(t, s, UIAPIPrefix+"target?id=12345", "").Code)
}

func TestUIAPI_MovesLogAndFilters(t *testing.T) {
	items := uiItems(30)
	s, alloc := newWeightedUI(t, items, uiWeights(items, 0), 3)
	alloc.SetCollectors(map[string]*allocation.Collector{
		"col-0": {Name: "col-0", IP: "127.0.0.1"}, "col-1": {Name: "col-1", IP: "127.0.0.1"},
	})
	type movesPage struct {
		Moves  []uiMoveRow      `json:"moves"`
		Page   page             `json:"page"`
		Totals map[string]int64 `json:"totals"`
	}
	d := getData[movesPage](t, s, UIAPIPrefix+"moves?reason=collector_removed")
	require.NotEmpty(t, d.Moves)
	assert.Equal(t, int64(d.Page.Filtered), d.Totals["collector_removed"])
	for _, m := range d.Moves {
		assert.Equal(t, "collector_removed", m.Reason)
		assert.Equal(t, "col-2", m.From)
		assert.Equal(t, allocation.WeightMeasured, m.WeightState)
	}
	byCol := getData[movesPage](t, s, UIAPIPrefix+"moves?collector=col-2&limit=1")
	assert.Len(t, byCol.Moves, 1)
	// The target view shows the same move as its last move.
	tgt := getData[struct {
		Target uiTargetRow `json:"target"`
		Moves  []uiMoveRow `json:"moves"`
	}](t, s, UIAPIPrefix+"target?id="+d.Moves[0].ID)
	assert.Equal(t, "collector_removed", tgt.Target.LastMoveReason)
	assert.NotEmpty(t, tgt.Moves)
}

func TestUIAPI_GroupsJobsCollectors(t *testing.T) {
	items := map[target.ItemHash]*target.Item{}
	add := func(it *target.Item) { items[it.Hash()] = it }
	// Four shards of one host, all on col-0: the production failure this view exists for.
	for i := range 4 {
		add(uiItem("shards", "big:9100", "col-0", i))
	}
	add(uiItem("spread", "two:9100", "col-0", 10))
	add(uiItem("spread", "two:9100", "col-1", 11))
	add(uiItem("solo", "one:9100", "col-1", 12))
	cols := map[string]*allocation.Collector{"col-0": allocation.NewCollector("col-0", "n0"), "col-1": allocation.NewCollector("col-1", "n1")}
	s, err := NewServer(logger, &fakeAllocator{items: items, cols: cols}, "")
	require.NoError(t, err)

	type groupsPage struct {
		Groups   []uiGroup `json:"groups"`
		Skewed   int       `json:"skewed"`
		AllOnOne int       `json:"all_on_one"`
	}
	g := getData[groupsPage](t, s, UIAPIPrefix+"groups")
	require.Len(t, g.Groups, 2, "single-target addresses are not groups")
	assert.Equal(t, "big:9100", g.Groups[0].Address, "worst spread first")
	assert.True(t, g.Groups[0].AllOnOne)
	assert.Equal(t, 4, g.Groups[0].MaxOnOne)
	assert.Equal(t, 2, g.Groups[0].IdealMax)
	assert.Nil(t, g.Groups[0].Weight)
	assert.Equal(t, 1, g.Skewed)
	assert.Equal(t, 1, g.AllOnOne)
	only := getData[groupsPage](t, s, UIAPIPrefix+"groups?only=all_on_one")
	assert.Len(t, only.Groups, 1)

	jobs := getData[struct {
		Jobs []uiJobRow `json:"jobs"`
		Page page       `json:"page"`
	}](t, s, UIAPIPrefix+"jobs?sort=job&order=asc")
	require.Len(t, jobs.Jobs, 3)
	assert.Equal(t, []string{"shards", "solo", "spread"}, []string{jobs.Jobs[0].Job, jobs.Jobs[1].Job, jobs.Jobs[2].Job})
	assert.Equal(t, 4, jobs.Jobs[0].MaxOnOne)
	assert.Equal(t, 2, jobs.Jobs[2].CollectorsUsed)

	col := getData[struct {
		Collector uiCollectorRow `json:"collector"`
		Jobs      []uiJobSlice   `json:"jobs"`
	}](t, s, UIAPIPrefix+"collector?name=col-0")
	assert.Equal(t, 5, col.Collector.Targets)
	assert.Equal(t, "shards", col.Jobs[0].Job)
	assert.Equal(t, http.StatusNotFound, getUI(t, s, UIAPIPrefix+"collector?name=nope", "").Code)
	assert.Equal(t, http.StatusNotFound, getUI(t, s, UIAPIPrefix+"job?name=nope", "").Code)
}

func TestUIAPI_ScrapeConfigsStayRedacted(t *testing.T) {
	item := uiItem("auth-job", "h:1", "col-0", 1)
	s, err := NewServer(logger, &fakeAllocator{items: map[target.ItemHash]*target.Item{item.Hash(): item}}, "", WithInsecureAuthSecrets())
	require.NoError(t, err)
	require.NoError(t, s.UpdateScrapeConfigResponse(map[string]*promconfig.ScrapeConfig{
		"auth-job": {
			JobName: "auth-job", ScrapeInterval: model.Duration(time.Minute), MetricsPath: "/metrics", Scheme: "http",
			HTTPClientConfig: config.HTTPClientConfig{BasicAuth: &config.BasicAuth{Username: "user", Password: "hunter2"}},
		},
	}))
	// The collector endpoint keeps serving secrets when allowed.
	assert.Contains(t, getUI(t, s, "/scrape_configs", "").Body.String(), "hunter2")

	all := getData[map[string]any](t, s, UIAPIPrefix+"scrape_configs")
	assert.NotContains(t, all["yaml"], "hunter2")
	assert.Contains(t, all["yaml"], "<secret>")
	one := getData[map[string]any](t, s, UIAPIPrefix+"scrape_configs?job=auth-job")
	assert.NotContains(t, one["yaml"], "hunter2")
	job := getData[map[string]any](t, s, UIAPIPrefix+"job?name=auth-job")
	assert.NotContains(t, job["config_yaml"], "hunter2")
	assert.Contains(t, job["config_yaml"], "<secret>")
	assert.Equal(t, http.StatusNotFound, getUI(t, s, UIAPIPrefix+"scrape_configs?job=nope", "").Code)
}
