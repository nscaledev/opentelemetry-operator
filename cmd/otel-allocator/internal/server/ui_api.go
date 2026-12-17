// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"cmp"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	yaml2 "github.com/ghodss/yaml"
	"github.com/gin-gonic/gin"
	"github.com/goccy/go-json"
	"github.com/prometheus/prometheus/model/labels"

	"github.com/open-telemetry/opentelemetry-operator/cmd/otel-allocator/internal/allocation"
	"github.com/open-telemetry/opentelemetry-operator/cmd/otel-allocator/internal/target"
)

// Paging bounds for the UI's list endpoints.
const (
	uiDefaultLimit = 50
	uiMaxLimit     = 1000
	uiRecentMoves  = 8
	// minFlaggedGroup is the smallest same-address group flagged as unevenly spread.
	minFlaggedGroup = 3
)

func uiWrite(c *gin.Context, code int, body any) {
	c.Header("Cache-Control", "no-store")
	c.Header("Content-Type", "application/json")
	c.Status(code)
	if err := json.NewEncoder(c.Writer).Encode(body); err != nil {
		_ = c.Error(err)
	}
}

func uiOK(c *gin.Context, data any) {
	uiWrite(c, http.StatusOK, gin.H{"status": "success", "data": data})
}

func uiFail(c *gin.Context, code int, msg string) {
	uiWrite(c, code, gin.H{"status": "error", "error": msg})
}

func msOf(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixMilli()
}

type page struct {
	Offset   int `json:"offset"`
	Limit    int `json:"limit"`
	Total    int `json:"total"`
	Filtered int `json:"filtered"`
}

func pageParams(c *gin.Context) (offset, limit int) {
	offset, _ = strconv.Atoi(c.Query("offset"))
	limit, _ = strconv.Atoi(c.Query("limit"))
	offset = max(offset, 0)
	if limit <= 0 {
		limit = uiDefaultLimit
	}
	return offset, min(limit, uiMaxLimit)
}

// pageOf slices rows for one page and fills in the paging metadata.
func pageOf[T any](rows []T, offset, limit, total int) ([]T, page) {
	p := page{Offset: offset, Limit: limit, Total: total, Filtered: len(rows)}
	if offset >= len(rows) {
		return []T{}, p
	}
	return rows[offset:min(offset+limit, len(rows))], p
}

// queryOr treats an empty parameter like a missing one, since the UI sends empty filters.
func queryOr(c *gin.Context, key, def string) string {
	if v := c.Query(key); v != "" {
		return v
	}
	return def
}

func descending(c *gin.Context, def string) bool {
	o := queryOr(c, "order", def)
	return o != "asc"
}

// ---------- rows ----------

type uiPoll struct {
	LastAttemptMs int64  `json:"last_attempt_ms"`
	LastSuccessMs int64  `json:"last_success_ms"`
	LastError     string `json:"last_error"`
	Reported      int    `json:"reported"`
	Failures      int    `json:"failures"`
}

type uiCollectorRow struct {
	Name    string  `json:"name"`
	IP      string  `json:"ip"`
	Node    string  `json:"node"`
	Targets int     `json:"targets"`
	Weight  *int64  `json:"weight"`
	Share   float64 `json:"share"`
	Fair    float64 `json:"fair"`
	Ratio   float64 `json:"ratio"`
	Over    bool    `json:"over"`
	Under   bool    `json:"under"`
	SinceMs int64   `json:"since_ms"`
	Poll    *uiPoll `json:"poll"`
}

type uiTargetRow struct {
	ID             string            `json:"id"`
	Job            string            `json:"job"`
	URL            string            `json:"url"`
	Collector      string            `json:"collector"`
	Weight         *int64            `json:"weight"`
	WeightState    string            `json:"weight_state"`
	EstimateSource string            `json:"estimate_source,omitempty"`
	KeyLabels      map[string]string `json:"key_labels"`
	LastMoveMs     int64             `json:"last_move_ms"`
	LastMoveReason string            `json:"last_move_reason,omitempty"`
	ObservedBy     string            `json:"observed_by,omitempty"`
}

type uiMoveRow struct {
	TimeMs      int64  `json:"time_ms"`
	ID          string `json:"id"`
	Job         string `json:"job"`
	URL         string `json:"url"`
	From        string `json:"from"`
	To          string `json:"to"`
	Reason      string `json:"reason"`
	Weight      *int64 `json:"weight"`
	WeightState string `json:"weight_state"`
	FromLoad    *int64 `json:"from_load"`
	ToLoad      *int64 `json:"to_load"`
}

func ptr[T any](v T) *T { return &v }

func collectorRows(snap *allocation.DebugSnapshot) []uiCollectorRow {
	totalTargets := 0
	for _, c := range snap.Collectors {
		totalTargets += c.Targets
	}
	rows := make([]uiCollectorRow, 0, len(snap.Collectors))
	for _, c := range snap.Collectors {
		r := uiCollectorRow{Name: c.Name, IP: c.IP, Node: c.Node, Targets: c.Targets, Fair: c.Fair, Over: c.Over, Under: c.Under, SinceMs: msOf(c.Since)}
		if snap.Weighted != nil {
			r.Weight = ptr(c.Load)
			if snap.Weighted.TotalWeight > 0 {
				r.Share = float64(c.Load) / float64(snap.Weighted.TotalWeight)
			}
			if c.Fair > 0 {
				r.Ratio = float64(c.Load) / c.Fair
			}
		} else if totalTargets > 0 {
			r.Share = float64(c.Targets) / float64(totalTargets)
			r.Ratio = r.Share * float64(len(snap.Collectors))
		}
		if c.Poll != nil {
			r.Poll = &uiPoll{LastAttemptMs: msOf(c.Poll.LastAttempt), LastSuccessMs: msOf(c.Poll.LastSuccess), LastError: c.Poll.LastError, Reported: c.Poll.Reported, Failures: c.Poll.Failures}
		}
		rows = append(rows, r)
	}
	return rows
}

// keyLabels picks the labels an operator recognises a target by.
func keyLabels(ls labels.Labels) map[string]string {
	out := map[string]string{}
	for k, name := range map[string]string{
		"namespace": "__meta_kubernetes_namespace",
		"pod":       "__meta_kubernetes_pod_name",
		"service":   "__meta_kubernetes_service_name",
		"node":      "__meta_kubernetes_pod_node_name",
	} {
		if v := ls.Get(name); v != "" {
			out[k] = v
		}
	}
	n := 0
	ls.Range(func(l labels.Label) {
		// instance repeats the address shown next to the labels.
		if n < 4 && !strings.HasPrefix(l.Name, "__") && l.Name != "job" && l.Name != "instance" {
			if _, dup := out[l.Name]; !dup {
				out[l.Name] = l.Value
				n++
			}
		}
	})
	return out
}

type lastMove struct {
	at     time.Time
	reason string
}

// lastMoves is the newest logged move per target, plus the strategy's own record.
func lastMoves(snap *allocation.DebugSnapshot) map[target.ItemHash]lastMove {
	out := make(map[target.ItemHash]lastMove, len(snap.Moves))
	for _, m := range snap.Moves {
		if _, ok := out[m.Target]; !ok {
			out[m.Target] = lastMove{at: m.Time, reason: m.Reason}
		}
	}
	return out
}

func targetRow(t *allocation.DebugTarget, moves map[target.ItemHash]lastMove) uiTargetRow {
	r := uiTargetRow{ID: t.Hash.String(), Job: t.Job, URL: t.URL, Collector: t.Collector, WeightState: t.WeightState, EstimateSource: t.EstimateSource, KeyLabels: keyLabels(t.Labels), ObservedBy: t.ObservedBy}
	if t.WeightState != allocation.WeightNotMeasured {
		r.Weight = ptr(t.Weight)
	}
	lm := moves[t.Hash]
	if t.LastMoved.After(lm.at) {
		lm = lastMove{at: t.LastMoved, reason: lm.reason}
	}
	r.LastMoveMs, r.LastMoveReason = msOf(lm.at), lm.reason
	return r
}

func moveRow(m allocation.MoveRecord) uiMoveRow {
	r := uiMoveRow{TimeMs: msOf(m.Time), ID: m.Target.String(), Job: m.Job, URL: m.TargetURL, From: m.From, To: m.To, Reason: m.Reason, WeightState: allocation.WeightNotMeasured}
	if m.Weight > 0 {
		r.Weight = ptr(m.Weight)
		r.WeightState = allocation.WeightEstimated
		if m.WeightKnown {
			r.WeightState = allocation.WeightMeasured
		}
	}
	if m.HasLoads {
		r.FromLoad, r.ToLoad = ptr(m.FromLoad), ptr(m.ToLoad)
	}
	return r
}

// ---------- status ----------

type uiReady struct {
	Ready               bool     `json:"ready"`
	Gated               bool     `json:"gated"`
	ScrapeConfigsLoaded bool     `json:"scrape_configs_loaded"`
	CollectorsSynced    bool     `json:"collectors_synced"`
	TargetsSynced       bool     `json:"targets_synced"`
	Settled             *bool    `json:"settled"`
	Waiting             []string `json:"waiting"`
}

func (s *Server) readyState() uiReady {
	s.mtx.RLock()
	loaded := s.scrapeConfigResponse != nil
	noJobs := s.scrapeConfigCount == 0
	s.mtx.RUnlock()
	r := uiReady{Ready: s.ready(), Gated: s.startupGated, ScrapeConfigsLoaded: loaded, CollectorsSynced: s.collectorsSynced.Load(), TargetsSynced: s.targetsSynced.Load(), Waiting: []string{}}
	if !loaded {
		r.Waiting = append(r.Waiting, "scrape configs not loaded yet")
	}
	if !s.startupGated {
		return r
	}
	if !r.CollectorsSynced {
		r.Waiting = append(r.Waiting, "first collector set not applied yet")
	}
	if !r.TargetsSynced && !noJobs {
		r.Waiting = append(r.Waiting, "first discovered targets not allocated yet")
	}
	if s.readyCheck != nil {
		settled := s.readyCheck()
		r.Settled = &settled
		if !settled {
			r.Waiting = append(r.Waiting, "waiting for discovery to report the targets collectors already scrape (at most two poll intervals)")
		}
	}
	return r
}

type uiWeightedConfig struct {
	WeightsPort         int     `json:"weights_port"`
	WeightsPath         string  `json:"weights_path"`
	PollIntervalS       float64 `json:"poll_interval_s"`
	PollTimeoutS        float64 `json:"poll_timeout_s"`
	RebalanceThreshold  float64 `json:"rebalance_threshold"`
	MaxMovesPerInterval int     `json:"max_moves_per_interval"`
	MinMoveIntervalS    float64 `json:"min_move_interval_s"`
}

type uiWeighted struct {
	Config       uiWeightedConfig `json:"config"`
	WeightsSeen  bool             `json:"weights_seen"`
	Adopted      bool             `json:"adopted"`
	Polled       bool             `json:"polled"`
	Settled      bool             `json:"settled"`
	StartedMs    int64            `json:"started_ms"`
	LastPollMs   int64            `json:"last_poll_ms"`
	PollRounds   int64            `json:"poll_rounds"`
	PollAnswered int              `json:"poll_answered"`
	PollFailed   int              `json:"poll_failed"`
	GlobalMedian int64            `json:"global_median"`
	FairShare    float64          `json:"fair_share"`
	TotalWeight  int64            `json:"total_weight"`
	Unknown      int              `json:"unknown"`
}

func weightedView(w *allocation.WeightedDebug) *uiWeighted {
	if w == nil {
		return nil
	}
	c := w.Config
	return &uiWeighted{
		Config: uiWeightedConfig{
			WeightsPort: c.WeightsPort, WeightsPath: c.WeightsPath, PollIntervalS: c.PollInterval.Seconds(), PollTimeoutS: c.PollTimeout.Seconds(),
			RebalanceThreshold: c.RebalanceThreshold, MaxMovesPerInterval: c.MaxMovesPerInterval, MinMoveIntervalS: c.MinMoveInterval.Seconds(),
		},
		WeightsSeen: w.WeightsSeen, Adopted: w.Adopted, Polled: w.Polled, Settled: w.Settled, StartedMs: msOf(w.Started),
		LastPollMs: msOf(w.LastPoll), PollRounds: w.PollRounds, PollAnswered: w.PollAnswered, PollFailed: w.PollFailed,
		GlobalMedian: w.GlobalMedian, FairShare: w.FairShare, TotalWeight: w.TotalWeight, Unknown: w.Unknown,
	}
}

func (s *Server) uiStatus(c *gin.Context) {
	snap := allocation.Debug(s.allocator)
	ready := s.readyState()
	cols := collectorRows(&snap)
	jobs := map[string]bool{}
	unassigned := 0
	for i := range snap.Targets {
		jobs[snap.Targets[i].Job] = true
		if snap.Targets[i].Collector == "" {
			unassigned++
		}
	}
	var over, under, failing []string
	var maxT, maxW int
	var maxWeight int64
	for i, r := range cols {
		if r.Over {
			over = append(over, r.Name)
		}
		if r.Under {
			under = append(under, r.Name)
		}
		if r.Poll != nil && r.Poll.LastError != "" {
			failing = append(failing, r.Name)
		}
		if r.Targets > cols[maxT].Targets {
			maxT = i
		}
		if r.Weight != nil && *r.Weight > maxWeight {
			maxW, maxWeight = i, *r.Weight
		}
	}
	balance := gin.H{"over": nonNil(over), "under": nonNil(under), "max_mean_targets": nil, "max_mean_weight": nil}
	if n, assigned := len(cols), len(snap.Targets)-unassigned; n > 0 && assigned > 0 {
		balance["max_mean_targets"] = float64(cols[maxT].Targets) * float64(n) / float64(assigned)
		balance["max_targets_collector"] = cols[maxT].Name
		if snap.Weighted != nil && snap.Weighted.TotalWeight > 0 {
			balance["max_mean_weight"] = float64(maxWeight) * float64(n) / float64(snap.Weighted.TotalWeight)
			balance["max_weight_collector"] = cols[maxW].Name
		}
	}
	groups := sameAddressGroups(&snap)
	skewed, allOnOne := 0, 0
	for _, g := range groups {
		if g.Skewed {
			skewed++
		}
		if g.AllOnOne {
			allOnOne++
		}
	}
	recent := make([]uiMoveRow, 0, uiRecentMoves)
	for _, m := range snap.Moves[:min(uiRecentMoves, len(snap.Moves))] {
		recent = append(recent, moveRow(m))
	}
	var lastMoveMs int64
	if len(snap.Moves) > 0 {
		lastMoveMs = msOf(snap.Moves[0].Time)
	}
	s.mtx.RLock()
	configCount := s.scrapeConfigCount
	s.mtx.RUnlock()

	overall, headline := "ok", "Allocating"
	switch {
	case !ready.Ready:
		overall, headline = "error", "Not ready: "+strings.Join(ready.Waiting, "; ")
	case len(cols) == 0:
		overall, headline = "error", "No collectors to allocate to"
	case snap.Weighted != nil && snap.Weighted.Polled && snap.Weighted.PollAnswered == 0:
		overall, headline = "error", "No collector answers weight polls: assigning by target count"
	case len(failing) > 0:
		overall, headline = "warn", fmt.Sprintf("Weight poll failing for %d collector(s)", len(failing))
	case len(over) > 0:
		overall, headline = "warn", fmt.Sprintf("%d collector(s) above the rebalance threshold", len(over))
	case allOnOne > 0:
		overall, headline = "warn", fmt.Sprintf("%d same-address group(s) all on one collector", allOnOne)
	case unassigned > 0:
		overall, headline = "warn", fmt.Sprintf("%d target(s) unassigned", unassigned)
	default:
		headline = fmt.Sprintf("Balanced across %d collectors", len(cols))
	}
	uiOK(c, gin.H{
		"now_ms":   msOf(snap.Taken),
		"strategy": snap.Strategy,
		"overall":  overall,
		"headline": headline,
		"ready":    ready,
		"counts": gin.H{
			"collectors": len(cols), "jobs": len(jobs), "targets": len(snap.Targets), "unassigned": unassigned, "scrape_configs": configCount,
		},
		"weighted":   weightedView(snap.Weighted),
		"balance":    balance,
		"collectors": cols,
		"failing":    nonNil(failing),
		"moves": gin.H{
			"totals": snap.MoveTotals, "recorded": len(snap.Moves), "capacity": allocation.MoveLogSize, "last_ms": lastMoveMs, "recent": recent,
		},
		"groups": gin.H{"total": len(groups), "skewed": skewed, "all_on_one": allOnOne},
	})
}

func nonNil(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}

// ---------- collectors ----------

func (s *Server) uiCollectors(c *gin.Context) {
	snap := allocation.Debug(s.allocator)
	rows := collectorRows(&snap)
	search := strings.ToLower(c.Query("search"))
	if search != "" {
		rows = slices.DeleteFunc(rows, func(r uiCollectorRow) bool {
			return !strings.Contains(strings.ToLower(r.Name+" "+r.IP+" "+r.Node), search)
		})
	}
	sortKey := queryOr(c, "sort", "name")
	desc := descending(c, "asc")
	slices.SortStableFunc(rows, func(a, b uiCollectorRow) int {
		var r int
		switch sortKey {
		case "targets":
			r = cmp.Compare(a.Targets, b.Targets)
		case "weight", "share":
			r = cmp.Compare(a.Share, b.Share)
		case "ratio":
			r = cmp.Compare(a.Ratio, b.Ratio)
		case "node":
			r = cmp.Compare(a.Node, b.Node)
		}
		if r == 0 {
			r = cmp.Compare(a.Name, b.Name)
		}
		if desc {
			return -r
		}
		return r
	})
	var fair any
	if snap.Weighted != nil {
		fair = snap.Weighted.FairShare
	}
	uiOK(c, gin.H{"collectors": rows, "sort": sortKey, "order": map[bool]string{true: "desc", false: "asc"}[desc], "strategy": snap.Strategy, "fair_share": fair, "total": len(snap.Collectors)})
}

type uiJobSlice struct {
	Job     string `json:"job"`
	Targets int    `json:"targets"`
	Weight  *int64 `json:"weight"`
}

func (s *Server) uiCollector(c *gin.Context) {
	name := c.Query("name")
	snap := allocation.Debug(s.allocator)
	var row *uiCollectorRow
	for _, r := range collectorRows(&snap) {
		if r.Name == name {
			row = &r
			break
		}
	}
	if row == nil {
		uiFail(c, http.StatusNotFound, "collector not found: "+name)
		return
	}
	perJob := map[string]*uiJobSlice{}
	for i := range snap.Targets {
		t := &snap.Targets[i]
		if t.Collector != name {
			continue
		}
		j, ok := perJob[t.Job]
		if !ok {
			j = &uiJobSlice{Job: t.Job}
			if snap.Weighted != nil {
				j.Weight = ptr(int64(0))
			}
			perJob[t.Job] = j
		}
		j.Targets++
		if j.Weight != nil {
			*j.Weight += t.Weight
		}
	}
	jobs := make([]uiJobSlice, 0, len(perJob))
	for _, j := range perJob {
		jobs = append(jobs, *j)
	}
	slices.SortFunc(jobs, func(a, b uiJobSlice) int {
		if a.Weight != nil && b.Weight != nil && *a.Weight != *b.Weight {
			return cmp.Compare(*b.Weight, *a.Weight)
		}
		if a.Targets != b.Targets {
			return cmp.Compare(b.Targets, a.Targets)
		}
		return cmp.Compare(a.Job, b.Job)
	})
	uiOK(c, gin.H{"collector": row, "jobs": jobs, "strategy": snap.Strategy, "weighted": weightedView(snap.Weighted)})
}

// ---------- targets ----------

func (s *Server) uiTargets(c *gin.Context) {
	snap := allocation.Debug(s.allocator)
	moves := lastMoves(&snap)
	offset, limit := pageParams(c)
	job, collector := c.Query("job"), c.Query("collector")
	search := strings.ToLower(c.Query("search"))
	unknown := c.Query("unknown") == "1"
	var movedSince time.Time
	movedFilter := c.Query("moved")
	if movedFilter != "" {
		if d, err := time.ParseDuration(movedFilter); err == nil {
			movedSince = snap.Taken.Add(-d)
		} else {
			movedSince = time.Unix(0, 1)
		}
	}

	rows := make([]uiTargetRow, 0, len(snap.Targets))
	for i := range snap.Targets {
		t := &snap.Targets[i]
		if job != "" && t.Job != job {
			continue
		}
		if collector != "" && t.Collector != collector {
			continue
		}
		if unknown && t.WeightState != allocation.WeightEstimated {
			continue
		}
		r := targetRow(t, moves)
		if movedFilter != "" && (r.LastMoveMs == 0 || r.LastMoveMs < movedSince.UnixMilli()) {
			continue
		}
		if search != "" && !targetMatches(t, r.ID, search) {
			continue
		}
		rows = append(rows, r)
	}
	defSort := "job"
	if snap.Weighted != nil {
		defSort = "weight"
	}
	sortKey := queryOr(c, "sort", defSort)
	desc := descending(c, map[bool]string{true: "desc", false: "asc"}[sortKey == "weight" || sortKey == "moved"])
	slices.SortFunc(rows, func(a, b uiTargetRow) int {
		var r int
		switch sortKey {
		case "weight":
			r = cmp.Compare(weightKey(a.Weight), weightKey(b.Weight))
		case "url":
			r = cmp.Compare(a.URL, b.URL)
		case "collector":
			r = cmp.Compare(a.Collector, b.Collector)
		case "moved":
			r = cmp.Compare(a.LastMoveMs, b.LastMoveMs)
		case "id":
			r = cmp.Compare(a.ID, b.ID)
		default:
			r = cmp.Compare(a.Job, b.Job)
			if r == 0 {
				r = cmp.Compare(a.URL, b.URL)
			}
		}
		if desc {
			r = -r
		}
		if r == 0 {
			r = cmp.Compare(a.ID, b.ID)
		}
		return r
	})
	pageRows, p := pageOf(rows, offset, limit, len(snap.Targets))
	uiOK(c, gin.H{"targets": pageRows, "page": p, "sort": sortKey, "order": map[bool]string{true: "desc", false: "asc"}[desc], "strategy": snap.Strategy, "measured": snap.Weighted != nil})
}

func weightKey(w *int64) int64 {
	if w == nil {
		return -1
	}
	return *w
}

func targetMatches(t *allocation.DebugTarget, id, search string) bool {
	if strings.Contains(strings.ToLower(t.URL), search) || strings.Contains(strings.ToLower(t.Job), search) ||
		strings.Contains(strings.ToLower(t.Collector), search) || strings.HasPrefix(id, search) {
		return true
	}
	found := false
	t.Labels.Range(func(l labels.Label) {
		if !found && strings.Contains(strings.ToLower(l.Value), search) {
			found = true
		}
	})
	return found
}

func (s *Server) uiTarget(c *gin.Context) {
	id, err := strconv.ParseUint(c.Query("id"), 10, 64)
	if err != nil {
		uiFail(c, http.StatusBadRequest, "id must be the numeric target id (__meta_allocator_target_id)")
		return
	}
	snap := allocation.Debug(s.allocator)
	var t *allocation.DebugTarget
	for i := range snap.Targets {
		if snap.Targets[i].Hash == target.ItemHash(id) {
			t = &snap.Targets[i]
			break
		}
	}
	if t == nil {
		uiFail(c, http.StatusNotFound, "target not found: "+c.Query("id"))
		return
	}
	row := targetRow(t, lastMoves(&snap))
	var ls [][2]string
	t.Labels.Range(func(l labels.Label) { ls = append(ls, [2]string{l.Name, l.Value}) })
	ls = append(ls, [2]string{TargetIDLabel, row.ID})
	var history []int64
	if t.History != nil {
		history = t.History
	}
	var own []uiMoveRow
	for _, m := range snap.Moves {
		if m.Target == t.Hash {
			own = append(own, moveRow(m))
		}
	}
	cols := collectorRows(&snap)
	var mine *uiCollectorRow
	for i := range cols {
		if cols[i].Name == t.Collector {
			mine = &cols[i]
		}
	}
	var lockedUntil int64
	if snap.Weighted != nil && !t.LastMoved.IsZero() {
		if until := t.LastMoved.Add(snap.Weighted.Config.MinMoveInterval); until.After(snap.Taken) {
			lockedUntil = until.UnixMilli()
		}
	}
	uiOK(c, gin.H{
		"target": row, "labels": ls, "history": history, "moves": nonNilMoves(own), "collector": mine, "collectors": cols,
		"strategy": snap.Strategy, "weighted": weightedView(snap.Weighted), "locked_until_ms": lockedUntil,
		"why": explain(&snap, t, row, mine, own, lockedUntil),
	})
}

func nonNilMoves(m []uiMoveRow) []uiMoveRow {
	if m == nil {
		return []uiMoveRow{}
	}
	return m
}

// explain turns the decision inputs into plain sentences for the target view.
func explain(snap *allocation.DebugSnapshot, t *allocation.DebugTarget, row uiTargetRow, mine *uiCollectorRow, own []uiMoveRow, lockedUntil int64) []string {
	var out []string
	if t.Collector == "" {
		return []string{"The target is not assigned: no collector is available, or the strategy could not place it (per-node needs a node label)."}
	}
	switch {
	case len(own) > 0:
		m := own[0]
		s := fmt.Sprintf("Moved from %s to %s by %s at %s.", m.From, m.To, strings.ReplaceAll(m.Reason, "_", " "), time.UnixMilli(m.TimeMs).UTC().Format(time.RFC3339))
		if m.FromLoad != nil {
			s += fmt.Sprintf(" At that moment %s carried %d samples and %s %d.", m.From, *m.FromLoad, m.To, *m.ToLoad)
		}
		out = append(out, s)
	case row.LastMoveMs > 0:
		out = append(out, fmt.Sprintf("Last moved by the weighted strategy at %s; the move log no longer holds the details.", time.UnixMilli(row.LastMoveMs).UTC().Format(time.RFC3339)))
	default:
		switch snap.Strategy {
		case "weighted":
			out = append(out, "Not moved since it was placed (no move in the last "+strconv.Itoa(allocation.MoveLogSize)+" recorded). New targets go to the collector with the lowest total weight, or stay with the collector that already scrapes them.")
		case "consistent-hashing":
			out = append(out, "Placed by consistent hashing: the target hash picks the collector on the hash ring.")
		case "per-node":
			out = append(out, "Placed on the collector running on the target's node.")
		case "least-weighted":
			out = append(out, "Placed on the collector with the fewest targets when it was discovered.")
		default:
			out = append(out, "Assigned by the "+snap.Strategy+" strategy.")
		}
	}
	if snap.Weighted == nil {
		return out
	}
	switch t.WeightState {
	case allocation.WeightMeasured:
		out = append(out, fmt.Sprintf("Weight %d samples: the largest of the last %d polls.", t.Weight, len(t.History)))
	default:
		out = append(out, fmt.Sprintf("Weight %d samples is an estimate (%s), because no collector reported this target yet. The rebalancer never moves a target with an estimated weight.", t.Weight, strings.ReplaceAll(t.EstimateSource, "_", " ")))
	}
	if t.ObservedBy != "" && t.ObservedBy != t.Collector {
		out = append(out, "In the last poll it was reported by "+t.ObservedBy+", not by its assigned collector "+t.Collector+".")
	}
	if mine != nil && mine.Weight != nil && snap.Weighted.FairShare > 0 {
		state := "within"
		if mine.Over {
			state = "above"
		}
		out = append(out, fmt.Sprintf("%s carries %d samples, %.0f%% of its fair target (%.0f); that is %s the rebalance threshold of %.0f%%.", mine.Name, *mine.Weight, mine.Ratio*100, mine.Fair, state, snap.Weighted.Config.RebalanceThreshold*100))
	}
	if lockedUntil > 0 {
		out = append(out, "Moved recently: it will not move again before "+time.UnixMilli(lockedUntil).UTC().Format(time.RFC3339)+" (min_move_interval).")
	}
	return out
}

// ---------- jobs ----------

type uiJobRow struct {
	Job            string `json:"job"`
	Targets        int    `json:"targets"`
	Weight         *int64 `json:"weight"`
	Unknown        int    `json:"unknown"`
	CollectorsUsed int    `json:"collectors_used"`
	MaxOnOne       int    `json:"max_on_one"`
	MaxCollector   string `json:"max_collector"`
	HasConfig      bool   `json:"has_config"`
	perCollector   map[string]int
}

func (s *Server) redactedConfigs() map[string]any {
	s.mtx.RLock()
	raw := s.scrapeConfigResponse
	s.mtx.RUnlock()
	out := map[string]any{}
	if raw != nil {
		_ = json.Unmarshal(raw, &out)
	}
	return out
}

func jobRows(snap *allocation.DebugSnapshot, configs map[string]any) map[string]*uiJobRow {
	rows := map[string]*uiJobRow{}
	get := func(job string) *uiJobRow {
		r, ok := rows[job]
		if !ok {
			r = &uiJobRow{Job: job, perCollector: map[string]int{}}
			if snap.Weighted != nil {
				r.Weight = ptr(int64(0))
			}
			rows[job] = r
		}
		return r
	}
	for job := range configs {
		get(job).HasConfig = true
	}
	for i := range snap.Targets {
		t := &snap.Targets[i]
		r := get(t.Job)
		r.Targets++
		if r.Weight != nil {
			*r.Weight += t.Weight
		}
		if t.WeightState == allocation.WeightEstimated {
			r.Unknown++
		}
		if t.Collector != "" {
			r.perCollector[t.Collector]++
		}
	}
	for _, r := range rows {
		r.CollectorsUsed = len(r.perCollector)
		for name, n := range r.perCollector {
			if n > r.MaxOnOne || (n == r.MaxOnOne && name < r.MaxCollector) {
				r.MaxOnOne, r.MaxCollector = n, name
			}
		}
	}
	return rows
}

func (s *Server) uiJobs(c *gin.Context) {
	snap := allocation.Debug(s.allocator)
	all := jobRows(&snap, s.redactedConfigs())
	search := strings.ToLower(c.Query("search"))
	rows := make([]uiJobRow, 0, len(all))
	for _, r := range all {
		if search == "" || strings.Contains(strings.ToLower(r.Job), search) {
			rows = append(rows, *r)
		}
	}
	sortKey := queryOr(c, "sort", "targets")
	desc := descending(c, map[bool]string{true: "asc", false: "desc"}[sortKey == "job"])
	slices.SortFunc(rows, func(a, b uiJobRow) int {
		var r int
		switch sortKey {
		case "weight":
			r = cmp.Compare(weightKey(a.Weight), weightKey(b.Weight))
		case "spread":
			r = cmp.Compare(spread(a), spread(b))
		case "unknown":
			r = cmp.Compare(a.Unknown, b.Unknown)
		case "job":
		default:
			r = cmp.Compare(a.Targets, b.Targets)
		}
		if desc {
			r = -r
		}
		if r == 0 {
			r = cmp.Compare(a.Job, b.Job)
		}
		return r
	})
	offset, limit := pageParams(c)
	pageRows, p := pageOf(rows, offset, limit, len(all))
	uiOK(c, gin.H{"jobs": pageRows, "page": p, "sort": sortKey, "order": map[bool]string{true: "desc", false: "asc"}[desc], "collectors": len(snap.Collectors), "strategy": snap.Strategy})
}

// spread is the share of a job's targets on its busiest collector.
func spread(r uiJobRow) float64 {
	if r.Targets == 0 {
		return 0
	}
	return float64(r.MaxOnOne) / float64(r.Targets)
}

func (s *Server) uiJob(c *gin.Context) {
	name := c.Query("name")
	snap := allocation.Debug(s.allocator)
	configs := s.redactedConfigs()
	row, ok := jobRows(&snap, configs)[name]
	if !ok {
		uiFail(c, http.StatusNotFound, "job not found: "+name)
		return
	}
	weights := map[string]int64{}
	for i := range snap.Targets {
		if t := &snap.Targets[i]; t.Job == name {
			weights[t.Collector] += t.Weight
		}
	}
	type perCollector struct {
		Collector string `json:"collector"`
		Targets   int    `json:"targets"`
		Weight    *int64 `json:"weight"`
	}
	per := make([]perCollector, 0, len(snap.Collectors))
	for _, col := range snap.Collectors {
		js := perCollector{Collector: col.Name, Targets: row.perCollector[col.Name]}
		if snap.Weighted != nil {
			js.Weight = ptr(weights[col.Name])
		}
		per = append(per, js)
	}
	var median any
	if snap.Weighted != nil {
		if m, ok := snap.Weighted.JobMedian[name]; ok {
			median = m
		}
	}
	cfgYAML := ""
	if cfg, ok := configs[name]; ok {
		cfgYAML = toYAML(cfg)
	}
	uiOK(c, gin.H{"job": row, "per_collector": per, "median": median, "config_yaml": cfgYAML, "strategy": snap.Strategy})
}

func toYAML(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return ""
	}
	y, err := yaml2.JSONToYAML(b)
	if err != nil {
		return string(b)
	}
	return string(y)
}

// ---------- same-address groups ----------

type uiCount struct {
	Name string `json:"name"`
	N    int    `json:"n"`
}

type uiGroup struct {
	Address        string    `json:"address"`
	Targets        int       `json:"targets"`
	Jobs           []string  `json:"jobs"`
	Collectors     []uiCount `json:"collectors"`
	CollectorsUsed int       `json:"collectors_used"`
	MaxOnOne       int       `json:"max_on_one"`
	IdealMax       int       `json:"ideal_max"`
	AllOnOne       bool      `json:"all_on_one"`
	Skewed         bool      `json:"skewed"`
	Weight         *int64    `json:"weight"`
}

// sameAddressGroups groups targets that share one host:port; spreading them is what keeps one host's shards apart.
func sameAddressGroups(snap *allocation.DebugSnapshot) []uiGroup {
	type acc struct {
		jobs map[string]bool
		cols map[string]int
		n    int
		w    int64
	}
	by := map[string]*acc{}
	for i := range snap.Targets {
		t := &snap.Targets[i]
		a, ok := by[t.URL]
		if !ok {
			a = &acc{jobs: map[string]bool{}, cols: map[string]int{}}
			by[t.URL] = a
		}
		a.n++
		a.w += t.Weight
		a.jobs[t.Job] = true
		if t.Collector != "" {
			a.cols[t.Collector]++
		}
	}
	nCol := len(snap.Collectors)
	var out []uiGroup
	for addr, a := range by {
		if a.n < 2 {
			continue
		}
		g := uiGroup{Address: addr, Targets: a.n, CollectorsUsed: len(a.cols)}
		for j := range a.jobs {
			g.Jobs = append(g.Jobs, j)
		}
		slices.Sort(g.Jobs)
		for name, n := range a.cols {
			g.Collectors = append(g.Collectors, uiCount{name, n})
			g.MaxOnOne = max(g.MaxOnOne, n)
		}
		slices.SortFunc(g.Collectors, func(x, y uiCount) int {
			if x.N != y.N {
				return cmp.Compare(y.N, x.N)
			}
			return cmp.Compare(x.Name, y.Name)
		})
		if nCol > 0 {
			g.IdealMax = (a.n + nCol - 1) / nCol
		}
		// A pair sharing a collector is common and harmless; flag only larger groups.
		g.AllOnOne = nCol > 1 && g.CollectorsUsed == 1 && a.n >= minFlaggedGroup
		g.Skewed = nCol > 0 && g.MaxOnOne > g.IdealMax && a.n >= minFlaggedGroup
		if snap.Weighted != nil {
			g.Weight = ptr(a.w)
		}
		out = append(out, g)
	}
	return out
}

func (s *Server) uiGroups(c *gin.Context) {
	snap := allocation.Debug(s.allocator)
	all := sameAddressGroups(&snap)
	search := strings.ToLower(c.Query("search"))
	only := c.Query("only")
	skewed, allOnOne := 0, 0
	rows := make([]uiGroup, 0, len(all))
	for _, g := range all {
		if g.Skewed {
			skewed++
		}
		if g.AllOnOne {
			allOnOne++
		}
		if (only == "skewed" && !g.Skewed) || (only == "all_on_one" && !g.AllOnOne) {
			continue
		}
		if search != "" && !strings.Contains(strings.ToLower(g.Address+" "+strings.Join(g.Jobs, " ")), search) {
			continue
		}
		rows = append(rows, g)
	}
	sortKey := queryOr(c, "sort", "skew")
	desc := descending(c, map[bool]string{true: "asc", false: "desc"}[sortKey == "address"])
	slices.SortFunc(rows, func(a, b uiGroup) int {
		var r int
		switch sortKey {
		case "targets":
			r = cmp.Compare(a.Targets, b.Targets)
		case "weight":
			r = cmp.Compare(weightKey(a.Weight), weightKey(b.Weight))
		case "address":
		default:
			r = cmp.Compare(a.MaxOnOne-a.IdealMax, b.MaxOnOne-b.IdealMax)
			if r == 0 {
				r = cmp.Compare(a.Targets, b.Targets)
			}
		}
		if desc {
			r = -r
		}
		if r == 0 {
			r = cmp.Compare(a.Address, b.Address)
		}
		return r
	})
	offset, limit := pageParams(c)
	pageRows, p := pageOf(rows, offset, limit, len(all))
	uiOK(c, gin.H{"groups": pageRows, "page": p, "sort": sortKey, "order": map[bool]string{true: "desc", false: "asc"}[desc], "skewed": skewed, "all_on_one": allOnOne, "collectors": len(snap.Collectors)})
}

// ---------- moves ----------

func (s *Server) uiMoves(c *gin.Context) {
	snap := allocation.Debug(s.allocator)
	reason, collector := c.Query("reason"), c.Query("collector")
	search := strings.ToLower(c.Query("search"))
	rows := make([]uiMoveRow, 0, len(snap.Moves))
	for _, m := range snap.Moves {
		if reason != "" && m.Reason != reason {
			continue
		}
		if collector != "" && m.From != collector && m.To != collector {
			continue
		}
		if search != "" && !strings.Contains(strings.ToLower(m.TargetURL+" "+m.Job), search) && !strings.HasPrefix(m.Target.String(), search) {
			continue
		}
		rows = append(rows, moveRow(m))
	}
	offset, limit := pageParams(c)
	pageRows, p := pageOf(rows, offset, limit, len(snap.Moves))
	uiOK(c, gin.H{"moves": pageRows, "page": p, "totals": snap.MoveTotals, "capacity": allocation.MoveLogSize, "strategy": snap.Strategy})
}

// ---------- scrape configs ----------

// uiScrapeConfigs always serves the redacted configuration, whatever the transport.
func (s *Server) uiScrapeConfigs(c *gin.Context) {
	configs := s.redactedConfigs()
	jobs := make([]string, 0, len(configs))
	for j := range configs {
		jobs = append(jobs, j)
	}
	slices.Sort(jobs)
	job := c.Query("job")
	var body string
	if job != "" {
		cfg, ok := configs[job]
		if !ok {
			uiFail(c, http.StatusNotFound, "no scrape config for job: "+job)
			return
		}
		body = toYAML(cfg)
	} else {
		body = toYAML(configs)
	}
	uiOK(c, gin.H{"jobs": jobs, "job": job, "yaml": body})
}
