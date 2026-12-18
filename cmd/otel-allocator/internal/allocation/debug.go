// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package allocation

import (
	"cmp"
	"maps"
	"slices"
	"time"

	"github.com/prometheus/prometheus/model/labels"

	"github.com/open-telemetry/opentelemetry-operator/cmd/otel-allocator/internal/target"
)

// Weight states of a target in a DebugSnapshot.
const (
	WeightMeasured    = "measured"
	WeightEstimated   = "estimated"
	WeightNotMeasured = "not_measured"
)

// DebugTarget is a copy of one target's allocation state.
type DebugTarget struct {
	Hash      target.ItemHash
	Job       string
	URL       string
	Labels    labels.Labels
	Collector string
	// Group is the placement key; targets sharing it count once in a collector's load.
	Group target.ItemHash
	// Weight is zero when WeightState is WeightNotMeasured.
	Weight      int64
	WeightState string
	// EstimateSource says where an estimated weight comes from: job_median, global_median or default.
	EstimateSource string
	History        []int64
	// ObservedBy is the collector that reported scraping the target in the last poll.
	ObservedBy string
	// LastMoved is when the weighted strategy last moved the target; zero if never.
	LastMoved time.Time
}

// DebugCollector is a copy of one collector's allocation state.
type DebugCollector struct {
	Name    string
	Node    string
	IP      string
	Targets int
	// Load is the sum of target weights; zero for strategies without weights.
	Load int64
	// Fair is the load the rebalancer aims for: the fair share, or the heaviest target if larger.
	Fair  float64
	Over  bool
	Under bool
	Since time.Time
	Poll  *CollectorPoll
}

// WeightedDebug is the weighted strategy's state.
type WeightedDebug struct {
	Config       WeightedStrategyConfig
	WeightsSeen  bool
	Adopted      bool
	Polled       bool
	Settled      bool
	Started      time.Time
	LastPoll     time.Time
	PollRounds   int64
	PollAnswered int
	PollFailed   int
	GlobalMedian int64
	JobMedian    map[string]int64
	FairShare    float64
	TotalWeight  int64
	Unknown      int
	// Groups is the number of placement groups with more than one target.
	Groups int
}

// DebugSnapshot is a consistent copy of the allocator state, taken under its lock and safe to read without it.
type DebugSnapshot struct {
	Taken      time.Time
	Strategy   string
	Weighted   *WeightedDebug
	Collectors []DebugCollector
	Targets    []DebugTarget
	// Moves is the move log, newest first.
	Moves      []MoveRecord
	MoveTotals map[string]int64
}

// Debug returns a snapshot of the allocator for the debug UI. The lock is held only while copying.
func Debug(alloc Allocator) DebugSnapshot {
	a, ok := alloc.(*allocator)
	if !ok {
		return genericSnapshot(alloc)
	}
	snap := a.copyState()
	snap.finish()
	return snap
}

func genericSnapshot(alloc Allocator) DebugSnapshot {
	snap := DebugSnapshot{Taken: time.Now(), MoveTotals: map[string]int64{}}
	if alloc == nil {
		return snap
	}
	for _, c := range alloc.Collectors() {
		snap.Collectors = append(snap.Collectors, DebugCollector{Name: c.Name, Node: c.NodeName, IP: c.IP})
	}
	for _, item := range alloc.TargetItems() {
		snap.Targets = append(snap.Targets, DebugTarget{Hash: item.Hash(), Job: item.JobName, URL: item.TargetURL, Labels: item.Labels, Collector: item.CollectorName, WeightState: WeightNotMeasured})
	}
	snap.finish()
	return snap
}

func (a *allocator) copyState() DebugSnapshot {
	a.m.RLock()
	defer a.m.RUnlock()
	snap := DebugSnapshot{
		Taken:      time.Now(),
		Strategy:   a.strategy.GetName(),
		Collectors: make([]DebugCollector, 0, len(a.collectors)),
		Targets:    make([]DebugTarget, 0, len(a.targetItems)),
		Moves:      a.debug.moves.newestFirst(),
		MoveTotals: maps.Clone(a.debug.moves.totals),
	}
	if snap.MoveTotals == nil {
		snap.MoveTotals = map[string]int64{}
	}
	ws := a.weighted
	for _, c := range a.collectors {
		dc := DebugCollector{Name: c.Name, Node: c.NodeName, IP: c.IP, Since: a.debug.collectorSince[c.Name]}
		if p, ok := a.debug.poll.per[c.Name]; ok {
			cp := *p
			dc.Poll = &cp
		}
		snap.Collectors = append(snap.Collectors, dc)
	}
	members := map[target.ItemHash]int{}
	for h, item := range a.targetItems {
		dt := DebugTarget{Hash: h, Job: item.JobName, URL: item.TargetURL, Labels: item.Labels, Collector: item.CollectorName, WeightState: WeightNotMeasured}
		if ws != nil {
			key := item.PlacementKey()
			dt.Group = key
			members[key]++
			w, known := ws.weightOf(item)
			dt.Weight = w
			if known {
				dt.WeightState = WeightMeasured
				hist := ws.history[key]
				dt.History = make([]int64, 0, hist.n)
				for i := range hist.n {
					dt.History = append(dt.History, hist.values[(hist.next-hist.n+i+weightHistoryLen)%weightHistoryLen])
				}
			} else {
				dt.WeightState = WeightEstimated
				dt.EstimateSource = ws.estimateSource(item)
			}
			dt.ObservedBy = ws.observedOwner[h]
			dt.LastMoved = ws.lastMoved[key]
		}
		snap.Targets = append(snap.Targets, dt)
	}
	if ws != nil {
		snap.Weighted = &WeightedDebug{
			Config:       ws.cfg,
			WeightsSeen:  ws.weightsSeen,
			Adopted:      ws.adopted,
			Polled:       ws.polled,
			Settled:      ws.settled.Load(),
			Started:      ws.started,
			LastPoll:     a.debug.poll.last,
			PollRounds:   a.debug.poll.rounds,
			PollAnswered: a.debug.poll.answered,
			PollFailed:   a.debug.poll.failed,
			GlobalMedian: ws.globalMedian,
			JobMedian:    maps.Clone(ws.jobMedian),
		}
		for _, n := range members {
			if n > 1 {
				snap.Weighted.Groups++
			}
		}
	}
	return snap
}

// estimateSource mirrors the fallback order of weightOf.
func (s *weightedStrategy) estimateSource(item *target.Item) string {
	if _, ok := s.jobMedian[item.JobName]; ok {
		return "job_median"
	}
	if s.globalMedian > 0 {
		return "global_median"
	}
	return "default"
}

// finish computes loads and the rebalance view outside the lock, the same way plan does.
func (snap *DebugSnapshot) finish() {
	slices.SortFunc(snap.Collectors, func(a, b DebugCollector) int { return cmp.Compare(a.Name, b.Name) })
	idx := make(map[string]int, len(snap.Collectors))
	for i, c := range snap.Collectors {
		idx[c.Name] = i
	}
	heaviest := make([]int64, len(snap.Collectors))
	unknown := 0
	type slot struct {
		group     target.ItemHash
		collector int
	}
	// A group counts once per collector, at its heaviest member's weight.
	groupW := map[slot]int64{}
	for _, t := range snap.Targets {
		i, ok := idx[t.Collector]
		if !ok {
			continue
		}
		c := &snap.Collectors[i]
		c.Targets++
		if snap.Weighted == nil {
			continue
		}
		k := slot{t.Group, i}
		groupW[k] = max(groupW[k], t.Weight)
		if t.WeightState != WeightMeasured {
			unknown++
		}
	}
	var weights []int64
	var total int64
	for k, w := range groupW {
		snap.Collectors[k.collector].Load += w
		heaviest[k.collector] = max(heaviest[k.collector], w)
		weights = append(weights, w)
		total += w
	}
	if snap.Weighted == nil || len(snap.Collectors) == 0 || total == 0 {
		return
	}
	w := snap.Weighted
	w.TotalWeight, w.Unknown = total, unknown
	w.FairShare = fairShare(weights, total, len(snap.Collectors))
	t := w.Config.RebalanceThreshold
	for i := range snap.Collectors {
		c := &snap.Collectors[i]
		c.Fair = max(w.FairShare, float64(heaviest[i]))
		c.Over = float64(c.Load)/c.Fair > 1+t
		c.Under = float64(c.Load) < w.FairShare*(1-t)
	}
}
