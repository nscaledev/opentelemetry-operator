// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package allocation

import (
	"time"

	"github.com/open-telemetry/opentelemetry-operator/cmd/otel-allocator/internal/diff"
	"github.com/open-telemetry/opentelemetry-operator/cmd/otel-allocator/internal/target"
)

// MoveLogSize bounds the in-memory log of reassignments kept for the debug UI.
const MoveLogSize = 1000

// Reasons a target moves from one collector to another.
const (
	MoveReasonAdopt            = "adopt"
	MoveReasonRebalance        = "rebalance"
	MoveReasonCollectorAdded   = "collector_added"
	MoveReasonCollectorRemoved = "collector_removed"
)

// MoveRecord is one reassignment of a target to another collector.
type MoveRecord struct {
	Time      time.Time
	Target    target.ItemHash
	Job       string
	TargetURL string
	From      string
	To        string
	Reason    string
	// Weight is the target's weight when it moved; WeightKnown is false for estimates.
	Weight      int64
	WeightKnown bool
	// FromLoad and ToLoad are the collectors' total weights just before the move, when HasLoads.
	FromLoad int64
	ToLoad   int64
	HasLoads bool
}

// moveLog is a ring of the last MoveLogSize moves. It is only touched under the allocator lock.
type moveLog struct {
	buf    []MoveRecord
	next   int
	totals map[string]int64
}

func (l *moveLog) add(r MoveRecord) {
	if l.totals == nil {
		l.totals = map[string]int64{}
	}
	l.totals[r.Reason]++
	if len(l.buf) < MoveLogSize {
		l.buf = append(l.buf, r)
		return
	}
	l.buf[l.next] = r
	l.next = (l.next + 1) % MoveLogSize
}

// newestFirst copies the log, most recent move first.
func (l *moveLog) newestFirst() []MoveRecord {
	n := len(l.buf)
	out := make([]MoveRecord, n)
	for i := range n {
		out[i] = l.buf[(l.next-1-i+2*n)%n]
	}
	return out
}

// CollectorPoll is the result of the last weight polls of one collector.
type CollectorPoll struct {
	LastAttempt time.Time
	LastSuccess time.Time
	LastError   string
	// Reported is how many targets the collector reported in its last successful answer.
	Reported int
	// Failures counts consecutive failed polls.
	Failures int
}

type pollStatus struct {
	last     time.Time
	rounds   int64
	answered int
	failed   int
	per      map[string]*CollectorPoll
}

func (p *pollStatus) record(reports []collectorReport, now time.Time) {
	if p.per == nil {
		p.per = map[string]*CollectorPoll{}
	}
	seen := make(map[string]bool, len(reports))
	p.last, p.answered, p.failed = now, 0, 0
	p.rounds++
	for _, r := range reports {
		seen[r.collector] = true
		cp, ok := p.per[r.collector]
		if !ok {
			cp = &CollectorPoll{}
			p.per[r.collector] = cp
		}
		cp.LastAttempt = now
		if r.err != nil {
			p.failed++
			cp.Failures++
			cp.LastError = r.err.Error()
			continue
		}
		p.answered++
		cp.Failures = 0
		cp.LastError = ""
		cp.LastSuccess = now
		cp.Reported = len(r.targets)
	}
	// Every live collector is polled, so a missing name is a collector that left.
	for name := range p.per {
		if !seen[name] {
			delete(p.per, name)
		}
	}
}

// debugState is bookkeeping for the debug UI. It is only touched under the allocator lock.
type debugState struct {
	moves          moveLog
	poll           pollStatus
	collectorSince map[string]time.Time
}

// recordMove logs a planned move before it is applied, while the loads still show the decision inputs.
func (a *allocator) recordMove(m move) {
	r := MoveRecord{Time: time.Now(), Target: m.item.Hash(), Job: m.item.JobName, TargetURL: m.item.TargetURL, From: m.from, To: m.to, Reason: m.reason}
	if ws := a.weighted; ws != nil {
		r.Weight, r.WeightKnown = ws.weightOf(m.item)
		r.FromLoad, r.ToLoad, r.HasLoads = ws.loads[m.from], ws.loads[m.to], true
	}
	a.debug.moves.add(r)
}

// assignments returns each target's collector; handleCollectors compares it with the result.
func (a *allocator) assignments() map[target.ItemHash]string {
	out := make(map[target.ItemHash]string, len(a.targetItems))
	for h, item := range a.targetItems {
		if item.CollectorName != "" {
			out[h] = item.CollectorName
		}
	}
	return out
}

// recordCollectorChange logs the targets a collector set change moved.
func (a *allocator) recordCollectorChange(before map[target.ItemHash]string, changes diff.Changes[string, *Collector]) {
	now := time.Now()
	if a.debug.collectorSince == nil {
		a.debug.collectorSince = map[string]time.Time{}
	}
	for name := range changes.Removals() {
		delete(a.debug.collectorSince, name)
	}
	for name := range changes.Additions() {
		a.debug.collectorSince[name] = now
	}
	for h, from := range before {
		item, ok := a.targetItems[h]
		if !ok || item.CollectorName == "" || item.CollectorName == from {
			continue
		}
		reason := MoveReasonCollectorAdded
		if _, alive := a.collectors[from]; !alive || len(changes.Additions()) == 0 {
			reason = MoveReasonCollectorRemoved
		}
		r := MoveRecord{Time: now, Target: h, Job: item.JobName, TargetURL: item.TargetURL, From: from, To: item.CollectorName, Reason: reason}
		if a.weighted != nil {
			r.Weight, r.WeightKnown = a.weighted.weightOf(item)
		}
		a.debug.moves.add(r)
	}
}
