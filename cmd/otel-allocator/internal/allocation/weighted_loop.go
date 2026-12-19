// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package allocation

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// StartBackground starts work the allocator's strategy does outside allocation calls, such as
// polling collector weights. It returns at once and stops when ctx is done.
func StartBackground(ctx context.Context, alloc Allocator) {
	a, ok := alloc.(*allocator)
	if !ok || a.weighted == nil {
		return
	}
	go a.runWeightLoop(ctx)
}

// Settled returns a check that is false while the first allocation may still be partial: some
// service discovery providers report after others, and serving then would drop targets that
// collectors already scrape. Strategies other than weighted are always settled.
func Settled(alloc Allocator) func() bool {
	a, ok := alloc.(*allocator)
	if !ok || a.weighted == nil {
		return func() bool { return true }
	}
	return a.settled
}

// settled is true once discovery has every target collectors reported in the last poll, or
// after two poll intervals, so a target that disappeared meanwhile cannot hold it back forever.
func (a *allocator) settled() bool {
	ws := a.weighted
	if ws.settled.Load() {
		return true
	}
	a.m.RLock()
	defer a.m.RUnlock()
	if ws.now().Sub(ws.started) >= 2*ws.cfg.PollInterval {
		ws.settled.Store(true)
		return true
	}
	if !ws.polled {
		return false
	}
	for h := range ws.observedOwner {
		if _, ok := a.targetItems[h]; !ok {
			return false
		}
	}
	ws.settled.Store(true)
	return true
}

func (a *allocator) runWeightLoop(ctx context.Context) {
	ticker := time.NewTicker(a.weighted.cfg.PollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-a.pollNow:
		}
		a.pollWeights(ctx)
	}
}

// pollWeights fetches weights without holding the allocator lock, then applies them under it.
func (a *allocator) pollWeights(ctx context.Context) {
	endpoints := a.collectorEndpoints()
	if len(endpoints) == 0 {
		return
	}
	reports := fetchAll(ctx, a.weighted.fetcher, endpoints, a.weighted.cfg.PollTimeout)
	a.applyWeightReports(reports)
}

func (a *allocator) collectorEndpoints() map[string]string {
	a.m.RLock()
	defer a.m.RUnlock()
	out := make(map[string]string, len(a.collectors))
	for name, c := range a.collectors {
		out[name] = c.IP
	}
	return out
}

// applyWeightReports updates weights and performs the moves the strategy plans.
func (a *allocator) applyWeightReports(reports []collectorReport) {
	a.m.Lock()
	defer a.m.Unlock()
	ws := a.weighted
	a.debug.poll.record(reports, ws.now())
	ok := ws.ingest(reports, a.targetItems)
	ws.recomputeLoads(a.targetItems, a.collectors)
	if ok {
		for _, m := range ws.adoptObserved(a.targetItems, a.collectors) {
			a.moveTarget(m)
		}
		for _, m := range ws.rejoinSplit(a.targetItems, a.collectors) {
			a.moveTarget(m)
		}
		moves := ws.plan(a.targetItems, a.collectors)
		for _, m := range moves {
			a.moveTarget(m)
		}
		if len(moves) > 0 {
			a.log.Info("Rebalanced targets by weight", "moves", len(moves))
		}
	}
	ws.recordLoads()
}

// moveTarget reassigns a target to another collector. The caller must hold the lock.
func (a *allocator) moveTarget(m move) {
	to, ok := a.collectors[m.to]
	if !ok || m.item.CollectorName != m.from {
		return
	}
	a.recordMove(m)
	a.unassignTargetItem(m.item)
	m.item.CollectorName = to.Name
	a.loadAware.onAssign(m.item, to.Name)
	a.addCollectorTargetItemMapping(m.item)
	to.NumTargets++
	to.TargetsPerJob[m.item.JobName]++
	a.targetsPerCollector.Record(context.Background(), int64(to.NumTargets), metric.WithAttributes(attribute.String("collector_name", to.Name), attribute.String("strategy", a.strategy.GetName())))
	a.weighted.markMoved(m)
}
