// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package allocation

import (
	"cmp"
	"context"
	"encoding/binary"
	"slices"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/go-logr/logr"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/open-telemetry/opentelemetry-operator/cmd/otel-allocator/internal/target"
)

const weightedStrategyName = "weighted"

// Defaults so `allocation_strategy: weighted` works without a weighted section.
const (
	DefaultWeightsPort         = 8429
	DefaultWeightsPath         = "/api/v1/allocator/weights"
	DefaultPollInterval        = 60 * time.Second
	DefaultPollTimeout         = 10 * time.Second
	DefaultRebalanceThreshold  = 0.2
	DefaultMaxMovesPerInterval = 5
	DefaultMinMoveInterval     = 10 * time.Minute
)

// weightHistoryLen is how many polls the max-smoothing window spans.
const weightHistoryLen = 3

// WeightedStrategyConfig holds the configuration options for the weighted strategy. Zero values mean default.
type WeightedStrategyConfig struct {
	WeightsPort         int
	WeightsPath         string
	PollInterval        time.Duration
	PollTimeout         time.Duration
	RebalanceThreshold  float64
	MaxMovesPerInterval int
	MinMoveInterval     time.Duration
}

func (c WeightedStrategyConfig) withDefaults() WeightedStrategyConfig {
	if c.WeightsPort == 0 {
		c.WeightsPort = DefaultWeightsPort
	}
	if c.WeightsPath == "" {
		c.WeightsPath = DefaultWeightsPath
	}
	if c.PollInterval <= 0 {
		c.PollInterval = DefaultPollInterval
	}
	if c.PollTimeout <= 0 {
		c.PollTimeout = min(DefaultPollTimeout, c.PollInterval)
	}
	if c.RebalanceThreshold <= 0 {
		c.RebalanceThreshold = DefaultRebalanceThreshold
	}
	if c.MaxMovesPerInterval <= 0 {
		c.MaxMovesPerInterval = DefaultMaxMovesPerInterval
	}
	if c.MinMoveInterval <= 0 {
		c.MinMoveInterval = DefaultMinMoveInterval
	}
	return c
}

// loadAwareStrategy is a strategy that tracks per-collector load from the allocator's assignments.
// All methods are called with the allocator's lock held.
type loadAwareStrategy interface {
	Strategy
	onAssign(item *target.Item, collector string)
	onUnassign(item *target.Item, collector string)
	sortForPlacement(items []*target.Item)
}

var (
	_ Strategy          = &weightedStrategy{}
	_ loadAwareStrategy = &weightedStrategy{}
)

// weightHistory is a ring of the last reported sample counts for one target.
type weightHistory struct {
	values [weightHistoryLen]int64
	n      int
	next   int
}

func (h *weightHistory) add(v int64) {
	h.values[h.next] = v
	h.next = (h.next + 1) % weightHistoryLen
	h.n = min(h.n+1, weightHistoryLen)
}

// max smooths out a single short or failed scrape.
func (h *weightHistory) max() int64 {
	var m int64
	for i := range h.n {
		m = max(m, h.values[i])
	}
	return m
}

// weightedStrategy places targets by reported sample count and rebalances conservatively.
// State is only touched under the allocator's lock, so it needs no lock of its own.
type weightedStrategy struct {
	cfg WeightedStrategyConfig
	log logr.Logger
	now func() time.Time

	history map[target.ItemHash]*weightHistory
	// observedOwner is who scraped each target in the last successful poll.
	observedOwner map[target.ItemHash]string
	lastMoved     map[target.ItemHash]time.Time
	jobMedian     map[string]int64
	globalMedian  int64
	loads         map[string]int64
	// pollOK holds collectors whose latest poll succeeded; only they receive rebalancing moves.
	pollOK map[string]bool

	weightsSeen bool
	adopted     bool
	// started and polled feed Settled: the first poll tells which targets collectors already scrape.
	started time.Time
	polled  bool
	// settled is read on every request once the gate opens, so it is checked without the lock.
	settled            atomic.Bool
	unavailableLogged  bool
	fetcher            weightFetcher
	collectorWeight    metric.Int64Gauge
	moves              metric.Int64Counter
	pollErrors         metric.Int64Counter
	unknownWeightGauge metric.Int64Gauge
}

func newWeightedStrategy(cfg WeightedStrategyConfig) (*weightedStrategy, error) {
	cfg = cfg.withDefaults()
	meter := otel.GetMeterProvider().Meter("targetallocator")
	collectorWeight, err := meter.Int64Gauge("opentelemetry_allocator_collector_weight", metric.WithDescription("Sum of the weights (samples per scrape) of the targets assigned to each collector."))
	if err != nil {
		return nil, err
	}
	moves, err := meter.Int64Counter("opentelemetry_allocator_weighted_moves", metric.WithDescription("Number of targets moved between collectors by the weighted strategy."))
	if err != nil {
		return nil, err
	}
	pollErrors, err := meter.Int64Counter("opentelemetry_allocator_weight_poll_errors", metric.WithDescription("Number of failed weight polls per collector."))
	if err != nil {
		return nil, err
	}
	unknown, err := meter.Int64Gauge("opentelemetry_allocator_targets_unknown_weight", metric.WithDescription("Number of assigned targets without a reported weight."))
	if err != nil {
		return nil, err
	}
	return &weightedStrategy{
		cfg:                cfg,
		log:                logr.Discard(),
		now:                time.Now,
		started:            time.Now(),
		history:            map[target.ItemHash]*weightHistory{},
		observedOwner:      map[target.ItemHash]string{},
		lastMoved:          map[target.ItemHash]time.Time{},
		jobMedian:          map[string]int64{},
		loads:              map[string]int64{},
		pollOK:             map[string]bool{},
		fetcher:            newHTTPWeightFetcher(cfg),
		collectorWeight:    collectorWeight,
		moves:              moves,
		pollErrors:         pollErrors,
		unknownWeightGauge: unknown,
	}, nil
}

func (*weightedStrategy) GetName() string {
	return weightedStrategyName
}

// weightOf returns the smoothed weight of a target, or an estimate when it was never reported.
func (s *weightedStrategy) weightOf(item *target.Item) (int64, bool) {
	if h, ok := s.history[item.Hash()]; ok && h.n > 0 {
		return max(h.max(), 1), true
	}
	if m, ok := s.jobMedian[item.JobName]; ok {
		return m, false
	}
	if s.globalMedian > 0 {
		return s.globalMedian, false
	}
	return 1, false
}

func (s *weightedStrategy) GetCollectorForTarget(collectors map[string]*Collector, item *target.Item) (*Collector, error) {
	if item.CollectorName != "" {
		if col, ok := collectors[item.CollectorName]; ok {
			return col, nil
		}
	}
	// Keep a target where it is already scraped (e.g. after an allocator restart) to avoid churn.
	if owner, ok := s.observedOwner[item.Hash()]; ok {
		if col, ok := collectors[owner]; ok {
			return col, nil
		}
	}
	var best *Collector
	var bestLoad int64
	var bestScore uint64
	for _, c := range collectors {
		load := s.loads[c.Name]
		score := rendezvous(item.Hash(), c.Name)
		if best == nil || load < bestLoad || (load == bestLoad && (score > bestScore || (score == bestScore && c.Name < best.Name))) {
			best, bestLoad, bestScore = c, load, score
		}
	}
	return best, nil
}

// rendezvous breaks load ties deterministically while still spreading targets.
func rendezvous(h target.ItemHash, collector string) uint64 {
	d := xxhash.New()
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], uint64(h))
	_, _ = d.Write(buf[:])
	_, _ = d.WriteString(collector)
	return d.Sum64()
}

func (s *weightedStrategy) SetCollectors(collectors map[string]*Collector) {
	for name := range s.loads {
		if _, ok := collectors[name]; !ok {
			delete(s.loads, name)
			s.collectorWeight.Record(context.Background(), 0, collectorAttrs(name))
		}
	}
	for name := range collectors {
		if _, ok := s.loads[name]; !ok {
			s.loads[name] = 0
		}
	}
}

func (s *weightedStrategy) onAssign(item *target.Item, collector string) {
	w, _ := s.weightOf(item)
	s.loads[collector] += w
}

func (s *weightedStrategy) onUnassign(item *target.Item, collector string) {
	if _, ok := s.loads[collector]; !ok {
		return
	}
	w, _ := s.weightOf(item)
	s.loads[collector] -= w
}

// sortForPlacement orders heaviest first so greedy least-loaded placement packs well and is deterministic.
func (s *weightedStrategy) sortForPlacement(items []*target.Item) {
	slices.SortFunc(items, func(a, b *target.Item) int {
		wa, _ := s.weightOf(a)
		wb, _ := s.weightOf(b)
		if c := cmp.Compare(wb, wa); c != 0 {
			return c
		}
		return cmp.Compare(a.Hash(), b.Hash())
	})
}

func collectorAttrs(name string) metric.MeasurementOption {
	return metric.WithAttributes(attribute.String("collector_name", name), attribute.String("strategy", weightedStrategyName))
}

// collectorReport is one collector's answer to a weight poll.
type collectorReport struct {
	collector string
	targets   []reportedTarget
	err       error
}

// ingest folds a poll round into the weight history. It returns false if no collector answered.
func (s *weightedStrategy) ingest(reports []collectorReport, targets map[target.ItemHash]*target.Item) bool {
	slices.SortFunc(reports, func(a, b collectorReport) int { return cmp.Compare(a.collector, b.collector) })
	perPoll := map[target.ItemHash]int64{}
	owners := map[target.ItemHash]string{}
	answered := 0
	s.polled = true
	clear(s.pollOK)
	for _, r := range reports {
		if r.err != nil {
			s.pollErrors.Add(context.Background(), 1, collectorAttrs(r.collector))
			s.log.V(1).Info("weight poll failed", "collector", r.collector, "error", r.err)
			continue
		}
		answered++
		s.pollOK[r.collector] = true
		for _, t := range r.targets {
			id, err := strconv.ParseUint(t.ID, 10, 64)
			if err != nil {
				continue
			}
			h := target.ItemHash(id)
			item := targets[h]
			// Owners of targets not discovered yet are kept: at startup the first poll can run before discovery.
			if prev, ok := owners[h]; !ok || (item != nil && item.CollectorName == r.collector && prev != r.collector) {
				owners[h] = r.collector
			}
			if item == nil {
				continue
			}
			if !t.Up || t.Samples < 0 {
				continue
			}
			perPoll[h] = max(perPoll[h], t.Samples)
		}
	}
	if answered == 0 {
		if !s.unavailableLogged && len(reports) > 0 {
			s.log.Info("No collector serves target weights; weighted strategy is assigning by target count", "port", s.cfg.WeightsPort, "path", s.cfg.WeightsPath)
			s.unavailableLogged = true
		}
		return false
	}
	if s.unavailableLogged {
		s.log.Info("Collector target weights are available again")
		s.unavailableLogged = false
	}
	s.observedOwner = owners
	for h, v := range perPoll {
		hist, ok := s.history[h]
		if !ok {
			hist = &weightHistory{}
			s.history[h] = hist
		}
		hist.add(v)
	}
	for h := range s.history {
		if _, ok := targets[h]; !ok {
			delete(s.history, h)
		}
	}
	for h := range s.lastMoved {
		if _, ok := targets[h]; !ok {
			delete(s.lastMoved, h)
		}
	}
	s.weightsSeen = s.weightsSeen || len(s.history) > 0
	s.recomputeMedians(targets)
	return true
}

func (s *weightedStrategy) recomputeMedians(targets map[target.ItemHash]*target.Item) {
	perJob := map[string][]int64{}
	var all []int64
	for h, hist := range s.history {
		if hist.n == 0 {
			continue
		}
		w := max(hist.max(), 1)
		perJob[targets[h].JobName] = append(perJob[targets[h].JobName], w)
		all = append(all, w)
	}
	s.jobMedian = make(map[string]int64, len(perJob))
	for job, ws := range perJob {
		s.jobMedian[job] = median(ws)
	}
	s.globalMedian = median(all)
}

func median(ws []int64) int64 {
	if len(ws) == 0 {
		return 0
	}
	slices.Sort(ws)
	return ws[len(ws)/2]
}

// recomputeLoads rebuilds per-collector load after weights changed and reports metrics.
func (s *weightedStrategy) recomputeLoads(targets map[target.ItemHash]*target.Item, collectors map[string]*Collector) {
	for name := range s.loads {
		s.loads[name] = 0
	}
	var unknown int64
	for _, item := range targets {
		if _, ok := collectors[item.CollectorName]; !ok {
			continue
		}
		w, known := s.weightOf(item)
		if !known {
			unknown++
		}
		s.loads[item.CollectorName] += w
	}
	s.unknownWeightGauge.Record(context.Background(), unknown, metric.WithAttributes(attribute.String("strategy", weightedStrategyName)))
}

func (s *weightedStrategy) recordLoads() {
	for name, load := range s.loads {
		s.collectorWeight.Record(context.Background(), load, collectorAttrs(name))
	}
}

// move is one planned reassignment.
type move struct {
	item     *target.Item
	from, to string
	reason   string
}

// adoptObserved returns moves that align assignments with where targets are actually scraped.
// It runs once, on the first successful poll, so an allocator restart doesn't reshuffle collectors.
func (s *weightedStrategy) adoptObserved(targets map[target.ItemHash]*target.Item, collectors map[string]*Collector) []move {
	// Without targets there is nothing to adopt yet; wait for the first poll that has some.
	if s.adopted || len(targets) == 0 {
		return nil
	}
	s.adopted = true
	var moves []move
	for h, owner := range s.observedOwner {
		item := targets[h]
		if item == nil || item.CollectorName == owner || item.CollectorName == "" {
			continue
		}
		if _, ok := collectors[owner]; !ok {
			continue
		}
		moves = append(moves, move{item: item, from: item.CollectorName, to: owner, reason: "adopt"})
	}
	slices.SortFunc(moves, func(a, b move) int { return cmp.Compare(a.item.Hash(), b.item.Hash()) })
	return moves
}

type candidate struct {
	item  *target.Item
	w     int64
	known bool
}

// plan picks up to MaxMovesPerInterval moves. Each move sends one known-weight target from an
// overloaded collector to the least loaded one, only if that strictly lowers the larger of the two loads.
func (s *weightedStrategy) plan(targets map[target.ItemHash]*target.Item, collectors map[string]*Collector) []move {
	if len(collectors) < 2 {
		return nil
	}
	names := make([]string, 0, len(collectors))
	for name := range collectors {
		names = append(names, name)
	}
	slices.Sort(names)

	loads := make(map[string]int64, len(names))
	byCol := make(map[string][]candidate, len(names))
	var weights []int64
	var total int64
	for _, item := range targets {
		if _, ok := collectors[item.CollectorName]; !ok {
			continue
		}
		w, known := s.weightOf(item)
		loads[item.CollectorName] += w
		byCol[item.CollectorName] = append(byCol[item.CollectorName], candidate{item: item, w: w, known: known})
		weights = append(weights, w)
		total += w
	}
	if total == 0 {
		return nil
	}
	for _, name := range names {
		slices.SortFunc(byCol[name], func(a, b candidate) int { return cmp.Compare(a.item.Hash(), b.item.Hash()) })
	}
	share := fairShare(weights, total, len(names))
	t := s.cfg.RebalanceThreshold
	now := s.now()
	movedNow := map[target.ItemHash]bool{}

	// fair is a collector's target load: the share, or its heaviest target if that alone exceeds it.
	fair := func(name string) float64 {
		f := share
		for _, c := range byCol[name] {
			f = max(f, float64(c.w))
		}
		return f
	}

	var moves []move
	for len(moves) < s.cfg.MaxMovesPerInterval {
		// A collector that does not answer polls has an unknown real load, so it gets no moves.
		dst := ""
		for _, n := range names {
			if s.pollOK[n] && (dst == "" || loads[n] < loads[dst]) {
				dst = n
			}
		}
		if dst == "" {
			break
		}
		type src struct {
			name  string
			ratio float64
		}
		var over, above []src
		for _, n := range names {
			if n == dst {
				continue
			}
			f := fair(n)
			r := float64(loads[n]) / f
			if r > 1+t {
				over = append(over, src{n, r})
			} else if float64(loads[n]) > share {
				above = append(above, src{n, r})
			}
		}
		sources := over
		// An underloaded collector (e.g. a new one) pulls from collectors above the share.
		if len(sources) == 0 && float64(loads[dst]) < share*(1-t) {
			sources = above
		}
		if len(sources) == 0 {
			break
		}
		slices.SortStableFunc(sources, func(a, b src) int { return cmp.Compare(b.ratio, a.ratio) })

		var chosen *candidate
		var from string
		for _, sc := range sources {
			gap := loads[sc.name] - loads[dst]
			var best *candidate
			var bestGain int64
			for i := range byCol[sc.name] {
				c := &byCol[sc.name][i]
				if !c.known || c.w <= 0 || c.w >= gap || movedNow[c.item.Hash()] {
					continue
				}
				if last, ok := s.lastMoved[c.item.Hash()]; ok && now.Sub(last) < s.cfg.MinMoveInterval {
					continue
				}
				// Gain is how much the larger of the two loads drops.
				gain := min(c.w, gap-c.w)
				if best == nil || gain > bestGain {
					best, bestGain = c, gain
				}
			}
			if best != nil {
				chosen, from = best, sc.name
				break
			}
		}
		if chosen == nil {
			break
		}
		movedNow[chosen.item.Hash()] = true
		moves = append(moves, move{item: chosen.item, from: from, to: dst, reason: "rebalance"})
		loads[from] -= chosen.w
		loads[dst] += chosen.w
		byCol[from] = slices.DeleteFunc(byCol[from], func(c candidate) bool { return c.item == chosen.item })
		byCol[dst] = append(byCol[dst], candidate{item: chosen.item, w: chosen.w, known: true})
	}
	return moves
}

// fairShare is the mean load once targets heavier than the mean are given a collector each.
func fairShare(weights []int64, total int64, n int) float64 {
	ws := slices.Clone(weights)
	slices.SortFunc(ws, func(a, b int64) int { return cmp.Compare(b, a) })
	rem := total
	k := 0
	for k < n-1 && k < len(ws) && ws[k]*int64(n-k) > rem {
		rem -= ws[k]
		k++
	}
	return float64(rem) / float64(n-k)
}

func (s *weightedStrategy) markMoved(m move) {
	s.lastMoved[m.item.Hash()] = s.now()
	s.moves.Add(context.Background(), 1, metric.WithAttributes(attribute.String("reason", m.reason), attribute.String("strategy", weightedStrategyName)))
}
