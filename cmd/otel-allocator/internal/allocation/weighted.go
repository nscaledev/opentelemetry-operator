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

// groupSlot is a placement group's members on one collector and the load the group adds there.
type groupSlot struct {
	n int
	w int64
}

// weightedStrategy places targets by reported sample count and rebalances conservatively.
// Targets with the same placement key form a group: a collector that skips duplicate scrapes
// scrapes the group once, so the group is placed and moved as one unit and counts once in the load.
// State is only touched under the allocator's lock, so it needs no lock of its own.
type weightedStrategy struct {
	cfg WeightedStrategyConfig
	log logr.Logger
	now func() time.Time

	// history and lastMoved are keyed by placement key.
	history map[target.ItemHash]*weightHistory
	// observedOwner is who scraped each target in the last successful poll.
	observedOwner map[target.ItemHash]string
	// observedGroupOwner is, per placement key, the collector that reported the most samples for the group.
	observedGroupOwner map[target.ItemHash]string
	lastMoved          map[target.ItemHash]time.Time
	// groups holds, per placement key, the group's members on each collector.
	groups       map[target.ItemHash]map[string]*groupSlot
	jobMedian    map[string]int64
	globalMedian int64
	loads        map[string]int64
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
		observedGroupOwner: map[target.ItemHash]string{},
		lastMoved:          map[target.ItemHash]time.Time{},
		groups:             map[target.ItemHash]map[string]*groupSlot{},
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

// weightOf returns the smoothed weight of a target's group, or an estimate when it was never reported.
func (s *weightedStrategy) weightOf(item *target.Item) (int64, bool) {
	if h, ok := s.history[item.PlacementKey()]; ok && h.n > 0 {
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
	// A duplicate is only skipped when its group shares a collector.
	if owner, ok := s.groupOwner(item.PlacementKey(), collectors); ok {
		return collectors[owner], nil
	}
	if item.CollectorName != "" {
		if col, ok := collectors[item.CollectorName]; ok {
			return col, nil
		}
	}
	// Keep a target where it is already scraped (e.g. after an allocator restart) to avoid churn.
	if owner, ok := s.observedGroupOwner[item.PlacementKey()]; ok {
		if col, ok := collectors[owner]; ok {
			return col, nil
		}
	}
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

// groupOwner returns the live collector holding most of a group's members, ties by name.
func (s *weightedStrategy) groupOwner(key target.ItemHash, collectors map[string]*Collector) (string, bool) {
	owner, n := "", 0
	for name, slot := range s.groups[key] {
		if _, ok := collectors[name]; !ok {
			continue
		}
		if slot.n > n || (slot.n == n && name < owner) {
			owner, n = name, slot.n
		}
	}
	return owner, n > 0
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
	// Targets of a removed collector are unassigned without onUnassign.
	for key, byCol := range s.groups {
		for name := range byCol {
			if _, ok := collectors[name]; !ok {
				delete(byCol, name)
			}
		}
		if len(byCol) == 0 {
			delete(s.groups, key)
		}
	}
	for name := range collectors {
		if _, ok := s.loads[name]; !ok {
			s.loads[name] = 0
		}
	}
}

// onAssign adds a group's load once per collector: the max of its members' weights, as it is scraped once.
func (s *weightedStrategy) onAssign(item *target.Item, collector string) {
	w, _ := s.weightOf(item)
	key := item.PlacementKey()
	byCol := s.groups[key]
	if byCol == nil {
		byCol = map[string]*groupSlot{}
		s.groups[key] = byCol
	}
	slot := byCol[collector]
	if slot == nil {
		slot = &groupSlot{}
		byCol[collector] = slot
	}
	slot.n++
	if w > slot.w {
		s.loads[collector] += w - slot.w
		slot.w = w
	}
}

func (s *weightedStrategy) onUnassign(item *target.Item, collector string) {
	key := item.PlacementKey()
	slot, ok := s.groups[key][collector]
	if !ok {
		return
	}
	slot.n--
	if slot.n > 0 {
		return
	}
	if _, ok := s.loads[collector]; ok {
		s.loads[collector] -= slot.w
	}
	delete(s.groups[key], collector)
	if len(s.groups[key]) == 0 {
		delete(s.groups, key)
	}
}

// sortForPlacement orders heaviest first so greedy least-loaded placement packs well and is deterministic.
func (s *weightedStrategy) sortForPlacement(items []*target.Item) {
	slices.SortFunc(items, func(a, b *target.Item) int {
		wa, _ := s.weightOf(a)
		wb, _ := s.weightOf(b)
		if c := cmp.Compare(wb, wa); c != 0 {
			return c
		}
		if c := cmp.Compare(a.PlacementKey(), b.PlacementKey()); c != 0 {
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
	// perPoll is keyed by placement key: a collector that skips duplicates reports only one copy.
	perPoll := map[target.ItemHash]int64{}
	owners := map[target.ItemHash]string{}
	samples := map[target.ItemHash]int64{}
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
			samples[h] = max(samples[h], t.Samples)
			key := item.PlacementKey()
			perPoll[key] = max(perPoll[key], t.Samples)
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
	s.observedGroupOwner = groupOwners(owners, samples, targets)
	for h, v := range perPoll {
		hist, ok := s.history[h]
		if !ok {
			hist = &weightHistory{}
			s.history[h] = hist
		}
		hist.add(v)
	}
	live := make(map[target.ItemHash]bool, len(targets))
	for _, item := range targets {
		live[item.PlacementKey()] = true
	}
	for key := range s.history {
		if !live[key] {
			delete(s.history, key)
		}
	}
	for key := range s.lastMoved {
		if !live[key] {
			delete(s.lastMoved, key)
		}
	}
	s.weightsSeen = s.weightsSeen || len(s.history) > 0
	s.recomputeMedians(targets)
	return true
}

// groupOwners picks, per placement key, the observed owner of the copy with the most samples, ties by collector name.
func groupOwners(owners map[target.ItemHash]string, samples map[target.ItemHash]int64, targets map[target.ItemHash]*target.Item) map[target.ItemHash]string {
	out := map[target.ItemHash]string{}
	best := map[target.ItemHash]int64{}
	for h, owner := range owners {
		item := targets[h]
		if item == nil {
			continue
		}
		key := item.PlacementKey()
		w, ok := samples[h]
		if !ok {
			w = -1
		}
		prev, seen := out[key]
		if !seen || w > best[key] || (w == best[key] && owner < prev) {
			out[key], best[key] = owner, w
		}
	}
	return out
}

func (s *weightedStrategy) recomputeMedians(targets map[target.ItemHash]*target.Item) {
	perJob := map[string][]int64{}
	var all []int64
	type keyJob struct {
		key target.ItemHash
		job string
	}
	seenJob := map[keyJob]bool{}
	seenKey := map[target.ItemHash]bool{}
	for _, item := range targets {
		key := item.PlacementKey()
		hist, ok := s.history[key]
		if !ok || hist.n == 0 {
			continue
		}
		w := max(hist.max(), 1)
		if kj := (keyJob{key, item.JobName}); !seenJob[kj] {
			seenJob[kj] = true
			perJob[item.JobName] = append(perJob[item.JobName], w)
		}
		if !seenKey[key] {
			seenKey[key] = true
			all = append(all, w)
		}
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
	clear(s.groups)
	var unknown int64
	for _, item := range targets {
		if _, ok := collectors[item.CollectorName]; !ok {
			continue
		}
		if _, known := s.weightOf(item); !known {
			unknown++
		}
		s.onAssign(item, item.CollectorName)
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
// A group observed on several collectors goes whole to the owner of its most reported copy.
func (s *weightedStrategy) adoptObserved(targets map[target.ItemHash]*target.Item, collectors map[string]*Collector) []move {
	// Without targets there is nothing to adopt yet; wait for the first poll that has some.
	if s.adopted || len(targets) == 0 {
		return nil
	}
	s.adopted = true
	var moves []move
	for _, item := range targets {
		owner, ok := s.observedGroupOwner[item.PlacementKey()]
		if !ok || item.CollectorName == owner || item.CollectorName == "" {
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

// rejoinSplit returns moves that put a placement group assigned to several collectors on one of them.
// A scrape-config reload can give two groups the same key while each keeps its collector.
// The group goes to its observed owner if that collector holds a copy, else to the collector
// holding the most copies, ties by collector name.
func (s *weightedStrategy) rejoinSplit(targets map[target.ItemHash]*target.Item, collectors map[string]*Collector) []move {
	holders := map[target.ItemHash]map[string]int{}
	for _, item := range targets {
		if _, ok := collectors[item.CollectorName]; !ok {
			continue
		}
		key := item.PlacementKey()
		if holders[key] == nil {
			holders[key] = map[string]int{}
		}
		holders[key][item.CollectorName]++
	}
	dest := map[target.ItemHash]string{}
	for key, cols := range holders {
		if len(cols) < 2 {
			continue
		}
		best := s.observedGroupOwner[key]
		if cols[best] == 0 {
			best = ""
			for name, n := range cols {
				if best == "" || n > cols[best] || (n == cols[best] && name < best) {
					best = name
				}
			}
		}
		dest[key] = best
	}
	var moves []move
	for _, item := range targets {
		to, ok := dest[item.PlacementKey()]
		if !ok || item.CollectorName == to {
			continue
		}
		if _, ok := collectors[item.CollectorName]; !ok {
			continue
		}
		moves = append(moves, move{item: item, from: item.CollectorName, to: to, reason: "rejoin"})
	}
	slices.SortFunc(moves, func(a, b move) int { return cmp.Compare(a.item.Hash(), b.item.Hash()) })
	return moves
}

// candidate is one placement group on one collector; it moves as a unit.
type candidate struct {
	key   target.ItemHash
	items []*target.Item
	w     int64
	known bool
}

// plan picks up to MaxMovesPerInterval group moves. Each sends one known-weight group from an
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

	perCol := make(map[string]map[target.ItemHash]*candidate, len(names))
	colOf := map[target.ItemHash]string{}
	split := map[target.ItemHash]bool{}
	for _, item := range targets {
		col := item.CollectorName
		if _, ok := collectors[col]; !ok {
			continue
		}
		key := item.PlacementKey()
		if prev, ok := colOf[key]; ok && prev != col {
			split[key] = true
		}
		colOf[key] = col
		if perCol[col] == nil {
			perCol[col] = map[target.ItemHash]*candidate{}
		}
		c := perCol[col][key]
		if c == nil {
			c = &candidate{key: key}
			perCol[col][key] = c
		}
		w, known := s.weightOf(item)
		c.items = append(c.items, item)
		c.w = max(c.w, w)
		c.known = c.known || known
	}
	loads := make(map[string]int64, len(names))
	byCol := make(map[string][]candidate, len(names))
	var weights []int64
	var total int64
	for col, cs := range perCol {
		for _, c := range cs {
			slices.SortFunc(c.items, func(a, b *target.Item) int { return cmp.Compare(a.Hash(), b.Hash()) })
			loads[col] += c.w
			byCol[col] = append(byCol[col], *c)
			weights = append(weights, c.w)
			total += c.w
		}
	}
	if total == 0 {
		return nil
	}
	for _, name := range names {
		slices.SortFunc(byCol[name], func(a, b candidate) int { return cmp.Compare(a.key, b.key) })
	}
	share := fairShare(weights, total, len(names))
	t := s.cfg.RebalanceThreshold
	now := s.now()
	movedNow := map[target.ItemHash]bool{}

	// fair is a collector's target load: the share, or its heaviest group if that alone exceeds it.
	fair := func(name string) float64 {
		f := share
		for _, c := range byCol[name] {
			f = max(f, float64(c.w))
		}
		return f
	}

	var moves []move
	// The move budget counts groups: a group is one scrape.
	for planned := 0; planned < s.cfg.MaxMovesPerInterval; planned++ {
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
				if !c.known || c.w <= 0 || c.w >= gap || movedNow[c.key] || split[c.key] {
					continue
				}
				if last, ok := s.lastMoved[c.key]; ok && now.Sub(last) < s.cfg.MinMoveInterval {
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
		picked := *chosen
		movedNow[picked.key] = true
		for _, item := range picked.items {
			moves = append(moves, move{item: item, from: from, to: dst, reason: "rebalance"})
		}
		loads[from] -= picked.w
		loads[dst] += picked.w
		byCol[from] = slices.DeleteFunc(byCol[from], func(c candidate) bool { return c.key == picked.key })
		byCol[dst] = append(byCol[dst], picked)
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
	s.lastMoved[m.item.PlacementKey()] = s.now()
	s.moves.Add(context.Background(), 1, metric.WithAttributes(attribute.String("reason", m.reason), attribute.String("strategy", weightedStrategyName)))
}
