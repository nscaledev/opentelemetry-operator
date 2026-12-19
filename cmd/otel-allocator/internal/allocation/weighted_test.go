// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package allocation

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/open-telemetry/opentelemetry-operator/cmd/otel-allocator/internal/target"
)

// simFetcher acts like collectors that scrape exactly what they are assigned and report sample counts.
type simFetcher struct {
	alloc   *allocator
	weights map[target.ItemHash]int64
	fail    bool
}

func (f *simFetcher) fetch(_ context.Context, collector, _ string) ([]reportedTarget, error) {
	if f.fail {
		return nil, errors.New("404 not found")
	}
	var out []reportedTarget
	for h, item := range f.alloc.TargetItems() {
		if item.CollectorName != collector {
			continue
		}
		if w, ok := f.weights[h]; ok {
			out = append(out, reportedTarget{ID: h.String(), Job: item.JobName, Samples: w, Up: true})
		}
	}
	return out, nil
}

type testClock struct{ t time.Time }

func (c *testClock) now() time.Time { return c.t }

func newWeightedTest(t *testing.T, cfg WeightedStrategyConfig) (*allocator, *weightedStrategy, *simFetcher, *testClock) {
	t.Helper()
	a, err := New(weightedStrategyName, logger, WithStrategyConfig(StrategyConfig{Weighted: cfg}))
	require.NoError(t, err)
	alloc := a.(*allocator)
	clock := &testClock{t: time.Unix(1_700_000_000, 0)}
	alloc.weighted.now = clock.now
	f := &simFetcher{alloc: alloc, weights: map[target.ItemHash]int64{}}
	alloc.weighted.fetcher = f
	return alloc, alloc.weighted, f, clock
}

// poll runs one weight poll and returns the targets whose collector changed.
func poll(a *allocator, clock *testClock, advance time.Duration) []target.ItemHash {
	clock.t = clock.t.Add(advance)
	before := assignment(a)
	a.pollWeights(context.Background())
	var moved []target.ItemHash
	for h, c := range assignment(a) {
		if before[h] != c {
			moved = append(moved, h)
		}
	}
	slices.Sort(moved)
	return moved
}

func assignment(a *allocator) map[target.ItemHash]string {
	out := map[target.ItemHash]string{}
	for h, item := range a.TargetItems() {
		out[h] = item.CollectorName
	}
	return out
}

func loadsOf(a *allocator, weights map[target.ItemHash]int64) map[string]int64 {
	out := map[string]int64{}
	for name := range a.Collectors() {
		out[name] = 0
	}
	for h, item := range a.TargetItems() {
		out[item.CollectorName] += weights[h]
	}
	return out
}

func maxMean(loads map[string]int64) (mx int64, mean float64) {
	var total int64
	for _, l := range loads {
		mx = max(mx, l)
		total += l
	}
	return mx, float64(total) / float64(len(loads))
}

func withIPs(cols map[string]*Collector) map[string]*Collector {
	for _, c := range cols {
		c.IP = "10.0.0.1"
	}
	return cols
}

func setWeights(f *simFetcher, items []*target.Item, w func(i int) int64) {
	for i, item := range items {
		f.weights[item.Hash()] = w(i)
	}
}

func TestWeighted_SkewedWeights(t *testing.T) {
	a, _, f, clock := newWeightedTest(t, WeightedStrategyConfig{})
	a.SetCollectors(withIPs(MakeNCollectors(4, 0)))
	items := MakeNTargetsForJob(41, "job", 0)
	a.SetTargets(items)
	giant := items[7].Hash()
	setWeights(f, items, func(int) int64 { return 300 })
	f.weights[giant] = 660_000

	for range 50 {
		poll(a, clock, DefaultMinMoveInterval)
	}
	loads := loadsOf(a, f.weights)
	giantOwner := a.TargetItems()[giant].CollectorName
	// The giant's collector keeps at most threshold extra beside it.
	assert.LessOrEqual(t, float64(loads[giantOwner]), 660_000*(1+DefaultRebalanceThreshold))
	var rest []int64
	for name, l := range loads {
		if name != giantOwner {
			rest = append(rest, l)
		}
	}
	slices.Sort(rest)
	t.Logf("giant collector load %d, others %v", loads[giantOwner], rest)
	assert.LessOrEqual(t, float64(rest[len(rest)-1]), float64(rest[0])*1.5+300)
}

func TestWeighted_GiantNeverMovedAlone(t *testing.T) {
	a, _, f, clock := newWeightedTest(t, WeightedStrategyConfig{})
	a.SetCollectors(withIPs(MakeNCollectors(3, 0)))
	items := MakeNTargetsForJob(1, "job", 0)
	a.SetTargets(items)
	f.weights[items[0].Hash()] = 660_000
	for range 5 {
		assert.Empty(t, poll(a, clock, time.Hour), "moving a lone target only shifts the load")
	}
}

func TestWeighted_UnknownWeights(t *testing.T) {
	a, s, f, clock := newWeightedTest(t, WeightedStrategyConfig{})
	a.SetCollectors(withIPs(MakeNCollectors(2, 0)))
	known := MakeNTargetsForJob(3, "known", 0)
	other := MakeNTargetsForJob(3, "other", 10)
	a.SetTargets(slices.Concat(known, other))

	w, ok := s.weightOf(known[0])
	assert.False(t, ok)
	assert.Equal(t, int64(1), w, "no weights at all estimates 1")

	f.weights[known[0].Hash()] = 100
	f.weights[known[1].Hash()] = 300
	f.weights[known[2].Hash()] = 200
	f.weights[other[0].Hash()] = 50
	poll(a, clock, time.Minute)

	newSameJob := MakeNTargetsForJob(1, "known", 20)[0]
	newOtherJob := MakeNTargetsForJob(1, "fresh", 30)[0]
	w, ok = s.weightOf(newSameJob)
	assert.False(t, ok)
	assert.Equal(t, int64(200), w, "job median")
	w, _ = s.weightOf(newOtherJob)
	assert.Equal(t, int64(200), w, "global median of 50,100,200,300")
	w, ok = s.weightOf(known[1])
	assert.True(t, ok)
	assert.Equal(t, int64(300), w)
}

func TestWeighted_SmoothingKeepsMaxOverPolls(t *testing.T) {
	a, s, f, clock := newWeightedTest(t, WeightedStrategyConfig{})
	a.SetCollectors(withIPs(MakeNCollectors(1, 0)))
	items := MakeNTargetsForJob(1, "job", 0)
	a.SetTargets(items)
	for _, v := range []int64{1000, 10, 10} {
		f.weights[items[0].Hash()] = v
		poll(a, clock, time.Minute)
	}
	w, _ := s.weightOf(items[0])
	assert.Equal(t, int64(1000), w, "a short scrape doesn't drop the weight")
	f.weights[items[0].Hash()] = 10
	poll(a, clock, time.Minute)
	w, _ = s.weightOf(items[0])
	assert.Equal(t, int64(10), w, "the window has passed")
}

func TestWeighted_NewTargetsGoToLightestCollector(t *testing.T) {
	a, _, f, clock := newWeightedTest(t, WeightedStrategyConfig{})
	a.SetCollectors(withIPs(MakeNCollectors(3, 0)))
	items := MakeNTargetsForJob(3, "job", 0)
	a.SetTargets(items)
	setWeights(f, items, func(i int) int64 { return int64(1000 * (i + 1)) })
	poll(a, clock, time.Minute)

	lightest := a.TargetItems()[items[0].Hash()].CollectorName
	added := MakeNTargetsForJob(1, "other", 100)
	a.SetTargets(slices.Concat(items, added))
	assert.Equal(t, lightest, a.TargetItems()[added[0].Hash()].CollectorName)
}

func TestWeighted_ThresholdNotExceeded(t *testing.T) {
	a, _, f, clock := newWeightedTest(t, WeightedStrategyConfig{})
	a.SetCollectors(withIPs(MakeNCollectors(4, 0)))
	items := MakeNTargetsForJob(40, "job", 0)
	a.SetTargets(items)
	// Count placement gives 10 per collector; weights vary within 10%.
	setWeights(f, items, func(i int) int64 { return 1000 + int64(i%3)*30 })
	for range 5 {
		assert.Empty(t, poll(a, clock, time.Hour))
	}
}

func TestWeighted_MoveCapAndMinMoveInterval(t *testing.T) {
	a, _, f, clock := newWeightedTest(t, WeightedStrategyConfig{MaxMovesPerInterval: 3, MinMoveInterval: 10 * time.Minute})
	a.SetCollectors(withIPs(MakeNCollectors(4, 0)))
	items := MakeNTargetsForJob(40, "job", 0)
	a.SetTargets(items)
	heavyOn := a.TargetItems()[items[0].Hash()].CollectorName
	setWeights(f, items, func(i int) int64 {
		if a.TargetItems()[items[i].Hash()].CollectorName == heavyOn {
			return 5000
		}
		return 100
	})

	first := poll(a, clock, time.Minute)
	assert.Len(t, first, 3, "capped at max_moves_per_interval")

	recent := map[target.ItemHash]bool{}
	for _, h := range first {
		recent[h] = true
	}
	for range 5 {
		moved := poll(a, clock, time.Minute)
		assert.LessOrEqual(t, len(moved), 3)
		for _, h := range moved {
			assert.False(t, recent[h], "moved again within min_move_interval")
		}
	}
}

func TestWeighted_CollectorAdded(t *testing.T) {
	a, _, f, clock := newWeightedTest(t, WeightedStrategyConfig{})
	a.SetCollectors(withIPs(MakeNCollectors(4, 0)))
	items := MakeNTargetsForJob(80, "job", 0)
	a.SetTargets(items)
	setWeights(f, items, func(int) int64 { return 1000 })
	poll(a, clock, time.Minute)

	before := assignment(a)
	a.SetCollectors(withIPs(MakeNCollectors(5, 0)))
	assert.Equal(t, before, assignment(a), "adding a collector moves nothing by itself")

	total := 0
	for range 20 {
		total += len(poll(a, clock, DefaultMinMoveInterval))
	}
	loads := loadsOf(a, f.weights)
	_, mean := maxMean(loads)
	assert.GreaterOrEqual(t, float64(loads["collector-4"]), mean*(1-DefaultRebalanceThreshold))
	// 16 targets is the new collector's fair share.
	assert.LessOrEqual(t, total, 16, "moves only what fills the new collector")
}

func TestWeighted_FailingCollectorGetsNoMoves(t *testing.T) {
	a, s, f, clock := newWeightedTest(t, WeightedStrategyConfig{})
	a.SetCollectors(withIPs(MakeNCollectors(2, 0)))
	items := MakeNTargetsForJob(20, "job", 0)
	a.SetTargets(items)
	setWeights(f, items, func(int) int64 { return 1000 })
	poll(a, clock, time.Minute)

	down := true
	s.fetcher = fetcherFunc(func(collector string) ([]reportedTarget, error) {
		if collector == "collector-2" && down {
			return nil, errors.New("404 not found")
		}
		return f.fetch(context.Background(), collector, "")
	})
	a.SetCollectors(withIPs(MakeNCollectors(3, 0)))
	for range 5 {
		poll(a, clock, DefaultMinMoveInterval)
	}
	assert.Equal(t, 0, a.Collectors()["collector-2"].NumTargets, "a collector failing polls is not a move destination")

	down = false
	for range 5 {
		poll(a, clock, DefaultMinMoveInterval)
	}
	assert.Positive(t, a.Collectors()["collector-2"].NumTargets, "it receives moves once polls succeed")
}

func TestWeighted_CollectorRemoved(t *testing.T) {
	a, _, f, clock := newWeightedTest(t, WeightedStrategyConfig{})
	a.SetCollectors(withIPs(MakeNCollectors(4, 0)))
	items := MakeNTargetsForJob(40, "job", 0)
	a.SetTargets(items)
	setWeights(f, items, func(i int) int64 { return int64(100 + i*10) })
	poll(a, clock, time.Minute)

	before := assignment(a)
	cols := withIPs(MakeNCollectors(4, 0))
	delete(cols, "collector-2")
	a.SetCollectors(cols)
	for h, c := range assignment(a) {
		if before[h] != "collector-2" {
			assert.Equal(t, before[h], c, "only the removed collector's targets are reassigned")
		} else {
			assert.NotEqual(t, "collector-2", c)
		}
	}
}

func TestWeighted_WeightsUnavailableFallsBackToCount(t *testing.T) {
	a, s, f, clock := newWeightedTest(t, WeightedStrategyConfig{})
	f.fail = true
	a.SetCollectors(withIPs(MakeNCollectors(4, 0)))
	items := MakeNTargetsForJob(40, "job", 0)
	a.SetTargets(items)
	for range 3 {
		assert.Empty(t, poll(a, clock, time.Hour))
	}
	assert.True(t, s.unavailableLogged)
	for _, c := range a.Collectors() {
		assert.Equal(t, 10, c.NumTargets)
	}
	more := MakeNTargetsForJob(4, "job2", 100)
	a.SetTargets(slices.Concat(items, more))
	for _, c := range a.Collectors() {
		assert.Equal(t, 11, c.NumTargets)
	}
}

func TestWeighted_Deterministic(t *testing.T) {
	run := func(reverse bool) map[target.ItemHash]string {
		a, _, f, clock := newWeightedTest(t, WeightedStrategyConfig{})
		a.SetCollectors(withIPs(MakeNCollectors(5, 0)))
		items := MakeNTargetsForJob(60, "job", 0)
		setWeights(f, items, func(i int) int64 { return int64((i*7919)%5000 + 1) })
		in := slices.Clone(items)
		if reverse {
			slices.Reverse(in)
		}
		a.SetTargets(in)
		for range 10 {
			poll(a, clock, DefaultMinMoveInterval)
		}
		return assignment(a)
	}
	assert.Equal(t, run(false), run(true))
}

func TestWeighted_SameHostPortSpreads(t *testing.T) {
	a, _, _, _ := newWeightedTest(t, WeightedStrategyConfig{})
	a.SetCollectors(withIPs(MakeNCollectors(4, 0)))
	const addr = "10.1.67.190:9002"
	var items []*target.Item
	for i := range 8 {
		ls := labels.FromMap(map[string]string{"__address__": addr, "shard": strconv.Itoa(i)})
		items = append(items, target.NewItem("fabric", addr, ls, "", target.HashLabels(ls, "fabric")))
	}
	a.SetTargets(items)
	seen := map[string]bool{}
	for _, item := range a.TargetItems() {
		seen[item.CollectorName] = true
	}
	assert.Len(t, seen, 4)
}

func TestWeighted_AdoptsObservedOwnersOnce(t *testing.T) {
	a, s, f, clock := newWeightedTest(t, WeightedStrategyConfig{})
	a.SetCollectors(withIPs(MakeNCollectors(2, 0)))
	items := MakeNTargetsForJob(4, "job", 0)
	a.SetTargets(items)
	// Collectors report the opposite assignment, as after an allocator restart.
	flipped := map[string]string{"collector-0": "collector-1", "collector-1": "collector-0"}
	actual := map[target.ItemHash]string{}
	for h, c := range assignment(a) {
		actual[h] = flipped[c]
	}
	s.fetcher = fetcherFunc(func(collector string) ([]reportedTarget, error) {
		var out []reportedTarget
		for h, c := range actual {
			if c == collector {
				out = append(out, reportedTarget{ID: h.String(), Samples: 100, Up: true})
			}
		}
		return out, nil
	})
	_ = f
	poll(a, clock, time.Minute)
	assert.Equal(t, actual, assignment(a))
}

// reportFrom makes collectors report the given assignment.
func reportFrom(actual map[target.ItemHash]string) fetcherFunc {
	return func(collector string) ([]reportedTarget, error) {
		var out []reportedTarget
		for h, c := range actual {
			if c == collector {
				out = append(out, reportedTarget{ID: h.String(), Samples: 100, Up: true})
			}
		}
		return out, nil
	}
}

func TestWeighted_PollBeforeDiscoveryKeepsPlacement(t *testing.T) {
	a, s, _, clock := newWeightedTest(t, WeightedStrategyConfig{})
	a.SetCollectors(withIPs(MakeNCollectors(3, 0)))
	items := MakeNTargetsForJob(12, "job", 0)
	// A split count-based placement would never pick: nothing on collector-2.
	actual := map[target.ItemHash]string{}
	for i, item := range items {
		actual[item.Hash()] = fmt.Sprintf("collector-%d", i%2)
	}
	s.fetcher = reportFrom(actual)
	// The collector watcher syncs before discovery, so the first poll runs with no known targets.
	poll(a, clock, time.Minute)
	a.SetTargets(items)
	assert.Equal(t, actual, assignment(a))
}

func TestWeighted_AdoptionWaitsForTargets(t *testing.T) {
	a, s, _, clock := newWeightedTest(t, WeightedStrategyConfig{})
	a.SetCollectors(withIPs(MakeNCollectors(2, 0)))
	// Collectors answer, but nothing is known yet.
	poll(a, clock, time.Minute)
	items := MakeNTargetsForJob(4, "job", 0)
	a.SetTargets(items)
	flipped := map[string]string{"collector-0": "collector-1", "collector-1": "collector-0"}
	actual := map[target.ItemHash]string{}
	for h, c := range assignment(a) {
		actual[h] = flipped[c]
	}
	s.fetcher = reportFrom(actual)
	poll(a, clock, time.Minute)
	assert.Equal(t, actual, assignment(a))
}

func TestWeighted_SettledWaitsForScrapedTargets(t *testing.T) {
	a, s, _, clock := newWeightedTest(t, WeightedStrategyConfig{PollInterval: time.Minute})
	s.started = clock.t
	settled := Settled(a)
	a.SetCollectors(withIPs(MakeNCollectors(2, 0)))
	items := MakeNTargetsForJob(4, "job", 0)
	actual := map[target.ItemHash]string{}
	for i, item := range items {
		actual[item.Hash()] = fmt.Sprintf("collector-%d", i%2)
	}
	s.fetcher = reportFrom(actual)
	assert.False(t, settled(), "no poll yet")
	poll(a, clock, time.Second)
	// One discovery provider reported, the other not yet.
	a.SetTargets(items[:2])
	assert.False(t, settled())
	a.SetTargets(items)
	assert.True(t, settled())
	// Latched: a later target removal does not close the gate again.
	a.SetTargets(items[:1])
	assert.True(t, settled())
}

func TestWeighted_SettledTimesOut(t *testing.T) {
	a, s, _, clock := newWeightedTest(t, WeightedStrategyConfig{PollInterval: time.Minute})
	s.started = clock.t
	settled := Settled(a)
	a.SetCollectors(withIPs(MakeNCollectors(1, 0)))
	gone := MakeNTargetsForJob(2, "gone", 0)
	s.fetcher = reportFrom(map[target.ItemHash]string{gone[0].Hash(): "collector-0"})
	poll(a, clock, time.Second)
	assert.False(t, settled(), "a scraped target is not discovered yet")
	clock.t = clock.t.Add(2 * time.Minute)
	assert.True(t, settled())
}

func TestSettled_OtherStrategies(t *testing.T) {
	a, err := New(leastWeightedStrategyName, logger)
	require.NoError(t, err)
	assert.True(t, Settled(a)())
}

type fetcherFunc func(collector string) ([]reportedTarget, error)

func (f fetcherFunc) fetch(_ context.Context, collector, _ string) ([]reportedTarget, error) {
	return f(collector)
}

func TestWeighted_HTTPFetcher(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, DefaultWeightsPath, r.URL.Path)
		_, _ = w.Write([]byte(`{"collector_id":"pod-a","targets":[{"id":"42","job":"j","samples":12345,"series":12000,"up":true}]}`))
	}))
	defer srv.Close()
	host, port, _ := strings.Cut(strings.TrimPrefix(srv.URL, "http://"), ":")
	p, err := strconv.Atoi(port)
	require.NoError(t, err)
	f := newHTTPWeightFetcher(WeightedStrategyConfig{WeightsPort: p}.withDefaults())

	got, err := f.fetch(t.Context(), "pod-a", host)
	require.NoError(t, err)
	assert.Equal(t, []reportedTarget{{ID: "42", Job: "j", Samples: 12345, Series: 12000, Up: true}}, got)

	_, err = f.fetch(t.Context(), "pod-b", host)
	assert.ErrorContains(t, err, "does not match")
	_, err = f.fetch(t.Context(), "pod-a", "")
	assert.Error(t, err)
}

func TestWeighted_TargetIDLabelDoesNotChangeHash(t *testing.T) {
	ls := labels.FromMap(map[string]string{"__address__": "a:1"})
	withID := labels.FromMap(map[string]string{"__address__": "a:1", "__meta_allocator_target_id": "123"})
	assert.Equal(t, target.HashLabels(ls, "job"), target.HashLabels(withID, "job"))
}

// TestWeighted_Simulation compares max/mean collector load of the weighted strategy after
// convergence with consistent hashing over the same heavy-tailed targets.
func TestWeighted_Simulation(t *testing.T) {
	const numTargets, numCollectors = 200, 8
	tests := []struct {
		name   string
		sample func(rng *rand.Rand) float64
		// maxRatio is the max/mean the weighted strategy must reach.
		maxRatio float64
	}{
		{
			// Lognormal, sigma 1.5: a few hundred to tens of thousands of samples.
			name:     "lognormal",
			sample:   func(rng *rand.Rand) float64 { return 500 * math.Exp(1.5*rng.NormFloat64()) },
			maxRatio: 1 + DefaultRebalanceThreshold,
		},
		{
			// Pareto, alpha 1.1, capped at 660k: one target outweighs a collector's mean share.
			name:   "pareto-with-giant",
			sample: func(rng *rand.Rand) float64 { return math.Min(300/math.Pow(1-rng.Float64(), 1/1.1), 660_000) },
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rng := rand.New(rand.NewPCG(1, 2))
			items := make([]*target.Item, 0, numTargets)
			weights := map[target.ItemHash]int64{}
			var maxW int64
			for i := range numTargets {
				job := fmt.Sprintf("job-%d", i%7)
				ls := labels.FromMap(map[string]string{"__address__": fmt.Sprintf("10.0.%d.%d:9100", i/250, i%250)})
				item := target.NewItem(job, "", ls, "", target.HashLabels(ls, job))
				items = append(items, item)
				w := max(int64(tt.sample(rng)), 1)
				weights[item.Hash()] = w
				maxW = max(maxW, w)
			}

			ch := newConsistentHashingStrategy()
			cols := MakeNCollectors(numCollectors, 0)
			ch.SetCollectors(cols)
			chLoads := map[string]int64{}
			for name := range cols {
				chLoads[name] = 0
			}
			for _, item := range items {
				c, err := ch.GetCollectorForTarget(cols, item)
				require.NoError(t, err)
				chLoads[c.Name] += weights[item.Hash()]
			}

			a, _, f, clock := newWeightedTest(t, WeightedStrategyConfig{})
			f.weights = weights
			a.SetCollectors(withIPs(MakeNCollectors(numCollectors, 0)))
			a.SetTargets(items)
			moves := 0
			for range 24 * 60 {
				moves += len(poll(a, clock, DefaultPollInterval))
			}
			wLoads := loadsOf(a, weights)

			chMax, mean := maxMean(chLoads)
			wMax, _ := maxMean(wLoads)
			best := math.Max(float64(maxW), mean) / mean
			chRatio, wRatio := float64(chMax)/mean, float64(wMax)/mean
			fmt.Printf("simulation %s: heaviest target/mean=%.2f consistent-hashing max/mean=%.2f weighted max/mean=%.2f (moves=%d, best possible=%.2f)\n",
				tt.name, float64(maxW)/mean, chRatio, wRatio, moves, best)
			assert.Less(t, wRatio, chRatio)
			assert.LessOrEqual(t, wRatio, best*(1+DefaultRebalanceThreshold))
			if tt.maxRatio > 0 {
				assert.LessOrEqual(t, wRatio, tt.maxRatio)
				assert.Less(t, wRatio, chRatio*0.75, "far better than consistent hashing")
			}
		})
	}
}

// makeCopies returns, per scrape, one target per job with identical final labels.
func makeCopies(n int, jobs ...string) [][]*target.Item {
	groups := make([][]*target.Item, 0, n)
	for i := range n {
		addr := fmt.Sprintf("10.2.%d.%d:9100", i/250, i%250)
		// The job label set by relabeling is the same in both jobs, as with two monitors of one service.
		ls := labels.FromMap(map[string]string{"__address__": addr, "job": "svc", "instance": addr})
		var g []*target.Item
		for _, job := range jobs {
			g = append(g, target.NewItemWithPlacementKey(job, addr, ls, "", target.HashLabels(ls, job), target.PlacementKeyLabels(ls)))
		}
		groups = append(groups, g)
	}
	return groups
}

func flatten(groups [][]*target.Item) []*target.Item {
	var out []*target.Item
	for _, g := range groups {
		out = append(out, g...)
	}
	return out
}

// requireColocated checks every group sits on one collector and returns the owners.
func requireColocated(t *testing.T, a *allocator, groups [][]*target.Item) []string {
	t.Helper()
	cur := assignment(a)
	owners := make([]string, len(groups))
	for i, g := range groups {
		owners[i] = cur[g[0].Hash()]
		require.NotEmpty(t, owners[i])
		for _, item := range g[1:] {
			require.Equal(t, owners[i], cur[item.Hash()], "group %d is split", i)
		}
	}
	return owners
}

// dedupWeights reports a weight only for each group's first copy, like a collector that skips duplicates.
func dedupWeights(f *simFetcher, groups [][]*target.Item, w func(i int) int64) {
	for i, g := range groups {
		f.weights[g[0].Hash()] = w(i)
	}
}

func TestWeighted_GroupFirstPlacement(t *testing.T) {
	a, _, _, _ := newWeightedTest(t, WeightedStrategyConfig{})
	a.SetCollectors(withIPs(MakeNCollectors(3, 0)))
	groups := makeCopies(60, "job-a", "job-b")
	a.SetTargets(flatten(groups))
	owners := requireColocated(t, a, groups)
	used := map[string]int{}
	for _, o := range owners {
		used[o]++
	}
	assert.Len(t, used, 3, "groups still spread over collectors")

	// Copies added later join their group.
	third := makeCopies(60, "job-c")
	for i := range groups {
		groups[i] = append(groups[i], third[i][0])
	}
	a.SetTargets(flatten(groups))
	requireColocated(t, a, groups)
}

func TestWeighted_GroupObservedSplitConverges(t *testing.T) {
	a, s, _, clock := newWeightedTest(t, WeightedStrategyConfig{})
	a.SetCollectors(withIPs(MakeNCollectors(3, 0)))
	groups := makeCopies(12, "job-a", "job-b")
	a.SetTargets(flatten(groups))
	// As after an allocator restart: copies are scraped on two different collectors.
	type obs struct {
		collector string
		samples   int64
	}
	actual := map[target.ItemHash]obs{}
	want := make([]string, len(groups))
	for i, g := range groups {
		ca, cb := fmt.Sprintf("collector-%d", i%3), fmt.Sprintf("collector-%d", (i+1)%3)
		wa, wb := int64(500), int64(100)
		if i%2 == 1 {
			wa, wb = wb, wa
		}
		actual[g[0].Hash()] = obs{ca, wa}
		actual[g[1].Hash()] = obs{cb, wb}
		want[i] = ca
		if wb > wa {
			want[i] = cb
		}
	}
	s.fetcher = fetcherFunc(func(collector string) ([]reportedTarget, error) {
		var out []reportedTarget
		for h, o := range actual {
			if o.collector == collector {
				out = append(out, reportedTarget{ID: h.String(), Samples: o.samples, Up: true})
			}
		}
		return out, nil
	})
	poll(a, clock, time.Minute)
	assert.Equal(t, want, requireColocated(t, a, groups), "each group goes to the owner of its heaviest copy")
}

func TestWeighted_GroupsMergedByReloadRejoin(t *testing.T) {
	a, s, _, clock := newWeightedTest(t, WeightedStrategyConfig{})
	a.SetCollectors(withIPs(MakeNCollectors(3, 0)))
	// build returns two jobs' copies of each address; shared says whether a pair has one placement key.
	build := func(shared bool) [][]*target.Item {
		groups := make([][]*target.Item, 0, 12)
		for i := range 12 {
			addr := fmt.Sprintf("10.3.0.%d:9100", i)
			ls := labels.FromMap(map[string]string{"__address__": addr, "job": "svc", "instance": addr})
			var g []*target.Item
			for j, job := range []string{"job-a", "job-b"} {
				key := target.ItemHash(1000 + i*2 + j)
				if shared {
					key = target.ItemHash(1000 + i*2)
				}
				g = append(g, target.NewItemWithPlacementKey(job, addr, ls, "", target.HashLabels(ls, job), key))
			}
			groups = append(groups, g)
		}
		return groups
	}
	apart := build(false)
	a.SetTargets(flatten(apart))
	s.fetcher = fetcherFunc(func(collector string) ([]reportedTarget, error) {
		var out []reportedTarget
		for h, c := range assignment(a) {
			if c == collector {
				out = append(out, reportedTarget{ID: h.String(), Samples: 100, Up: true})
			}
		}
		return out, nil
	})
	poll(a, clock, time.Minute)
	before := assignment(a)
	split := 0
	for _, g := range apart {
		if before[g[0].Hash()] != before[g[1].Hash()] {
			split++
		}
	}
	require.Positive(t, split, "the test needs pairs on different collectors before the reload")

	// As after a scrape-config reload: the same targets, but each pair now has one placement key.
	merged := build(true)
	a.SetTargets(flatten(merged))
	poll(a, clock, time.Minute)
	requireColocated(t, a, merged)
	assert.Empty(t, poll(a, clock, time.Minute), "a rejoined group does not move again")
}

func TestWeighted_RebalanceNeverSplitsGroups(t *testing.T) {
	a, s, f, clock := newWeightedTest(t, WeightedStrategyConfig{MaxMovesPerInterval: 1})
	a.SetCollectors(withIPs(MakeNCollectors(3, 0)))
	groups := makeCopies(30, "job-a", "job-b")
	a.SetTargets(flatten(groups))
	heavyOn := assignment(a)[groups[0][0].Hash()]
	dedupWeights(f, groups, func(i int) int64 {
		if assignment(a)[groups[i][0].Hash()] == heavyOn {
			return 5000
		}
		return 100
	})
	group := map[target.ItemHash]int{}
	for i, g := range groups {
		for _, item := range g {
			group[item.Hash()] = i
		}
	}
	total := 0
	for range 20 {
		moved := poll(a, clock, DefaultMinMoveInterval)
		total += len(moved)
		requireColocated(t, a, groups)
		movedGroups := map[int]bool{}
		for _, h := range moved {
			movedGroups[group[h]] = true
		}
		assert.LessOrEqual(t, len(movedGroups), 1, "the move budget counts a group once")
	}
	assert.Positive(t, total, "the skew is rebalanced")

	// Each group counts once, at the weight its scraped copy reports.
	var want int64
	for _, w := range f.weights {
		want += w
	}
	var got int64
	for _, l := range s.loads {
		got += l
	}
	assert.Equal(t, want, got)
	w, known := s.weightOf(groups[0][1])
	assert.True(t, known, "an unreported copy takes its group's weight")
	assert.Equal(t, f.weights[groups[0][0].Hash()], w)
}

func TestWeighted_GroupCollectorRemoved(t *testing.T) {
	a, _, f, clock := newWeightedTest(t, WeightedStrategyConfig{})
	a.SetCollectors(withIPs(MakeNCollectors(3, 0)))
	groups := makeCopies(30, "job-a", "job-b")
	a.SetTargets(flatten(groups))
	dedupWeights(f, groups, func(i int) int64 { return int64(100 + i*10) })
	poll(a, clock, time.Minute)

	removed := requireColocated(t, a, groups)[0]
	cols := withIPs(MakeNCollectors(3, 0))
	delete(cols, removed)
	a.SetCollectors(cols)
	for _, o := range requireColocated(t, a, groups) {
		assert.NotEqual(t, removed, o)
	}
	// And after a collector comes back, rebalancing keeps groups whole.
	a.SetCollectors(withIPs(MakeNCollectors(3, 0)))
	for range 10 {
		poll(a, clock, DefaultMinMoveInterval)
		requireColocated(t, a, groups)
	}
	assert.Positive(t, a.Collectors()[removed].NumTargets)
}

func TestWeighted_GroupJobListsKeepTheirCopy(t *testing.T) {
	a, _, _, _ := newWeightedTest(t, WeightedStrategyConfig{})
	a.SetCollectors(withIPs(MakeNCollectors(3, 0)))
	groups := makeCopies(20, "job-a", "job-b")
	a.SetTargets(flatten(groups))
	owners := requireColocated(t, a, groups)
	for i, g := range groups {
		for _, item := range g {
			listed := a.GetTargetsForCollectorAndJob(owners[i], item.JobName)
			assert.Contains(t, listed, item)
			for _, other := range listed {
				assert.Equal(t, item.JobName, other.JobName)
			}
		}
	}
}

func TestWeighted_GroupDebugCountsOnce(t *testing.T) {
	a, _, f, clock := newWeightedTest(t, WeightedStrategyConfig{})
	a.SetCollectors(withIPs(MakeNCollectors(3, 0)))
	groups := makeCopies(20, "job-a", "job-b")
	a.SetTargets(flatten(groups))
	dedupWeights(f, groups, func(int) int64 { return 100 })
	poll(a, clock, time.Minute)
	snap := Debug(a)
	assert.Equal(t, 20, snap.Weighted.Groups)
	assert.Equal(t, int64(2000), snap.Weighted.TotalWeight, "a group counts once")
	assert.Equal(t, 0, snap.Weighted.Unknown)
}
