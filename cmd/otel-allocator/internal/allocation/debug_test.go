// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package allocation

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/open-telemetry/opentelemetry-operator/cmd/otel-allocator/internal/target"
)

func TestMoveLog_Bounded(t *testing.T) {
	var l moveLog
	for i := range MoveLogSize + 250 {
		l.add(MoveRecord{Target: target.ItemHash(i), Reason: MoveReasonRebalance})
	}
	got := l.newestFirst()
	require.Len(t, got, MoveLogSize)
	assert.Len(t, l.buf, MoveLogSize, "the ring never grows past its size")
	assert.Equal(t, target.ItemHash(MoveLogSize+249), got[0].Target, "newest first")
	assert.Equal(t, target.ItemHash(250), got[MoveLogSize-1].Target, "oldest kept")
	assert.Equal(t, int64(MoveLogSize+250), l.totals[MoveReasonRebalance], "totals count every move")
}

func TestMoveLog_PartialNewestFirst(t *testing.T) {
	var l moveLog
	for i := range 3 {
		l.add(MoveRecord{Target: target.ItemHash(i)})
	}
	got := l.newestFirst()
	require.Len(t, got, 3)
	assert.Equal(t, []target.ItemHash{2, 1, 0}, []target.ItemHash{got[0].Target, got[1].Target, got[2].Target})
}

func TestDebug_RebalanceMovesRecordDecisionInputs(t *testing.T) {
	a, _, f, clock := newWeightedTest(t, WeightedStrategyConfig{})
	a.SetCollectors(withIPs(MakeNCollectors(4, 0)))
	items := MakeNTargetsForJob(40, "job", 0)
	a.SetTargets(items)
	setWeights(f, items, func(i int) int64 { return int64(100 + i*i*20) })
	for range 5 {
		poll(a, clock, DefaultMinMoveInterval)
	}
	snap := Debug(a)
	require.NotEmpty(t, snap.Moves)
	assert.Equal(t, "weighted", snap.Strategy)
	for _, m := range snap.Moves {
		if m.Reason != MoveReasonRebalance {
			continue
		}
		assert.True(t, m.HasLoads)
		assert.Greater(t, m.FromLoad, m.ToLoad, "a rebalance moves from the heavier collector")
		assert.True(t, m.WeightKnown)
	}
	assert.Equal(t, int64(len(snap.Moves)), snap.MoveTotals[MoveReasonRebalance]+snap.MoveTotals[MoveReasonAdopt])
	require.NotNil(t, snap.Weighted)
	assert.Equal(t, int64(5), snap.Weighted.PollRounds)
	assert.Equal(t, 4, snap.Weighted.PollAnswered)
	var total int64
	for _, c := range snap.Collectors {
		require.NotNil(t, c.Poll)
		assert.Empty(t, c.Poll.LastError)
		total += c.Load
	}
	assert.Equal(t, snap.Weighted.TotalWeight, total)
	assert.Positive(t, snap.Weighted.FairShare)
	for _, tg := range snap.Targets {
		assert.Equal(t, WeightMeasured, tg.WeightState)
		assert.Equal(t, tg.Collector, tg.ObservedBy, "the simulated collectors scrape what they were assigned")
	}
}

func TestDebug_WeightStates(t *testing.T) {
	a, _, f, clock := newWeightedTest(t, WeightedStrategyConfig{})
	a.SetCollectors(withIPs(MakeNCollectors(2, 0)))
	items := MakeNTargetsForJob(4, "job", 0)
	a.SetTargets(items)
	for _, tg := range Debug(a).Targets {
		assert.Equal(t, WeightEstimated, tg.WeightState)
		assert.Equal(t, "default", tg.EstimateSource)
	}
	f.weights[items[0].Hash()] = 500
	f.weights[items[1].Hash()] = 700
	poll(a, clock, time.Minute)
	for _, tg := range Debug(a).Targets {
		switch tg.Hash {
		case items[0].Hash():
			assert.Equal(t, WeightMeasured, tg.WeightState)
			assert.Equal(t, []int64{500}, tg.History)
		case items[1].Hash():
			assert.Equal(t, int64(700), tg.Weight)
		default:
			assert.Equal(t, WeightEstimated, tg.WeightState)
			assert.Equal(t, "job_median", tg.EstimateSource)
		}
	}
	assert.Equal(t, 2, Debug(a).Weighted.Unknown)
}

func TestDebug_PollErrors(t *testing.T) {
	a, _, f, clock := newWeightedTest(t, WeightedStrategyConfig{})
	a.SetCollectors(withIPs(MakeNCollectors(2, 0)))
	a.SetTargets(MakeNTargetsForJob(4, "job", 0))
	f.fail = true
	poll(a, clock, time.Minute)
	poll(a, clock, time.Minute)
	snap := Debug(a)
	assert.Equal(t, 2, snap.Weighted.PollFailed)
	for _, c := range snap.Collectors {
		require.NotNil(t, c.Poll)
		assert.Contains(t, c.Poll.LastError, "404")
		assert.Equal(t, 2, c.Poll.Failures)
		assert.True(t, c.Poll.LastSuccess.IsZero())
	}
	f.fail = false
	poll(a, clock, time.Minute)
	for _, c := range Debug(a).Collectors {
		assert.Empty(t, c.Poll.LastError)
		assert.Zero(t, c.Poll.Failures)
	}
}

func TestDebug_CollectorRemovedMoves(t *testing.T) {
	a, _, f, clock := newWeightedTest(t, WeightedStrategyConfig{})
	a.SetCollectors(withIPs(MakeNCollectors(4, 0)))
	items := MakeNTargetsForJob(40, "job", 0)
	a.SetTargets(items)
	setWeights(f, items, func(int) int64 { return 100 })
	poll(a, clock, time.Minute)
	onRemoved := 0
	for _, item := range a.TargetItems() {
		if item.CollectorName == "collector-2" {
			onRemoved++
		}
	}
	before := len(Debug(a).Moves)
	cols := withIPs(MakeNCollectors(4, 0))
	delete(cols, "collector-2")
	a.SetCollectors(cols)
	snap := Debug(a)
	require.Len(t, snap.Moves, before+onRemoved)
	for _, m := range snap.Moves[:onRemoved] {
		assert.Equal(t, MoveReasonCollectorRemoved, m.Reason)
		assert.Equal(t, "collector-2", m.From)
		assert.Equal(t, int64(100), m.Weight)
	}
	for _, c := range snap.Collectors {
		assert.NotEqual(t, "collector-2", c.Name)
		assert.False(t, c.Since.IsZero())
	}
}

func TestDebug_OtherStrategies(t *testing.T) {
	a, err := New("consistent-hashing", logger)
	require.NoError(t, err)
	a.SetCollectors(MakeNCollectors(3, 0))
	a.SetTargets(MakeNTargetsForJob(300, "job", 0))
	a.SetCollectors(MakeNCollectors(4, 0))
	snap := Debug(a)
	assert.Nil(t, snap.Weighted)
	assert.Equal(t, "consistent-hashing", snap.Strategy)
	sum := 0
	for _, c := range snap.Collectors {
		sum += c.Targets
		assert.Zero(t, c.Load)
	}
	assert.Equal(t, 300, sum)
	require.NotEmpty(t, snap.Moves, "a new collector takes targets from the hash ring")
	toNew := 0
	for _, m := range snap.Moves {
		assert.Equal(t, MoveReasonCollectorAdded, m.Reason)
		if m.To == "collector-3" {
			toNew++
		}
	}
	assert.Positive(t, toNew)
	for _, tg := range snap.Targets {
		assert.Equal(t, WeightNotMeasured, tg.WeightState)
	}
}
