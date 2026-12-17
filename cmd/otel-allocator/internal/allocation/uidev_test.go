// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package allocation_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/prometheus/common/config"
	"github.com/prometheus/common/model"
	promconfig "github.com/prometheus/prometheus/config"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/stretchr/testify/require"

	"github.com/open-telemetry/opentelemetry-operator/cmd/otel-allocator/internal/allocation"
	"github.com/open-telemetry/opentelemetry-operator/cmd/otel-allocator/internal/server"
	"github.com/open-telemetry/opentelemetry-operator/cmd/otel-allocator/internal/target"
)

// TestUIDevServer serves the debug UI over a populated allocator for manual checks. It is skipped
// unless TA_UI_DEV_ADDR is set, e.g.:
//
//	TA_UI_DEV_ADDR=127.0.0.1:39431 go test -run TestUIDevServer -timeout 0 ./cmd/otel-allocator/internal/allocation/
//
// TA_UI_DEV_STRATEGY picks another strategy; TA_UI_DEV_DURATION bounds the run (default 30m).
func TestUIDevServer(t *testing.T) {
	addr := os.Getenv("TA_UI_DEV_ADDR")
	if addr == "" {
		t.Skip("set TA_UI_DEV_ADDR to run the debug UI dev server")
	}
	strategy := envOr("TA_UI_DEV_STRATEGY", "weighted")
	runFor, err := time.ParseDuration(envOr("TA_UI_DEV_DURATION", "30m"))
	require.NoError(t, err)

	alloc, err := allocation.New(strategy, logr.Discard(), allocation.WithStrategyConfig(allocation.StrategyConfig{Weighted: allocation.WeightedStrategyConfig{
		PollInterval: 3 * time.Second, MaxMovesPerInterval: 8, MinMoveInterval: 45 * time.Second,
	}}))
	require.NoError(t, err)

	items, weights, configs := devFixture()
	if strategy == "weighted" {
		allocation.SetWeightReporterForTest(alloc, func(collector string) (map[target.ItemHash]int64, error) {
			// One pod never answers, like a collector without the weights endpoint.
			if collector == "otel-collector-6" {
				return nil, errors.New(`Get "http://10.4.1.16:8429/api/v1/allocator/weights": dial tcp 10.4.1.16:8429: connect: connection refused`)
			}
			out := map[target.ItemHash]int64{}
			for h, it := range alloc.TargetItems() {
				if w, ok := weights[h]; ok && it.CollectorName == collector {
					out[h] = w
				}
			}
			return out, nil
		})
	}

	srv, err := server.NewServer(logr.Discard(), alloc, addr, server.WithStartupGate(), server.WithReadyCheck(allocation.Settled(alloc)))
	require.NoError(t, err)
	require.NoError(t, srv.UpdateScrapeConfigResponse(configs))
	ctx, cancel := context.WithTimeout(t.Context(), runFor)
	defer cancel()

	alloc.SetTargets(items)
	srv.MarkTargetsSynced()
	alloc.SetCollectors(devCollectors(0, 9))
	srv.MarkCollectorsSynced()
	allocation.StartBackground(ctx, alloc)
	go func() {
		// Membership changes, so every move reason shows up in the log.
		steps := []struct {
			after time.Duration
			cols  map[string]*allocation.Collector
		}{
			{20 * time.Second, devCollectors(0, 10)},
			{40 * time.Second, without(devCollectors(0, 10), "otel-collector-3")},
		}
		start := time.Now()
		for _, s := range steps {
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Until(start.Add(s.after))):
			}
			alloc.SetCollectors(s.cols)
		}
	}()
	go func() {
		<-ctx.Done()
		_ = srv.Shutdown(context.Background())
	}()
	t.Logf("debug UI on http://%s%s (strategy %s, %d targets)", addr, server.UIPath, strategy, len(items))
	if err := srv.Start(); err != nil && !errors.Is(err, context.Canceled) && err.Error() != "http: Server closed" {
		t.Fatal(err)
	}
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func devCollectors(from, to int) map[string]*allocation.Collector {
	out := map[string]*allocation.Collector{}
	for i := from; i < to; i++ {
		name := fmt.Sprintf("otel-collector-%d", i)
		out[name] = &allocation.Collector{Name: name, NodeName: fmt.Sprintf("gpu-node-%02d", i*3%17), IP: fmt.Sprintf("10.4.1.%d", 10+i)}
	}
	return out
}

func without(m map[string]*allocation.Collector, name string) map[string]*allocation.Collector {
	delete(m, name)
	return m
}

// devFixture is ~2,400 targets with heavy-tailed weights, a few giants, unmeasured targets and one
// host whose 16 shards share an address.
func devFixture() ([]*target.Item, map[target.ItemHash]int64, map[string]*promconfig.ScrapeConfig) {
	rng := rand.New(rand.NewPCG(7, 11))
	pareto := func(scale float64) int64 { return int64(math.Min(scale/math.Pow(1-rng.Float64(), 1/1.1), 2e6)) }
	var items []*target.Item
	weights := map[target.ItemHash]int64{}
	add := func(job, addr, ns, pod, node string, extra []string, w int64) {
		kv := append([]string{"__address__", addr, "__meta_kubernetes_namespace", ns, "__meta_kubernetes_pod_name", pod, "__meta_kubernetes_pod_node_name", node, "instance", addr}, extra...)
		ls := labels.FromStrings(kv...)
		it := target.NewItem(job, addr, ls, "", target.HashLabels(ls, job))
		items = append(items, it)
		if w > 0 {
			weights[it.Hash()] = w
		}
	}
	node := func(i int) string { return fmt.Sprintf("gpu-node-%02d", i%40) }
	for i := range 40 {
		add("node-exporter", fmt.Sprintf("10.2.0.%d:9100", i), "monitoring", fmt.Sprintf("node-exporter-%05x", i*7919), node(i), nil, 1200+int64(rng.IntN(600)))
		add("cadvisor", fmt.Sprintf("10.2.0.%d:10250", i), "kube-system", "kubelet", node(i), []string{"__metrics_path__", "/metrics/cadvisor"}, 6000+pareto(2000))
		add("kubelet", fmt.Sprintf("10.2.0.%d:10250", i), "kube-system", "kubelet", node(i), nil, 900+int64(rng.IntN(300)))
	}
	add("kube-state-metrics", "10.3.0.5:8080", "monitoring", "kube-state-metrics-7c9f", node(3), nil, 420000)
	add("kube-apiserver", "10.0.0.1:6443", "default", "", "", nil, 160000)
	// One DCGM host exposes 16 shards on one port; all of them landing on one collector was a real incident.
	for s := range 16 {
		add("dcgm-exporter", "gpu-host-07:9400", "gpu-operator", "nvidia-dcgm-exporter-x2k4", "gpu-node-07", []string{"__param_shard", fmt.Sprint(s), "shard", fmt.Sprint(s)}, 30000+int64(rng.IntN(8000)))
	}
	for s := range 4 {
		add("vllm", "inference-gw:8000", "inference", "vllm-gateway-0", node(9), []string{"__metrics_path__", fmt.Sprintf("/metrics/%d", s)}, 9000+pareto(400))
	}
	apps := []string{"checkout", "billing", "search", "ingest", "auth", "inference", "scheduler", "storage-proxy", "ray-head", "ray-worker", "slurm-exporter", "redfish-exporter"}
	for i := 0; len(items) < 2400; i++ {
		app := apps[i%len(apps)]
		w := pareto(150)
		if i%83 == 0 {
			w = 0 // never reported: estimated from the median
		}
		add("serviceMonitor/"+app, fmt.Sprintf("10.8.%d.%d:8080", i/250, i%250), app, fmt.Sprintf("%s-%d-%04x", app, i%7, i*2654435761%65536), node(i), []string{"app", app}, w)
	}
	configs := map[string]*promconfig.ScrapeConfig{}
	for _, it := range items {
		if _, ok := configs[it.JobName]; ok {
			continue
		}
		c := &promconfig.ScrapeConfig{JobName: it.JobName, ScrapeInterval: model.Duration(30 * time.Second), ScrapeTimeout: model.Duration(10 * time.Second), MetricsPath: "/metrics", Scheme: "http", HTTPClientConfig: config.HTTPClientConfig{FollowRedirects: true}}
		if it.JobName == "redfish" || it.JobName == "serviceMonitor/redfish-exporter" {
			c.HTTPClientConfig.BasicAuth = &config.BasicAuth{Username: "bmc", Password: "do-not-show-me"}
		}
		configs[it.JobName] = c
	}
	return items, weights, configs
}
