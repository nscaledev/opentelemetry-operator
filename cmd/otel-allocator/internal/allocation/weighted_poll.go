// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package allocation

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"
)

// maxWeightsResponseBytes bounds memory used per collector response.
const maxWeightsResponseBytes = 64 << 20

// pollConcurrency bounds parallel requests to collectors.
const pollConcurrency = 16

// weightsResponse is the body served by each collector on the weights endpoint.
type weightsResponse struct {
	CollectorID string           `json:"collector_id"`
	Targets     []reportedTarget `json:"targets"`
}

// reportedTarget is one target's last scrape as reported by a collector.
type reportedTarget struct {
	ID      string `json:"id"`
	Job     string `json:"job"`
	Samples int64  `json:"samples"`
	Series  int64  `json:"series"`
	Up      bool   `json:"up"`
}

// weightFetcher reads the weights a collector reports.
type weightFetcher interface {
	fetch(ctx context.Context, collector, ip string) ([]reportedTarget, error)
}

type httpWeightFetcher struct {
	client *http.Client
	port   string
	path   string
}

func newHTTPWeightFetcher(cfg WeightedStrategyConfig) *httpWeightFetcher {
	return &httpWeightFetcher{
		client: &http.Client{Timeout: cfg.PollTimeout},
		port:   strconv.Itoa(cfg.WeightsPort),
		path:   cfg.WeightsPath,
	}
}

func (f *httpWeightFetcher) fetch(ctx context.Context, collector, ip string) ([]reportedTarget, error) {
	if ip == "" {
		return nil, fmt.Errorf("collector %s has no pod IP", collector)
	}
	url := "http://" + net.JoinHostPort(ip, f.port) + f.path
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
	if err != nil {
		return nil, err
	}
	resp, err := f.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("unexpected status %d from %s", resp.StatusCode, url)
	}
	var body weightsResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxWeightsResponseBytes)).Decode(&body); err != nil {
		return nil, fmt.Errorf("decoding weights from %s: %w", url, err)
	}
	// A reused pod IP can point at another pod; its weights would be misattributed.
	if body.CollectorID != "" && body.CollectorID != collector {
		return nil, fmt.Errorf("collector_id %q from %s does not match pod %s", body.CollectorID, url, collector)
	}
	return body.Targets, nil
}

// fetchAll polls every collector in parallel; each request is bounded by the poll timeout.
func fetchAll(ctx context.Context, fetcher weightFetcher, endpoints map[string]string, timeout time.Duration) []collectorReport {
	reports := make([]collectorReport, 0, len(endpoints))
	var mu sync.Mutex
	var wg sync.WaitGroup
	sem := make(chan struct{}, pollConcurrency)
	for name, ip := range endpoints {
		wg.Go(func() {
			sem <- struct{}{}
			defer func() { <-sem }()
			reqCtx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			targets, err := fetcher.fetch(reqCtx, name, ip)
			mu.Lock()
			reports = append(reports, collectorReport{collector: name, targets: targets, err: err})
			mu.Unlock()
		})
	}
	wg.Wait()
	return reports
}
