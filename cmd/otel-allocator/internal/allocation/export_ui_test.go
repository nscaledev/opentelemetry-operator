// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package allocation

import (
	"strconv"

	"github.com/open-telemetry/opentelemetry-operator/cmd/otel-allocator/internal/target"
)

// SetWeightReporterForTest makes a weighted allocator read weights from report instead of polling pods.
func SetWeightReporterForTest(a Allocator, report func(collector string) (map[target.ItemHash]int64, error)) {
	a.(*allocator).weighted.fetcher = fetcherFunc(func(collector string) ([]reportedTarget, error) {
		got, err := report(collector)
		if err != nil {
			return nil, err
		}
		out := make([]reportedTarget, 0, len(got))
		for h, v := range got {
			out = append(out, reportedTarget{ID: strconv.FormatUint(uint64(h), 10), Samples: v, Up: true})
		}
		return out, nil
	})
}
