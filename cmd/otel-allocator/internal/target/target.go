// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package target

import (
	"strconv"
	"strings"
	"sync"

	"github.com/cespare/xxhash/v2"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
)

// seps is the separator used between label name/value pairs in hash computation.
// This matches Prometheus's label hashing approach.
var seps = []byte{'\xff'}

// hasherPool is a pool of xxhash digesters for efficient hash computation.
var hasherPool = sync.Pool{
	New: func() any {
		return xxhash.New()
	},
}

// nodeLabels are labels that are used to identify the node on which the given
// target is residing. To learn more about these labels, please refer to:
// https://prometheus.io/docs/prometheus/latest/configuration/configuration/#kubernetes_sd_config
var (
	nodeLabels = []string{
		"__meta_kubernetes_pod_node_name",
		"__meta_kubernetes_node_name",
		"__meta_kubernetes_endpoint_node_name",
	}
	endpointSliceTargetKindLabel = "__meta_kubernetes_endpointslice_address_target_kind"
	endpointSliceTargetNameLabel = "__meta_kubernetes_endpointslice_address_target_name"
	endpointSliceName            = "__meta_kubernetes_endpointslice_name"
	namespaceLabel               = "__meta_kubernetes_namespace"
	relevantLabelNames           = append(nodeLabels, endpointSliceTargetKindLabel, endpointSliceTargetNameLabel)
)

type ItemHash uint64

func (h ItemHash) String() string {
	return strconv.FormatUint(uint64(h), 10)
}

// Item represents a target to be scraped.
type Item struct {
	JobName       string
	TargetURL     string
	Labels        labels.Labels
	CollectorName string
	hash          ItemHash
	placementKey  ItemHash
}

func (t *Item) Hash() ItemHash {
	return t.hash
}

// PlacementKey identifies the scrape across jobs: items of different jobs with the same key are the
// same scrape. It falls back to Hash when the item was created without one.
func (t *Item) PlacementKey() ItemHash {
	if t.placementKey == 0 {
		return t.hash
	}
	return t.placementKey
}

// HashLabels computes the item hash for a fully materialized label set and job name.
// It delegates to HashFromBuilder so the result is identical to the hash computed while
// relabeling targets during discovery. Callers that already hold a labels.Builder (e.g. the
// discoverer's hot path) should use HashFromBuilder directly to avoid allocating a builder.
func HashLabels(ls labels.Labels, jobName string) ItemHash {
	return HashFromBuilder(labels.NewBuilder(ls), jobName)
}

// HashFromBuilder computes a hash from a labels.Builder, skipping meta labels.
// Meta labels are skipped because Prometheus discards them after relabeling, so two targets
// that differ only in meta labels are the same scrape target and must hash identically.
func HashFromBuilder(builder *labels.Builder, jobName string) ItemHash {
	hash := hasherPool.Get().(*xxhash.Digest)
	hash.Reset()
	builder.Range(func(l labels.Label) {
		// Skip meta labels - they are discarded after relabeling in Prometheus.
		// For details, see https://github.com/prometheus/prometheus/blob/e6cfa720fbe6280153fab13090a483dbd40bece3/scrape/target.go#L534
		if strings.HasPrefix(l.Name, model.MetaLabelPrefix) {
			return
		}
		_, _ = hash.WriteString(l.Name)
		_, _ = hash.Write(seps)
		_, _ = hash.WriteString(l.Value)
		_, _ = hash.Write(seps)
	})
	_, _ = hash.WriteString(jobName)
	result := hash.Sum64()
	hasherPool.Put(hash)
	return ItemHash(result)
}

// PlacementKeyLabels computes the placement key for a fully materialized label set and job name.
func PlacementKeyLabels(ls labels.Labels, jobName string) ItemHash {
	return PlacementKeyFromBuilder(labels.NewBuilder(ls), jobName)
}

// PlacementKeyFromBuilder hashes the scrape URL labels and the labels Prometheus keeps after
// relabeling, without the job name, so the same scrape in two jobs gets the same key.
// It ignores label order, since jobs with different relabel rules can add labels in a different order.
func PlacementKeyFromBuilder(builder *labels.Builder, jobName string) ItemHash {
	hash := hasherPool.Get().(*xxhash.Digest)
	var sum uint64
	hasJob, hasInstance := false, false
	address := ""
	add := func(name, value string) {
		hash.Reset()
		_, _ = hash.WriteString(name)
		_, _ = hash.Write(seps)
		_, _ = hash.WriteString(value)
		sum += hash.Sum64()
	}
	builder.Range(func(l labels.Label) {
		if !placementLabel(l.Name) {
			return
		}
		hasJob = hasJob || l.Name == model.JobLabel
		hasInstance = hasInstance || l.Name == model.InstanceLabel
		if l.Name == model.AddressLabel {
			address = l.Value
		}
		add(l.Name, l.Value)
	})
	// Prometheus sets job to the job name when relabeling did not set it.
	if !hasJob {
		add(model.JobLabel, jobName)
	}
	// Prometheus sets instance to the address when relabeling did not set it.
	if !hasInstance && address != "" {
		add(model.InstanceLabel, address)
	}
	hasherPool.Put(hash)
	return ItemHash(sum)
}

// placementLabel reports whether a label is part of the scrape URL or of the final scraped labels.
func placementLabel(name string) bool {
	if !strings.HasPrefix(name, model.ReservedLabelPrefix) {
		return true
	}
	return name == model.AddressLabel || name == model.SchemeLabel || name == model.MetricsPathLabel || strings.HasPrefix(name, model.ParamLabelPrefix)
}

func (t *Item) GetNodeName() string {
	relevantLabels := t.Labels.MatchLabels(true, relevantLabelNames...)
	for _, label := range nodeLabels {
		if val := relevantLabels.Get(label); val != "" {
			return val
		}
	}

	if val := relevantLabels.Get(endpointSliceTargetKindLabel); val != "Node" {
		return ""
	}

	return relevantLabels.Get(endpointSliceTargetNameLabel)
}

// GetEndpointSliceName returns the name of the EndpointSlice that the target is part of.
// If the target is not part of an EndpointSlice, it returns an empty string.
func (t *Item) GetEndpointSliceName() string {
	return t.Labels.Get(endpointSliceName)
}

// GetNamespace returns the namespace of the target.
// If the target does not have the __meta_kubernetes_namespace label, it returns an empty string.
func (t *Item) GetNamespace() string {
	return t.Labels.Get(namespaceLabel)
}

// NewItem Creates a new target item.
// The hash must be computed by the caller (see HashFromBuilder/HashLabels); it identifies the
// target for allocation and deduplication.
// INVARIANTS:
// * Item fields must not be modified after creation.
func NewItem(jobName, targetURL string, itemLabels labels.Labels, collectorName string, hash ItemHash) *Item {
	return NewItemWithPlacementKey(jobName, targetURL, itemLabels, collectorName, hash, 0)
}

// NewItemWithPlacementKey is NewItem with a placement key (see PlacementKeyFromBuilder).
func NewItemWithPlacementKey(jobName, targetURL string, itemLabels labels.Labels, collectorName string, hash, placementKey ItemHash) *Item {
	return &Item{
		JobName:       jobName,
		TargetURL:     targetURL,
		Labels:        itemLabels,
		CollectorName: collectorName,
		hash:          hash,
		placementKey:  placementKey,
	}
}
