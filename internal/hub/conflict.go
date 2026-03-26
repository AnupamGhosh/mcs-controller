package hub

import (
	"sort"

	corev1 "k8s.io/api/core/v1"
	mcsv1alpha1 "sigs.k8s.io/mcs-api/pkg/apis/v1alpha1"

	"github.com/anupamghosh/mcs-controller/api/v1alpha1"
)

// ConflictResult holds the outcome of conflict resolution.
type ConflictResult struct {
	Winner  *v1alpha1.ExportRecord
	Losers  []*v1alpha1.ExportRecord
	Reasons []mcsv1alpha1.ServiceExportConditionReason
}

// ResolveConflicts determines which ExportRecord wins when multiple clusters
// export the same service. Oldest ServiceExportCreationTimestamp wins,
// tie-break by cluster name (alphabetical).
func ResolveConflicts(records []*v1alpha1.ExportRecord) *ConflictResult {
	if len(records) == 0 {
		return &ConflictResult{}
	}

	// Sort by creation timestamp, then by cluster name
	sorted := make([]*v1alpha1.ExportRecord, len(records))
	copy(sorted, records)
	sort.Slice(sorted, func(i, j int) bool {
		ti := sorted[i].Spec.ServiceExportCreationTimestamp.Time
		tj := sorted[j].Spec.ServiceExportCreationTimestamp.Time
		if !ti.Equal(tj) {
			return ti.Before(tj)
		}
		return sorted[i].Spec.ClusterName < sorted[j].Spec.ClusterName
	})

	result := &ConflictResult{
		Winner: sorted[0],
		Losers: sorted[1:],
	}

	// Detect conflicts
	result.Reasons = detectConflicts(sorted)

	return result
}

// detectConflicts checks for property mismatches across all records.
func detectConflicts(records []*v1alpha1.ExportRecord) []mcsv1alpha1.ServiceExportConditionReason {
	if len(records) <= 1 {
		return nil
	}

	var reasons []mcsv1alpha1.ServiceExportConditionReason
	winner := records[0]

	for _, r := range records[1:] {
		// Type conflict: headless vs non-headless
		if r.Spec.IsHeadless != winner.Spec.IsHeadless {
			reasons = appendUnique(reasons, mcsv1alpha1.ServiceExportReasonTypeConflict)
		}

		// Port conflict
		if hasPortConflict(winner.Spec.Ports, r.Spec.Ports) {
			reasons = appendUnique(reasons, mcsv1alpha1.ServiceExportReasonPortConflict)
		}

		// SessionAffinity conflict
		if r.Spec.SessionAffinity != winner.Spec.SessionAffinity {
			reasons = appendUnique(reasons, mcsv1alpha1.ServiceExportReasonSessionAffinityConflict)
		}

		// SessionAffinityConfig conflict
		if !sessionAffinityConfigEqual(winner.Spec.SessionAffinityConfig, r.Spec.SessionAffinityConfig) {
			reasons = appendUnique(reasons, mcsv1alpha1.ServiceExportReasonSessionAffinityConfigConflict)
		}

		// InternalTrafficPolicy conflict
		if !internalTrafficPolicyEqual(winner.Spec.InternalTrafficPolicy, r.Spec.InternalTrafficPolicy) {
			reasons = appendUnique(reasons, mcsv1alpha1.ServiceExportReasonInternalTrafficPolicyConflict)
		}

		// TrafficDistribution conflict
		if !stringPtrEqual(winner.Spec.TrafficDistribution, r.Spec.TrafficDistribution) {
			reasons = appendUnique(reasons, mcsv1alpha1.ServiceExportReasonTrafficDistributionConflict)
		}

		// ExportedLabels conflict
		if !mapEqual(winner.Spec.ExportedLabels, r.Spec.ExportedLabels) {
			reasons = appendUnique(reasons, mcsv1alpha1.ServiceExportReasonLabelsConflict)
		}

		// ExportedAnnotations conflict
		if !mapEqual(winner.Spec.ExportedAnnotations, r.Spec.ExportedAnnotations) {
			reasons = appendUnique(reasons, mcsv1alpha1.ServiceExportReasonAnnotationsConflict)
		}
	}

	return reasons
}

// hasPortConflict checks if two port lists differ in any way:
// different number of ports, different port names, or same-named ports with different values.
func hasPortConflict(a, b []mcsv1alpha1.ServicePort) bool {
	if len(a) != len(b) {
		return true
	}
	aByName := make(map[string]mcsv1alpha1.ServicePort)
	for _, p := range a {
		aByName[p.Name] = p
	}
	for _, p := range b {
		existing, ok := aByName[p.Name]
		if !ok {
			return true
		}
		if existing.Port != p.Port || existing.Protocol != p.Protocol {
			return true
		}
	}
	return false
}

// MergePorts computes the union of ports from all ExportRecords.
// For same-named ports with different values, the winner's definition is used.
func MergePorts(winner *v1alpha1.ExportRecord, all []*v1alpha1.ExportRecord) []mcsv1alpha1.ServicePort {
	portMap := make(map[string]mcsv1alpha1.ServicePort)

	// Winner's ports take precedence
	for _, p := range winner.Spec.Ports {
		portMap[p.Name] = p
	}

	// Add unique ports from other records
	for _, r := range all {
		for _, p := range r.Spec.Ports {
			if _, exists := portMap[p.Name]; !exists {
				portMap[p.Name] = p
			}
		}
	}

	ports := make([]mcsv1alpha1.ServicePort, 0, len(portMap))
	for _, p := range portMap {
		ports = append(ports, p)
	}

	// Sort for deterministic output
	sort.Slice(ports, func(i, j int) bool {
		return ports[i].Name < ports[j].Name
	})

	return ports
}

func sessionAffinityConfigEqual(a, b *corev1.SessionAffinityConfig) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	if a.ClientIP == nil && b.ClientIP == nil {
		return true
	}
	if a.ClientIP == nil || b.ClientIP == nil {
		return false
	}
	return intPtrEqual(a.ClientIP.TimeoutSeconds, b.ClientIP.TimeoutSeconds)
}

func internalTrafficPolicyEqual(a, b *corev1.ServiceInternalTrafficPolicy) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return *a == *b
}

func stringPtrEqual(a, b *string) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return *a == *b
}

func intPtrEqual(a, b *int32) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return *a == *b
}

func mapEqual(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if bv, ok := b[k]; !ok || bv != v {
			return false
		}
	}
	return true
}

func appendUnique(reasons []mcsv1alpha1.ServiceExportConditionReason, r mcsv1alpha1.ServiceExportConditionReason) []mcsv1alpha1.ServiceExportConditionReason {
	for _, existing := range reasons {
		if existing == r {
			return reasons
		}
	}
	return append(reasons, r)
}
