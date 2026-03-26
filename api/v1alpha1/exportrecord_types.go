package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	mcsv1alpha1 "sigs.k8s.io/mcs-api/pkg/apis/v1alpha1"
)

// +kubebuilder:object:root=true

// ExportRecord represents a validated ServiceExport from a spoke cluster.
// Created on the hub cluster by the spoke's ServiceExport controller.
type ExportRecord struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              ExportRecordSpec `json:"spec,omitempty"`
}

type ExportRecordSpec struct {
	// ClusterName is the spoke cluster that created this export.
	ClusterName string `json:"clusterName"`

	// ServiceNamespace is the namespace of the exported service.
	ServiceNamespace string `json:"serviceNamespace"`

	// ServiceName is the name of the exported service.
	ServiceName string `json:"serviceName"`

	// ServiceExportCreationTimestamp is the original ServiceExport's creation time.
	// Used for conflict resolution (oldest wins).
	ServiceExportCreationTimestamp metav1.Time `json:"serviceExportCreationTimestamp"`

	// IsHeadless indicates whether the source Service has ClusterIP=None.
	IsHeadless bool `json:"isHeadless"`

	// Ports from the source Service, converted to MCS ServicePort format.
	// +optional
	Ports []mcsv1alpha1.ServicePort `json:"ports,omitempty"`

	// SessionAffinity from the source Service.
	SessionAffinity corev1.ServiceAffinity `json:"sessionAffinity"`

	// +optional
	SessionAffinityConfig *corev1.SessionAffinityConfig `json:"sessionAffinityConfig,omitempty"`

	// +optional
	InternalTrafficPolicy *corev1.ServiceInternalTrafficPolicy `json:"internalTrafficPolicy,omitempty"`

	// +optional
	TrafficDistribution *string `json:"trafficDistribution,omitempty"`

	// ExportedLabels from ServiceExport.Spec.ExportedLabels.
	// +optional
	ExportedLabels map[string]string `json:"exportedLabels,omitempty"`

	// ExportedAnnotations from ServiceExport.Spec.ExportedAnnotations.
	// +optional
	ExportedAnnotations map[string]string `json:"exportedAnnotations,omitempty"`
}

// +kubebuilder:object:root=true

// ExportRecordList contains a list of ExportRecord.
type ExportRecordList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ExportRecord `json:"items"`
}

func init() {
	SchemeBuilder.Register(&ExportRecord{}, &ExportRecordList{})
}
