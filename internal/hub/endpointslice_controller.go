package hub

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"

	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	mcsv1alpha1 "sigs.k8s.io/mcs-api/pkg/apis/v1alpha1"

	"github.com/anupamghosh/mcs-controller/api/v1alpha1"
)

const (
	// Labels used by spoke when mirroring EndpointSlices to hub.
	LabelSourceCluster    = "mcs-controller.io/source-cluster"
	LabelServiceName      = "mcs-controller.io/service-name"
	LabelServiceNamespace = "mcs-controller.io/service-namespace"

	// MCS conformance-required labels for EndpointSlices on spokes.
	LabelMCSServiceName  = "multicluster.kubernetes.io/service-name"
	LabelMCSSourceCluster = "multicluster.kubernetes.io/source-cluster"
	LabelManagedBy       = "endpointslice.kubernetes.io/managed-by"
	ManagedByValue       = "mcs-controller"
)

// EndpointSliceReconciler watches mirrored EndpointSlices on the hub
// and pushes them to all target spokes with MCS-conformant labels.
type EndpointSliceReconciler struct {
	Client   client.Client
	Scheme   *runtime.Scheme
	SpokeMgr *SpokeManager
}

func (r *EndpointSliceReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	var eps discoveryv1.EndpointSlice
	if err := r.Client.Get(ctx, req.NamespacedName, &eps); err != nil {
		if apierrors.IsNotFound(err) {
			// Mirrored slice was deleted — we need to clean up on spokes.
			// The name encodes the source cluster and service info.
			logger.Info("mirrored EndpointSlice deleted, spoke cleanup needed")
			// TODO: implement cleanup by maintaining a mapping or using spoke-side GC via ownerReferences
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	// Extract source metadata from labels
	sourceCluster := eps.Labels[LabelSourceCluster]
	svcName := eps.Labels[LabelServiceName]
	svcNamespace := eps.Labels[LabelServiceNamespace]
	if svcNamespace == "" {
		svcNamespace = eps.Namespace
	}

	if sourceCluster == "" || svcName == "" {
		logger.Info("skipping EndpointSlice without required labels")
		return ctrl.Result{}, nil
	}

	// Verify a corresponding ExportRecord exists
	records, err := r.listRecordsForService(ctx, svcNamespace, svcName)
	if err != nil {
		return ctrl.Result{}, err
	}
	if len(records) == 0 {
		logger.Info("no ExportRecord found for service, skipping", "service", svcNamespace+"/"+svcName)
		return ctrl.Result{}, nil
	}

	// Push to all target spokes
	for _, spokeName := range r.SpokeMgr.ListSpokes() {
		spokeClient, ok := r.SpokeMgr.GetClient(spokeName)
		if !ok {
			continue
		}

		if err := r.applyEndpointSlice(ctx, spokeClient, &eps, sourceCluster, svcName, svcNamespace); err != nil {
			logger.Error(err, "failed to apply EndpointSlice to spoke", "spoke", spokeName)
		}
	}

	return ctrl.Result{}, nil
}

func (r *EndpointSliceReconciler) listRecordsForService(ctx context.Context, namespace, name string) ([]*v1alpha1.ExportRecord, error) {
	var list v1alpha1.ExportRecordList
	if err := r.Client.List(ctx, &list, client.InNamespace(namespace)); err != nil {
		return nil, err
	}

	var records []*v1alpha1.ExportRecord
	for i := range list.Items {
		rec := &list.Items[i]
		if rec.Spec.ServiceNamespace == namespace && rec.Spec.ServiceName == name {
			records = append(records, rec)
		}
	}
	return records, nil
}

func (r *EndpointSliceReconciler) applyEndpointSlice(
	ctx context.Context,
	spokeClient client.Client,
	source *discoveryv1.EndpointSlice,
	sourceCluster, svcName, svcNamespace string,
) error {
	targetName := mcsEndpointSliceName(svcName, sourceCluster, source.Name)

	desired := &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name:      targetName,
			Namespace: svcNamespace,
			Labels: map[string]string{
				LabelMCSServiceName:   svcName,
				LabelMCSSourceCluster: sourceCluster,
				LabelManagedBy:        ManagedByValue,
			},
		},
		AddressType: source.AddressType,
		Endpoints:   source.Endpoints,
		Ports:       source.Ports,
	}

	// Set OwnerReference to ServiceImport on the spoke
	siKey := types.NamespacedName{Name: svcName, Namespace: svcNamespace}
	var si mcsv1alpha1.ServiceImport
	if err := spokeClient.Get(ctx, siKey, &si); err == nil {
		desired.OwnerReferences = []metav1.OwnerReference{
			{
				APIVersion: mcsv1alpha1.GroupVersion.String(),
				Kind:       "ServiceImport",
				Name:       si.Name,
				UID:        si.UID,
			},
		}
	}

	// Create or update
	var existing discoveryv1.EndpointSlice
	err := spokeClient.Get(ctx, types.NamespacedName{Name: targetName, Namespace: svcNamespace}, &existing)
	if apierrors.IsNotFound(err) {
		return spokeClient.Create(ctx, desired)
	}
	if err != nil {
		return err
	}

	existing.Endpoints = desired.Endpoints
	existing.Ports = desired.Ports
	existing.AddressType = desired.AddressType
	existing.Labels = desired.Labels
	existing.OwnerReferences = desired.OwnerReferences
	return spokeClient.Update(ctx, &existing)
}

// mcsEndpointSliceName generates a deterministic name for the MCS EndpointSlice on a spoke.
func mcsEndpointSliceName(svcName, sourceCluster, originalName string) string {
	hash := sha256.Sum256([]byte(originalName))
	short := hex.EncodeToString(hash[:])[:8]
	name := fmt.Sprintf("%s-%s-%s", svcName, sourceCluster, short)
	// Kubernetes names must be <= 253 chars
	if len(name) > 253 {
		name = name[:253]
	}
	return name
}

func (r *EndpointSliceReconciler) SetupWithManager(mgr ctrl.Manager) error {
	// Only watch EndpointSlices that have the source-cluster label (mirrored from spokes)
	hasMCSLabel := predicate.NewPredicateFuncs(func(obj client.Object) bool {
		labels := obj.GetLabels()
		_, hasSource := labels[LabelSourceCluster]
		_, hasSvc := labels[LabelServiceName]
		return hasSource && hasSvc
	})

	return ctrl.NewControllerManagedBy(mgr).
		For(&discoveryv1.EndpointSlice{}).
		WithEventFilter(hasMCSLabel).
		Complete(r)
}

// CleanupEndpointSlicesForCluster deletes all MCS EndpointSlices from spokes
// that originated from the given source cluster for a specific service.
func (r *EndpointSliceReconciler) CleanupEndpointSlicesForCluster(ctx context.Context, sourceCluster, svcNamespace, svcName string) error {
	var errs []string

	for _, spokeName := range r.SpokeMgr.ListSpokes() {
		spokeClient, ok := r.SpokeMgr.GetClient(spokeName)
		if !ok {
			continue
		}

		var epsList discoveryv1.EndpointSliceList
		if err := spokeClient.List(ctx, &epsList,
			client.InNamespace(svcNamespace),
			client.MatchingLabels{
				LabelMCSServiceName:   svcName,
				LabelMCSSourceCluster: sourceCluster,
				LabelManagedBy:        ManagedByValue,
			},
		); err != nil {
			errs = append(errs, fmt.Sprintf("spoke %s list: %v", spokeName, err))
			continue
		}

		for i := range epsList.Items {
			if err := spokeClient.Delete(ctx, &epsList.Items[i]); err != nil && !apierrors.IsNotFound(err) {
				errs = append(errs, fmt.Sprintf("spoke %s delete: %v", spokeName, err))
			}
		}
	}

	if len(errs) > 0 {
		return fmt.Errorf("errors cleaning up EndpointSlices: %s", strings.Join(errs, "; "))
	}
	return nil
}
