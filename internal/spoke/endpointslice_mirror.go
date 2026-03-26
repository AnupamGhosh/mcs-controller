package spoke

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sync"

	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	mcsv1alpha1 "sigs.k8s.io/mcs-api/pkg/apis/v1alpha1"
)

const (
	labelSourceCluster    = "mcs-controller.io/source-cluster"
	labelServiceName      = "mcs-controller.io/service-name"
	labelServiceNamespace = "mcs-controller.io/service-namespace"
	labelK8sServiceName   = "kubernetes.io/service-name"
)

// EndpointSliceMirrorReconciler watches local EndpointSlices for exported Services
// and mirrors them to the hub cluster.
type EndpointSliceMirrorReconciler struct {
	Client      client.Client
	HubClient   client.Client
	Scheme      *runtime.Scheme
	ClusterName string

	// In-memory cache of what was last written to hub, keyed by mirrored object NamespacedName.
	// Lost on restart — spoke re-syncs all mirrored slices once (harmless).
	mu          sync.RWMutex
	lastWritten map[types.NamespacedName]*discoveryv1.EndpointSlice
}

func (r *EndpointSliceMirrorReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx).WithValues("cluster", r.ClusterName)

	var eps discoveryv1.EndpointSlice
	if err := r.Client.Get(ctx, req.NamespacedName, &eps); err != nil {
		if apierrors.IsNotFound(err) {
			// Local EndpointSlice deleted — delete mirror on hub
			return ctrl.Result{}, r.deleteMirror(ctx, req.NamespacedName)
		}
		return ctrl.Result{}, err
	}

	// Get the service name from the standard label
	svcName := eps.Labels[labelK8sServiceName]
	if svcName == "" {
		return ctrl.Result{}, nil
	}

	// Check if a ServiceExport exists for this Service
	var se mcsv1alpha1.ServiceExport
	if err := r.Client.Get(ctx, types.NamespacedName{Name: svcName, Namespace: eps.Namespace}, &se); err != nil {
		if apierrors.IsNotFound(err) {
			// No ServiceExport — not an exported service, skip
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	// Skip if ServiceExport is being deleted
	if !se.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	mirrorKey := r.mirroredKey(eps.Namespace, eps.Name)

	// Check cache — skip if nothing changed
	r.mu.RLock()
	cached, hasCached := r.lastWritten[mirrorKey]
	r.mu.RUnlock()

	if hasCached && !endpointSliceChanged(&eps, cached) {
		return ctrl.Result{}, nil
	}

	// Build and apply mirrored EndpointSlice on hub
	mirror := r.buildMirror(&eps, svcName)

	if err := r.applyMirror(ctx, mirror); err != nil {
		logger.Error(err, "failed to mirror EndpointSlice to hub")
		return ctrl.Result{}, err
	}

	// Update cache
	r.mu.Lock()
	if r.lastWritten == nil {
		r.lastWritten = make(map[types.NamespacedName]*discoveryv1.EndpointSlice)
	}
	r.lastWritten[mirrorKey] = mirror.DeepCopy()
	r.mu.Unlock()

	logger.V(1).Info("mirrored EndpointSlice to hub", "source", req.NamespacedName, "mirror", mirror.Name)
	return ctrl.Result{}, nil
}

// endpointSliceChanged compares only the meaningful fields.
func endpointSliceChanged(local, cached *discoveryv1.EndpointSlice) bool {
	return !equality.Semantic.DeepEqual(local.Endpoints, cached.Endpoints) ||
		!equality.Semantic.DeepEqual(local.Ports, cached.Ports) ||
		local.AddressType != cached.AddressType
}

func (r *EndpointSliceMirrorReconciler) buildMirror(source *discoveryv1.EndpointSlice, svcName string) *discoveryv1.EndpointSlice {
	mirrorName := r.mirroredName(source.Namespace, source.Name)

	return &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name:      mirrorName,
			Namespace: source.Namespace,
			Labels: map[string]string{
				labelSourceCluster:    r.ClusterName,
				labelServiceName:      svcName,
				labelServiceNamespace: source.Namespace,
			},
		},
		AddressType: source.AddressType,
		Endpoints:   source.Endpoints,
		Ports:       source.Ports,
	}
}

func (r *EndpointSliceMirrorReconciler) applyMirror(ctx context.Context, desired *discoveryv1.EndpointSlice) error {
	key := types.NamespacedName{Name: desired.Name, Namespace: desired.Namespace}

	var existing discoveryv1.EndpointSlice
	err := r.HubClient.Get(ctx, key, &existing)
	if apierrors.IsNotFound(err) {
		return r.HubClient.Create(ctx, desired)
	}
	if err != nil {
		return err
	}

	existing.Endpoints = desired.Endpoints
	existing.Ports = desired.Ports
	existing.AddressType = desired.AddressType
	existing.Labels = desired.Labels
	return r.HubClient.Update(ctx, &existing)
}

func (r *EndpointSliceMirrorReconciler) deleteMirror(ctx context.Context, localKey types.NamespacedName) error {
	mirrorKey := r.mirroredKey(localKey.Namespace, localKey.Name)

	mirror := &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name:      mirrorKey.Name,
			Namespace: mirrorKey.Namespace,
		},
	}
	if err := r.HubClient.Delete(ctx, mirror); err != nil && !apierrors.IsNotFound(err) {
		return err
	}

	// Remove from cache
	r.mu.Lock()
	delete(r.lastWritten, mirrorKey)
	r.mu.Unlock()

	return nil
}

func (r *EndpointSliceMirrorReconciler) mirroredName(namespace, name string) string {
	hash := sha256.Sum256([]byte(name))
	short := hex.EncodeToString(hash[:])[:8]
	n := fmt.Sprintf("%s-%s-%s", r.ClusterName, name, short)
	if len(n) > 253 {
		n = n[:253]
	}
	return n
}

func (r *EndpointSliceMirrorReconciler) mirroredKey(namespace, name string) types.NamespacedName {
	return types.NamespacedName{
		Name:      r.mirroredName(namespace, name),
		Namespace: namespace,
	}
}

func (r *EndpointSliceMirrorReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named("endpointslice-mirror").
		For(&discoveryv1.EndpointSlice{}).
		Complete(r)
}
