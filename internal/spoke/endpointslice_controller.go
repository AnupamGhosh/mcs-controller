package spoke

import (
	"context"

	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	mcsv1alpha1 "sigs.k8s.io/mcs-api/pkg/apis/v1alpha1"

	"github.com/anupamghosh/mcs-controller/internal/common"
)

const (
	labelMCSServiceName = "multicluster.kubernetes.io/service-name"
	labelK8sSvcName     = "kubernetes.io/service-name"
)

// EndpointSliceLabelReconciler watches MCS EndpointSlices (pushed by hub)
// and ensures the kubernetes.io/service-name label points to the derived Service.
// This allows kube-proxy to discover endpoints for the derived Service.
type EndpointSliceLabelReconciler struct {
	Client client.Client
	Scheme *runtime.Scheme
}

func (r *EndpointSliceLabelReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	var eps discoveryv1.EndpointSlice
	if err := r.Client.Get(ctx, req.NamespacedName, &eps); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	// Get the MCS service name from the label
	mcsSvcName := eps.Labels[labelMCSServiceName]
	if mcsSvcName == "" {
		return ctrl.Result{}, nil
	}

	// Compute the derived service name
	derivedName := common.DerivedName(types.NamespacedName{Name: mcsSvcName, Namespace: eps.Namespace})

	// Check if kubernetes.io/service-name already points to the derived service
	if eps.Labels[labelK8sSvcName] == derivedName {
		return ctrl.Result{}, nil
	}

	// Update the label
	if eps.Labels == nil {
		eps.Labels = make(map[string]string)
	}
	eps.Labels[labelK8sSvcName] = derivedName

	if err := r.Client.Update(ctx, &eps); err != nil {
		return ctrl.Result{}, err
	}

	logger.Info("updated EndpointSlice label", "name", eps.Name, "derived-service", derivedName)
	return ctrl.Result{}, nil
}

func (r *EndpointSliceLabelReconciler) SetupWithManager(mgr ctrl.Manager) error {
	// Only watch EndpointSlices with the MCS service-name label
	hasMCSLabel := predicate.NewPredicateFuncs(func(obj client.Object) bool {
		_, ok := obj.GetLabels()[labelMCSServiceName]
		return ok
	})

	return ctrl.NewControllerManagedBy(mgr).
		For(&discoveryv1.EndpointSlice{}).
		WithEventFilter(hasMCSLabel).
		Complete(r)
}

// Ensure ServiceImport type is registered — needed for ownerReference resolution.
var _ = &mcsv1alpha1.ServiceImport{}
