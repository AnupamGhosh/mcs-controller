package spoke

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	mcsv1alpha1 "sigs.k8s.io/mcs-api/pkg/apis/v1alpha1"

	"github.com/anupamghosh/mcs-controller/internal/common"
)

// ServiceImportReconciler watches ServiceImports and creates derived Services.
type ServiceImportReconciler struct {
	Client client.Client
	Scheme *runtime.Scheme
}

func (r *ServiceImportReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	var si mcsv1alpha1.ServiceImport
	if err := r.Client.Get(ctx, req.NamespacedName, &si); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	// Skip headless imports — they don't need a derived service
	if si.Spec.Type == mcsv1alpha1.Headless {
		return ctrl.Result{}, nil
	}

	// Skip if being deleted
	if !si.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	derivedName := common.DerivedName(types.NamespacedName{Name: si.Name, Namespace: si.Namespace})

	// Set derived-service annotation on ServiceImport
	if si.Annotations == nil {
		si.Annotations = make(map[string]string)
	}
	if si.Annotations[common.DerivedServiceAnnotation] != derivedName {
		si.Annotations[common.DerivedServiceAnnotation] = derivedName
		if err := r.Client.Update(ctx, &si); err != nil {
			return ctrl.Result{}, err
		}
	}

	// Build the derived Service
	ports := make([]corev1.ServicePort, 0, len(si.Spec.Ports))
	for _, p := range si.Spec.Ports {
		ports = append(ports, corev1.ServicePort{
			Name:        p.Name,
			Protocol:    p.Protocol,
			Port:        p.Port,
			AppProtocol: p.AppProtocol,
		})
	}

	desired := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      derivedName,
			Namespace: si.Namespace,
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion: mcsv1alpha1.GroupVersion.String(),
					Kind:       "ServiceImport",
					Name:       si.Name,
					UID:        si.UID,
				},
			},
		},
		Spec: corev1.ServiceSpec{
			Type:  corev1.ServiceTypeClusterIP,
			Ports: ports,
		},
	}

	// Create or update derived Service
	var existing corev1.Service
	err := r.Client.Get(ctx, types.NamespacedName{Name: derivedName, Namespace: si.Namespace}, &existing)
	if apierrors.IsNotFound(err) {
		if err := r.Client.Create(ctx, desired); err != nil {
			return ctrl.Result{}, err
		}
		logger.Info("created derived service", "name", derivedName)
	} else if err != nil {
		return ctrl.Result{}, err
	} else {
		existing.Spec.Ports = desired.Spec.Ports
		existing.OwnerReferences = desired.OwnerReferences
		if err := r.Client.Update(ctx, &existing); err != nil {
			return ctrl.Result{}, err
		}
	}

	return ctrl.Result{}, nil
}

func (r *ServiceImportReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&mcsv1alpha1.ServiceImport{}).
		Complete(r)
}
