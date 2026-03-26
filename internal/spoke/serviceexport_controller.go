package spoke

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	mcsv1alpha1 "sigs.k8s.io/mcs-api/pkg/apis/v1alpha1"

	"github.com/anupamghosh/mcs-controller/api/v1alpha1"
)

const finalizerName = "mcs-controller.io/export-cleanup"

// ServiceExportReconciler watches local ServiceExports, validates them,
// and creates/updates ExportRecords on the hub cluster.
type ServiceExportReconciler struct {
	Client      client.Client
	HubClient   client.Client
	Scheme      *runtime.Scheme
	ClusterName string
}

func (r *ServiceExportReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx).WithValues("cluster", r.ClusterName)

	var se mcsv1alpha1.ServiceExport
	if err := r.Client.Get(ctx, req.NamespacedName, &se); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	// Handle deletion
	if !se.DeletionTimestamp.IsZero() {
		if controllerutil.ContainsFinalizer(&se, finalizerName) {
			// Delete ExportRecord from hub
			if err := r.deleteExportRecord(ctx, req.NamespacedName); err != nil {
				logger.Error(err, "failed to delete ExportRecord from hub")
				return ctrl.Result{}, err
			}
			// Remove finalizer
			controllerutil.RemoveFinalizer(&se, finalizerName)
			if err := r.Client.Update(ctx, &se); err != nil {
				return ctrl.Result{}, err
			}
		}
		return ctrl.Result{}, nil
	}

	// Add finalizer if missing
	if !controllerutil.ContainsFinalizer(&se, finalizerName) {
		controllerutil.AddFinalizer(&se, finalizerName)
		if err := r.Client.Update(ctx, &se); err != nil {
			return ctrl.Result{}, err
		}
	}

	// Validate: get the local Service
	var svc corev1.Service
	if err := r.Client.Get(ctx, req.NamespacedName, &svc); err != nil {
		if apierrors.IsNotFound(err) {
			// Service doesn't exist
			r.setValidCondition(ctx, &se, metav1.ConditionFalse,
				mcsv1alpha1.ServiceExportReasonNoService, "Service not found")
			_ = r.deleteExportRecord(ctx, req.NamespacedName)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	// Reject ExternalName services
	if svc.Spec.Type == corev1.ServiceTypeExternalName {
		r.setValidCondition(ctx, &se, metav1.ConditionFalse,
			mcsv1alpha1.ServiceExportReasonInvalidServiceType, "ExternalName services cannot be exported")
		_ = r.deleteExportRecord(ctx, req.NamespacedName)
		return ctrl.Result{}, nil
	}

	// Valid — set condition
	r.setValidCondition(ctx, &se, metav1.ConditionTrue,
		mcsv1alpha1.ServiceExportReasonValid, "Service is valid for export")

	// Build and apply ExportRecord on hub
	record := r.buildExportRecord(&se, &svc)
	if err := r.applyExportRecord(ctx, record); err != nil {
		logger.Error(err, "failed to apply ExportRecord to hub")
		return ctrl.Result{}, err
	}

	logger.Info("exported service", "service", req.NamespacedName)
	return ctrl.Result{}, nil
}

func (r *ServiceExportReconciler) buildExportRecord(se *mcsv1alpha1.ServiceExport, svc *corev1.Service) *v1alpha1.ExportRecord {
	ports := make([]mcsv1alpha1.ServicePort, 0, len(svc.Spec.Ports))
	for _, p := range svc.Spec.Ports {
		ports = append(ports, mcsv1alpha1.ServicePort{
			Name:        p.Name,
			Protocol:    p.Protocol,
			Port:        p.Port,
			AppProtocol: p.AppProtocol,
		})
	}

	record := &v1alpha1.ExportRecord{
		ObjectMeta: metav1.ObjectMeta{
			Name:      exportRecordName(r.ClusterName, se.Namespace, se.Name),
			Namespace: se.Namespace,
			Labels: map[string]string{
				"mcs-controller.io/service-name":      se.Name,
				"mcs-controller.io/service-namespace": se.Namespace,
				"mcs-controller.io/cluster-name":      r.ClusterName,
			},
		},
		Spec: v1alpha1.ExportRecordSpec{
			ClusterName:                    r.ClusterName,
			ServiceNamespace:               se.Namespace,
			ServiceName:                    se.Name,
			ServiceExportCreationTimestamp: se.CreationTimestamp,
			IsHeadless:                     svc.Spec.ClusterIP == "None",
			Ports:                          ports,
			SessionAffinity:                svc.Spec.SessionAffinity,
		},
	}

	if svc.Spec.SessionAffinityConfig != nil {
		record.Spec.SessionAffinityConfig = svc.Spec.SessionAffinityConfig.DeepCopy()
	}
	if svc.Spec.InternalTrafficPolicy != nil {
		itp := *svc.Spec.InternalTrafficPolicy
		record.Spec.InternalTrafficPolicy = &itp
	}
	if svc.Spec.TrafficDistribution != nil {
		td := *svc.Spec.TrafficDistribution
		record.Spec.TrafficDistribution = &td
	}

	// Exported labels/annotations from ServiceExport spec
	if len(se.Spec.ExportedLabels) > 0 {
		record.Spec.ExportedLabels = make(map[string]string)
		for k, v := range se.Spec.ExportedLabels {
			record.Spec.ExportedLabels[k] = v
		}
	}
	if len(se.Spec.ExportedAnnotations) > 0 {
		record.Spec.ExportedAnnotations = make(map[string]string)
		for k, v := range se.Spec.ExportedAnnotations {
			record.Spec.ExportedAnnotations[k] = v
		}
	}

	return record
}

func (r *ServiceExportReconciler) ensureHubNamespace(ctx context.Context, namespace string) error {
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: namespace,
		},
	}
	err := r.HubClient.Create(ctx, ns)
	if err != nil && !apierrors.IsAlreadyExists(err) {
		return err
	}
	return nil
}

func (r *ServiceExportReconciler) applyExportRecord(ctx context.Context, desired *v1alpha1.ExportRecord) error {
	// Ensure namespace exists on hub
	if err := r.ensureHubNamespace(ctx, desired.Namespace); err != nil {
		return fmt.Errorf("ensuring hub namespace: %w", err)
	}

	var existing v1alpha1.ExportRecord
	key := types.NamespacedName{Name: desired.Name, Namespace: desired.Namespace}

	err := r.HubClient.Get(ctx, key, &existing)
	if apierrors.IsNotFound(err) {
		return r.HubClient.Create(ctx, desired)
	}
	if err != nil {
		return err
	}

	existing.Spec = desired.Spec
	return r.HubClient.Update(ctx, &existing)
}

func (r *ServiceExportReconciler) deleteExportRecord(ctx context.Context, svcKey types.NamespacedName) error {
	record := &v1alpha1.ExportRecord{
		ObjectMeta: metav1.ObjectMeta{
			Name:      exportRecordName(r.ClusterName, svcKey.Namespace, svcKey.Name),
			Namespace: svcKey.Namespace,
		},
	}
	if err := r.HubClient.Delete(ctx, record); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return nil
}

func (r *ServiceExportReconciler) setValidCondition(ctx context.Context, se *mcsv1alpha1.ServiceExport, status metav1.ConditionStatus, reason mcsv1alpha1.ServiceExportConditionReason, msg string) {
	condition := mcsv1alpha1.NewServiceExportCondition(
		mcsv1alpha1.ServiceExportConditionValid, status, reason, msg)

	for i, c := range se.Status.Conditions {
		if c.Type == string(mcsv1alpha1.ServiceExportConditionValid) {
			se.Status.Conditions[i] = condition
			_ = r.Client.Status().Update(ctx, se)
			return
		}
	}
	se.Status.Conditions = append(se.Status.Conditions, condition)
	_ = r.Client.Status().Update(ctx, se)
}

func exportRecordName(clusterName, namespace, name string) string {
	return fmt.Sprintf("%s-%s-%s", clusterName, namespace, name)
}

func (r *ServiceExportReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&mcsv1alpha1.ServiceExport{}).
		// Also watch Services — if a Service changes, reconcile its ServiceExport
		Watches(&corev1.Service{}, handler.EnqueueRequestsFromMapFunc(
			func(ctx context.Context, obj client.Object) []reconcile.Request {
				// Check if a ServiceExport exists for this Service
				var se mcsv1alpha1.ServiceExport
				key := types.NamespacedName{Name: obj.GetName(), Namespace: obj.GetNamespace()}
				if err := mgr.GetClient().Get(ctx, key, &se); err != nil {
					return nil
				}
				return []reconcile.Request{{NamespacedName: key}}
			},
		)).
		Complete(r)
}
