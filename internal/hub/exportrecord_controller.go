package hub

import (
	"context"
	"fmt"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	mcsv1alpha1 "sigs.k8s.io/mcs-api/pkg/apis/v1alpha1"

	"github.com/anupamghosh/mcs-controller/api/v1alpha1"
)

// ExportRecordReconciler watches ExportRecords on the hub and reconciles
// ServiceImports across all spokes.
type ExportRecordReconciler struct {
	Client   client.Client
	Scheme   *runtime.Scheme
	SpokeMgr *SpokeManager
	// vipAllocator would go here for ClusterSetIP allocation.
	// For now, we use a deterministic IP based on namespace/name.
}

func (r *ExportRecordReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	// Fetch the triggering ExportRecord to get service coordinates
	var record v1alpha1.ExportRecord
	if err := r.Client.Get(ctx, req.NamespacedName, &record); err != nil {
		if apierrors.IsNotFound(err) {
			// Record was deleted — reconcile all services in this namespace
			logger.Info("ExportRecord deleted, reconciling namespace", "namespace", req.Namespace)
			return ctrl.Result{}, r.reconcileNamespace(ctx, req.Namespace)
		}
		return ctrl.Result{}, err
	}

	return r.reconcileService(ctx, record.Spec.ServiceNamespace, record.Spec.ServiceName)
}

func (r *ExportRecordReconciler) reconcileService(ctx context.Context, svcNamespace, svcName string) (ctrl.Result, error) {
	logger := log.FromContext(ctx).WithValues("service", svcNamespace+"/"+svcName)

	// Gather all ExportRecords for this service
	records, err := r.listRecordsForService(ctx, svcNamespace, svcName)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("listing export records: %w", err)
	}

	if len(records) == 0 {
		// All exports removed — delete ServiceImport from all spokes
		logger.Info("no export records remain, deleting ServiceImport from all spokes")
		return ctrl.Result{}, r.deleteServiceImportFromAllSpokes(ctx, svcNamespace, svcName)
	}

	// Resolve conflicts
	result := ResolveConflicts(records)
	winner := result.Winner

	// Build ServiceImport
	si := r.buildServiceImport(svcNamespace, svcName, winner, records, result)

	// Push ServiceImport to all spokes
	for _, spokeName := range r.SpokeMgr.ListSpokes() {
		spokeClient, ok := r.SpokeMgr.GetClient(spokeName)
		if !ok {
			continue
		}
		if err := r.applyServiceImport(ctx, spokeClient, si); err != nil {
			logger.Error(err, "failed to apply ServiceImport to spoke", "spoke", spokeName)
			// Continue to other spokes
		}
	}

	// Set conditions on ServiceExports
	if err := r.updateServiceExportConditions(ctx, records, result); err != nil {
		logger.Error(err, "failed to update ServiceExport conditions")
	}

	return ctrl.Result{}, nil
}

// reconcileNamespace handles the case where an ExportRecord was deleted and we
// don't know which service it belonged to. We list remaining records in the
// namespace and also check for orphaned ServiceImports that no longer have records.
func (r *ExportRecordReconciler) reconcileNamespace(ctx context.Context, namespace string) error {
	logger := log.FromContext(ctx).WithValues("namespace", namespace)

	// List all remaining ExportRecords in this namespace
	var list v1alpha1.ExportRecordList
	if err := r.Client.List(ctx, &list, client.InNamespace(namespace)); err != nil {
		return fmt.Errorf("listing export records in namespace: %w", err)
	}

	// Build set of service names that still have records
	activeServices := make(map[string]bool)
	for i := range list.Items {
		activeServices[list.Items[i].Spec.ServiceName] = true
	}

	// Reconcile each active service (update ServiceImport)
	for svcName := range activeServices {
		if _, err := r.reconcileService(ctx, namespace, svcName); err != nil {
			logger.Error(err, "failed to reconcile service", "service", svcName)
		}
	}

	// Check for orphaned ServiceImports on spokes — ServiceImports whose service
	// no longer has any ExportRecords. We check each spoke for ServiceImports in
	// this namespace and delete ones not in activeServices.
	for _, spokeName := range r.SpokeMgr.ListSpokes() {
		spokeClient, ok := r.SpokeMgr.GetClient(spokeName)
		if !ok {
			continue
		}

		var siList mcsv1alpha1.ServiceImportList
		if err := spokeClient.List(ctx, &siList, client.InNamespace(namespace)); err != nil {
			logger.Error(err, "failed to list ServiceImports on spoke", "spoke", spokeName)
			continue
		}

		for i := range siList.Items {
			si := &siList.Items[i]
			if !activeServices[si.Name] {
				logger.Info("deleting orphaned ServiceImport", "spoke", spokeName, "serviceImport", si.Name)
				if err := spokeClient.Delete(ctx, si); err != nil && !apierrors.IsNotFound(err) {
					logger.Error(err, "failed to delete orphaned ServiceImport", "spoke", spokeName, "serviceImport", si.Name)
				}
			}
		}
	}

	return nil
}

func (r *ExportRecordReconciler) listRecordsForService(ctx context.Context, namespace, name string) ([]*v1alpha1.ExportRecord, error) {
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

func (r *ExportRecordReconciler) buildServiceImport(
	namespace, name string,
	winner *v1alpha1.ExportRecord,
	all []*v1alpha1.ExportRecord,
	conflict *ConflictResult,
) *mcsv1alpha1.ServiceImport {
	si := &mcsv1alpha1.ServiceImport{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
		},
		Spec: mcsv1alpha1.ServiceImportSpec{
			Ports:           MergePorts(winner, all),
			SessionAffinity: winner.Spec.SessionAffinity,
		},
	}

	// Set type
	if winner.Spec.IsHeadless {
		si.Spec.Type = mcsv1alpha1.Headless
	} else {
		si.Spec.Type = mcsv1alpha1.ClusterSetIP
		// Allocate a deterministic VIP for ClusterSetIP
		si.Spec.IPs = []string{allocateVIP(namespace, name)}
	}

	// Optional fields from winner
	if winner.Spec.SessionAffinityConfig != nil {
		si.Spec.SessionAffinityConfig = winner.Spec.SessionAffinityConfig.DeepCopy()
	}
	if winner.Spec.InternalTrafficPolicy != nil {
		itp := *winner.Spec.InternalTrafficPolicy
		si.Spec.InternalTrafficPolicy = &itp
	}
	if winner.Spec.TrafficDistribution != nil {
		td := *winner.Spec.TrafficDistribution
		si.Spec.TrafficDistribution = &td
	}

	// Exported labels/annotations from winner
	if len(winner.Spec.ExportedLabels) > 0 {
		si.Labels = make(map[string]string)
		for k, v := range winner.Spec.ExportedLabels {
			si.Labels[k] = v
		}
	}
	if len(winner.Spec.ExportedAnnotations) > 0 {
		if si.Annotations == nil {
			si.Annotations = make(map[string]string)
		}
		for k, v := range winner.Spec.ExportedAnnotations {
			si.Annotations[k] = v
		}
	}

	// Status.Clusters
	si.Status.Clusters = make([]mcsv1alpha1.ClusterStatus, 0, len(all))
	for _, rec := range all {
		si.Status.Clusters = append(si.Status.Clusters, mcsv1alpha1.ClusterStatus{
			Cluster: rec.Spec.ClusterName,
		})
	}

	return si
}

// allocateVIP generates a deterministic IP from namespace/name.
// In production, this would use an IP allocator.
func allocateVIP(namespace, name string) string {
	key := namespace + "/" + name
	hash := 0
	for _, c := range key {
		hash = hash*31 + int(c)
	}
	if hash < 0 {
		hash = -hash
	}
	// Use 10.96.x.x range (typical service CIDR)
	return fmt.Sprintf("10.96.%d.%d", (hash/256)%256, hash%256)
}

func (r *ExportRecordReconciler) applyServiceImport(ctx context.Context, spokeClient client.Client, desired *mcsv1alpha1.ServiceImport) error {
	var existing mcsv1alpha1.ServiceImport
	key := types.NamespacedName{Name: desired.Name, Namespace: desired.Namespace}

	err := spokeClient.Get(ctx, key, &existing)
	if apierrors.IsNotFound(err) {
		toCreate := desired.DeepCopy()
		return spokeClient.Create(ctx, toCreate)
	}
	if err != nil {
		return err
	}

	// Update existing
	existing.Spec = desired.Spec
	existing.Status = desired.Status
	// Merge labels — preserve existing labels, overlay exported labels
	if existing.Labels == nil {
		existing.Labels = make(map[string]string)
	}
	for k, v := range desired.Labels {
		existing.Labels[k] = v
	}
	if existing.Annotations == nil {
		existing.Annotations = make(map[string]string)
	}
	for k, v := range desired.Annotations {
		existing.Annotations[k] = v
	}

	return spokeClient.Update(ctx, &existing)
}

func (r *ExportRecordReconciler) deleteServiceImportFromAllSpokes(ctx context.Context, namespace, name string) error {
	var errs []string
	for _, spokeName := range r.SpokeMgr.ListSpokes() {
		spokeClient, ok := r.SpokeMgr.GetClient(spokeName)
		if !ok {
			continue
		}
		si := &mcsv1alpha1.ServiceImport{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: namespace,
			},
		}
		if err := spokeClient.Delete(ctx, si); err != nil && !apierrors.IsNotFound(err) {
			errs = append(errs, fmt.Sprintf("spoke %s: %v", spokeName, err))
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("errors deleting ServiceImport: %s", strings.Join(errs, "; "))
	}
	return nil
}

func (r *ExportRecordReconciler) updateServiceExportConditions(ctx context.Context, records []*v1alpha1.ExportRecord, result *ConflictResult) error {
	hasConflict := len(result.Reasons) > 0

	for _, rec := range records {
		spokeClient, ok := r.SpokeMgr.GetClient(rec.Spec.ClusterName)
		if !ok {
			continue
		}

		// Fetch the ServiceExport on the spoke
		var se mcsv1alpha1.ServiceExport
		key := types.NamespacedName{Name: rec.Spec.ServiceName, Namespace: rec.Spec.ServiceNamespace}
		if err := spokeClient.Get(ctx, key, &se); err != nil {
			if !apierrors.IsNotFound(err) {
				return fmt.Errorf("getting ServiceExport on spoke %s: %w", rec.Spec.ClusterName, err)
			}
			continue
		}

		// Set Ready condition
		setCondition(&se.Status.Conditions, metav1.Condition{
			Type:               string(mcsv1alpha1.ServiceExportConditionReady),
			Status:             metav1.ConditionTrue,
			Reason:             string(mcsv1alpha1.ServiceExportReasonExported),
			Message:            "Service has been exported to all clusters",
			LastTransitionTime: metav1.Now(),
		})

		// Set Conflict condition
		if hasConflict {
			reasonStrs := make([]string, 0, len(result.Reasons))
			for _, reason := range result.Reasons {
				reasonStrs = append(reasonStrs, string(reason))
			}
			combinedReason := strings.Join(reasonStrs, ",")
			msg := fmt.Sprintf("Conflict detected. Using values from oldest export in %q.", result.Winner.Spec.ClusterName)

			setCondition(&se.Status.Conditions, metav1.Condition{
				Type:               string(mcsv1alpha1.ServiceExportConditionConflict),
				Status:             metav1.ConditionTrue,
				Reason:             combinedReason,
				Message:            msg,
				LastTransitionTime: metav1.Now(),
			})
		} else {
			setCondition(&se.Status.Conditions, metav1.Condition{
				Type:               string(mcsv1alpha1.ServiceExportConditionConflict),
				Status:             metav1.ConditionFalse,
				Reason:             string(mcsv1alpha1.ServiceExportReasonNoConflicts),
				Message:            "No conflicts detected",
				LastTransitionTime: metav1.Now(),
			})
		}

		// Update via status subresource
		if err := spokeClient.Status().Update(ctx, &se); err != nil {
			return fmt.Errorf("updating ServiceExport status on spoke %s: %w", rec.Spec.ClusterName, err)
		}
	}

	return nil
}

// setCondition sets a condition on the list, replacing any existing condition of the same type.
func setCondition(conditions *[]metav1.Condition, condition metav1.Condition) {
	for i, c := range *conditions {
		if c.Type == condition.Type {
			(*conditions)[i] = condition
			return
		}
	}
	*conditions = append(*conditions, condition)
}

func (r *ExportRecordReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.ExportRecord{}).
		Complete(r)
}
