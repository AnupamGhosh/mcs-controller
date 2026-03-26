package hub

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
)

type Options struct {
	KubeconfigDir string
	MetricsAddr   string
	HealthAddr    string
	LeaderElect   bool
	Scheme        *runtime.Scheme
}

func Run(ctx context.Context, opts Options) error {
	log := ctrl.Log.WithName("hub")

	// Load spoke connections from kubeconfig directory
	spokeMgr, err := NewSpokeManager(opts.KubeconfigDir, opts.Scheme)
	if err != nil {
		return fmt.Errorf("loading spoke kubeconfigs: %w", err)
	}
	log.Info("loaded spoke connections", "count", len(spokeMgr.ListSpokes()), "spokes", spokeMgr.ListSpokes())

	// Create hub manager (watches local ExportRecords and EndpointSlices)
	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                 opts.Scheme,
		Metrics:                metricsOptions(opts.MetricsAddr),
		HealthProbeBindAddress: opts.HealthAddr,
		LeaderElection:         opts.LeaderElect,
		LeaderElectionID:       "mcs-controller-hub",
	})
	if err != nil {
		return fmt.Errorf("creating manager: %w", err)
	}

	// Setup ExportRecord controller
	if err := (&ExportRecordReconciler{
		Client:     mgr.GetClient(),
		Scheme:     mgr.GetScheme(),
		SpokeMgr:   spokeMgr,
	}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setting up exportrecord controller: %w", err)
	}

	// Setup EndpointSlice controller (watches hub-local mirrored slices, pushes to spokes)
	if err := (&EndpointSliceReconciler{
		Client:   mgr.GetClient(),
		Scheme:   mgr.GetScheme(),
		SpokeMgr: spokeMgr,
	}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setting up endpointslice controller: %w", err)
	}

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		return fmt.Errorf("setting up healthz: %w", err)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		return fmt.Errorf("setting up readyz: %w", err)
	}

	// Start spoke caches
	spokeMgr.Start(ctx)

	log.Info("starting hub controller")
	return mgr.Start(ctx)
}
