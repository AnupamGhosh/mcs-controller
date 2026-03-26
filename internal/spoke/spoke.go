package spoke

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/clientcmd"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

type Options struct {
	ClusterName   string
	HubKubeconfig string
	MetricsAddr   string
	HealthAddr    string
	LeaderElect   bool
	Scheme        *runtime.Scheme
}

func Run(ctx context.Context, opts Options) error {
	log := ctrl.Log.WithName("spoke").WithValues("cluster", opts.ClusterName)

	// Create hub client
	hubCfg, err := clientcmd.BuildConfigFromFlags("", opts.HubKubeconfig)
	if err != nil {
		return fmt.Errorf("building hub kubeconfig: %w", err)
	}
	hubClient, err := client.New(hubCfg, client.Options{Scheme: opts.Scheme})
	if err != nil {
		return fmt.Errorf("creating hub client: %w", err)
	}

	// Create spoke manager (watches local cluster)
	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                 opts.Scheme,
		Metrics:                metricsserver.Options{BindAddress: opts.MetricsAddr},
		HealthProbeBindAddress: opts.HealthAddr,
		LeaderElection:         opts.LeaderElect,
		LeaderElectionID:       "mcs-controller-spoke-" + opts.ClusterName,
	})
	if err != nil {
		return fmt.Errorf("creating manager: %w", err)
	}

	// Setup ServiceExport controller
	if err := (&ServiceExportReconciler{
		Client:      mgr.GetClient(),
		HubClient:   hubClient,
		Scheme:      mgr.GetScheme(),
		ClusterName: opts.ClusterName,
	}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setting up serviceexport controller: %w", err)
	}

	// Setup EndpointSlice mirror (local → hub)
	if err := (&EndpointSliceMirrorReconciler{
		Client:      mgr.GetClient(),
		HubClient:   hubClient,
		Scheme:      mgr.GetScheme(),
		ClusterName: opts.ClusterName,
	}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setting up endpointslice mirror: %w", err)
	}

	// Setup ServiceImport controller
	if err := (&ServiceImportReconciler{
		Client: mgr.GetClient(),
		Scheme: mgr.GetScheme(),
	}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setting up serviceimport controller: %w", err)
	}

	// Setup EndpointSlice label controller
	if err := (&EndpointSliceLabelReconciler{
		Client: mgr.GetClient(),
		Scheme: mgr.GetScheme(),
	}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setting up endpointslice label controller: %w", err)
	}

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		return fmt.Errorf("setting up healthz: %w", err)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		return fmt.Errorf("setting up readyz: %w", err)
	}

	log.Info("starting spoke controller")
	return mgr.Start(ctx)
}
