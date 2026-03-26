package main

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	"github.com/anupamghosh/mcs-controller/internal/common"
	"github.com/anupamghosh/mcs-controller/internal/hub"
	"github.com/anupamghosh/mcs-controller/internal/spoke"
)

func main() {
	ctrl.SetLogger(zap.New())

	rootCmd := &cobra.Command{
		Use:   "mcs-controller",
		Short: "Multi-Cluster Services controller",
	}

	rootCmd.AddCommand(newHubCmd())
	rootCmd.AddCommand(newSpokeCmd())

	if err := rootCmd.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func newHubCmd() *cobra.Command {
	var (
		kubeconfigDir string
		metricsAddr   string
		healthAddr    string
		leaderElect   bool
	)

	cmd := &cobra.Command{
		Use:   "hub",
		Short: "Run the hub controller",
		RunE: func(cmd *cobra.Command, args []string) error {
			return hub.Run(cmd.Context(), hub.Options{
				KubeconfigDir: kubeconfigDir,
				MetricsAddr:   metricsAddr,
				HealthAddr:    healthAddr,
				LeaderElect:   leaderElect,
				Scheme:        common.NewScheme(),
			})
		},
	}

	cmd.Flags().StringVar(&kubeconfigDir, "kubeconfig-dir", "", "Directory containing spoke kubeconfig files (required)")
	cmd.Flags().StringVar(&metricsAddr, "metrics-addr", ":8080", "Metrics bind address")
	cmd.Flags().StringVar(&healthAddr, "health-addr", ":8081", "Health probe bind address")
	cmd.Flags().BoolVar(&leaderElect, "leader-elect", false, "Enable leader election")
	_ = cmd.MarkFlagRequired("kubeconfig-dir")

	return cmd
}

func newSpokeCmd() *cobra.Command {
	var (
		clusterName   string
		hubKubeconfig string
		metricsAddr   string
		healthAddr    string
		leaderElect   bool
	)

	cmd := &cobra.Command{
		Use:   "spoke",
		Short: "Run the spoke controller",
		RunE: func(cmd *cobra.Command, args []string) error {
			return spoke.Run(cmd.Context(), spoke.Options{
				ClusterName:   clusterName,
				HubKubeconfig: hubKubeconfig,
				MetricsAddr:   metricsAddr,
				HealthAddr:    healthAddr,
				LeaderElect:   leaderElect,
				Scheme:        common.NewScheme(),
			})
		},
	}

	cmd.Flags().StringVar(&clusterName, "cluster-name", "", "Logical name of this spoke cluster (required)")
	cmd.Flags().StringVar(&hubKubeconfig, "hub-kubeconfig", "", "Path to hub cluster kubeconfig (required)")
	cmd.Flags().StringVar(&metricsAddr, "metrics-addr", ":8080", "Metrics bind address")
	cmd.Flags().StringVar(&healthAddr, "health-addr", ":8081", "Health probe bind address")
	cmd.Flags().BoolVar(&leaderElect, "leader-elect", false, "Enable leader election")
	_ = cmd.MarkFlagRequired("cluster-name")
	_ = cmd.MarkFlagRequired("hub-kubeconfig")

	return cmd
}
