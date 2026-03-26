package hub

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// SpokeConnection holds a client for a spoke cluster.
type SpokeConnection struct {
	Name   string
	Client client.Client
}

// SpokeManager manages connections to spoke clusters.
type SpokeManager struct {
	spokes map[string]*SpokeConnection
	scheme *runtime.Scheme
}

// NewSpokeManager loads kubeconfigs from a directory and creates clients.
func NewSpokeManager(dir string, scheme *runtime.Scheme) (*SpokeManager, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("reading kubeconfig dir %s: %w", dir, err)
	}

	mgr := &SpokeManager{
		spokes: make(map[string]*SpokeConnection),
		scheme: scheme,
	}

	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".kubeconfig") {
			continue
		}

		name := strings.TrimSuffix(entry.Name(), ".kubeconfig")
		path := filepath.Join(dir, entry.Name())

		cfg, err := clientcmd.BuildConfigFromFlags("", path)
		if err != nil {
			return nil, fmt.Errorf("building config for spoke %s: %w", name, err)
		}

		c, err := client.New(cfg, client.Options{Scheme: scheme})
		if err != nil {
			return nil, fmt.Errorf("creating client for spoke %s: %w", name, err)
		}

		mgr.spokes[name] = &SpokeConnection{
			Name:   name,
			Client: c,
		}
	}

	if len(mgr.spokes) == 0 {
		return nil, fmt.Errorf("no *.kubeconfig files found in %s", dir)
	}

	return mgr, nil
}

// GetClient returns the client for a named spoke.
func (m *SpokeManager) GetClient(name string) (client.Client, bool) {
	conn, ok := m.spokes[name]
	if !ok {
		return nil, false
	}
	return conn.Client, true
}

// ListSpokes returns all spoke names.
func (m *SpokeManager) ListSpokes() []string {
	names := make([]string, 0, len(m.spokes))
	for name := range m.spokes {
		names = append(names, name)
	}
	return names
}

// Start is a no-op for now — clients don't need cache startup.
// If we switch to cached clients in the future, start caches here.
func (m *SpokeManager) Start(ctx context.Context) {
	// No-op: using direct clients (no informer cache) for spoke writes.
}
