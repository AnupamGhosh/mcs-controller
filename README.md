# mcs-controller

A Kubernetes Multi-Cluster Services (MCS) controller implementing [KEP-1645](https://github.com/kubernetes/enhancements/blob/master/keps/sig-multicluster/1645-multi-cluster-services-api/README.md) using a hub-and-spoke architecture.

## KEP-1645: Multi-Cluster Services API

This project is an implementation of the [Multi-Cluster Services API](https://github.com/kubernetes/enhancements/blob/master/keps/sig-multicluster/1645-multi-cluster-services-api/README.md) (KEP-1645), which defines a standard way to export and import Services across multiple Kubernetes clusters.

The KEP introduces two CRDs:

- **ServiceExport** — created in a cluster to indicate that a Service should be accessible from other clusters in the ClusterSet.
- **ServiceImport** — automatically created by the MCS controller on all clusters to represent an imported multi-cluster service.

When a Service is exported via ServiceExport, the controller makes it available across the ClusterSet by creating a ServiceImport on every cluster. Consumers access the multi-cluster service through the ServiceImport's ClusterSet IP or via DNS at `<service>.<namespace>.svc.clusterset.local`.

The full specification covers service type handling (ClusterSetIP vs Headless), conflict resolution when multiple clusters export the same service, EndpointSlice propagation, and derived Service creation for kube-proxy integration.

## Architecture

```mermaid
graph TB
    subgraph Hub Cluster
        ER[ExportRecord CRDs<br/><i>spoke → hub</i>]
        EPS_HUB[EndpointSlice CRDs<br/><i>spoke → hub, labeled by cluster</i>]
        HC[Hub Controller<br/>Aggregates exports<br/>Resolves conflicts<br/>Pushes ServiceImport<br/>Pushes EndpointSlices]
        ER --> HC
        EPS_HUB --> HC
        NOTE[All watches are local<br/>to the hub cluster]
    end

    subgraph Spoke A
        SE_A[ServiceExport Controller<br/>Validates locally<br/>Creates ExportRecord on hub]
        EM_A[EndpointSlice Mirrorer<br/>Mirrors to hub cluster]
        SI_A[ServiceImport Controller<br/>Creates derived Service]
    end

    subgraph Spoke B
        SE_B[ServiceExport Controller<br/>Validates locally<br/>Creates ExportRecord on hub]
        EM_B[EndpointSlice Mirrorer<br/>Mirrors to hub cluster]
        SI_B[ServiceImport Controller<br/>Creates derived Service]
    end

    SE_A -- ExportRecord --> ER
    SE_B -- ExportRecord --> ER
    EM_A -- EndpointSlice --> EPS_HUB
    EM_B -- EndpointSlice --> EPS_HUB
    HC -- ServiceImport + EndpointSlice --> SI_A
    HC -- ServiceImport + EndpointSlice --> SI_B
```

**Key design decisions:**

- **Single binary** with `hub` and `spoke` subcommands
- **Hub has zero remote watches** — only watches its own local ExportRecords and EndpointSlices, then writes to spokes
- **Spokes do local validation** — ServiceExport validation reads the local Service, reducing cross-cluster API load
- **ExportRecord CRD** — spokes report validated export state to the hub via this internal CRD
- **Spoke-side EndpointSlice mirroring** — spokes mirror local EndpointSlices to the hub, preserving EndpointSlice sharding
- **Conflict resolution** — oldest ServiceExport wins (by creation timestamp), with cluster name as tie-breaker

## Data Flow

```mermaid
sequenceDiagram
    participant S as Spoke
    participant H as Hub
    participant AS as All Spokes

    S->>S: Validate ServiceExport against local Service
    S->>H: Create ExportRecord
    S->>H: Mirror EndpointSlices for exported Service
    H->>H: Watch ExportRecords, resolve conflicts
    H->>AS: Push ServiceImport to all spokes
    H->>AS: Push EndpointSlices with MCS labels
    AS->>AS: Create derived Service from ServiceImport
    AS->>AS: Relabel EndpointSlices for kube-proxy
```

## Project Structure

```
mcs-controller/
├── cmd/mcs-controller/main.go          # CLI with hub/spoke subcommands
├── api/v1alpha1/                       # ExportRecord CRD types
├── internal/
│   ├── common/                         # Shared scheme and derived name helper
│   ├── hub/
│   │   ├── hub.go                      # Hub entry point
│   │   ├── manager.go                  # SpokeManager: loads spoke kubeconfigs
│   │   ├── exportrecord_controller.go  # Aggregates exports, resolves conflicts
│   │   ├── endpointslice_controller.go # Pushes EndpointSlices to spokes
│   │   └── conflict.go                # Conflict resolution logic
│   └── spoke/
│       ├── spoke.go                    # Spoke entry point
│       ├── serviceexport_controller.go # Validates, creates ExportRecord on hub
│       ├── endpointslice_mirror.go     # Mirrors EndpointSlices to hub
│       ├── serviceimport_controller.go # Creates derived Service
│       └── endpointslice_controller.go # Relabels EndpointSlices for kube-proxy
└── config/crd/exportrecord.yaml        # ExportRecord CRD manifest
```

## Prerequisites

- Go 1.23+
- [kind](https://kind.sigs.k8s.io/) (for local testing)
- kubectl
- [MCS API CRDs](https://github.com/kubernetes-sigs/mcs-api) installed on all clusters

## Build

```bash
make build
```

## Usage

### Hub

The hub controller watches ExportRecords and EndpointSlices on its local cluster and pushes ServiceImports and EndpointSlices to all spoke clusters.

```bash
mcs-controller hub \
  --kubeconfig-dir=/path/to/spoke-kubeconfigs \
  --metrics-addr=:8080 \
  --health-addr=:8081
```

The `--kubeconfig-dir` directory should contain one `*.kubeconfig` file per spoke cluster. The spoke name is derived from the filename (e.g., `spoke-a.kubeconfig` → `spoke-a`).

### Spoke

The spoke controller runs on each member cluster. It validates ServiceExports, mirrors EndpointSlices to the hub, and creates derived Services from ServiceImports.

```bash
mcs-controller spoke \
  --cluster-name=spoke-a \
  --hub-kubeconfig=/path/to/hub.kubeconfig \
  --metrics-addr=:8080 \
  --health-addr=:8081
```

## Local Testing with kind

```bash
# Create clusters
kind create cluster --name hub
kind create cluster --name spoke-a
kind create cluster --name spoke-b

# Install MCS CRDs on all clusters
for ctx in kind-hub kind-spoke-a kind-spoke-b; do
  kubectl --context $ctx apply -f ../mcs-api/config/crd/
done

# Install ExportRecord CRD on hub
kubectl --context kind-hub apply -f config/crd/exportrecord.yaml

# Extract kubeconfigs
mkdir -p /tmp/mcs-test/spoke-kubeconfigs
kind get kubeconfig --name hub 2>/dev/null > /tmp/mcs-test/hub.kubeconfig
kind get kubeconfig --name spoke-a 2>/dev/null > /tmp/mcs-test/spoke-kubeconfigs/spoke-a.kubeconfig
kind get kubeconfig --name spoke-b 2>/dev/null > /tmp/mcs-test/spoke-kubeconfigs/spoke-b.kubeconfig

# Start controllers
KUBECONFIG=/tmp/mcs-test/hub.kubeconfig \
  ./bin/mcs-controller hub --kubeconfig-dir=/tmp/mcs-test/spoke-kubeconfigs &

KUBECONFIG=/tmp/mcs-test/spoke-kubeconfigs/spoke-a.kubeconfig \
  ./bin/mcs-controller spoke --cluster-name=spoke-a \
  --hub-kubeconfig=/tmp/mcs-test/hub.kubeconfig &

KUBECONFIG=/tmp/mcs-test/spoke-kubeconfigs/spoke-b.kubeconfig \
  ./bin/mcs-controller spoke --cluster-name=spoke-b \
  --hub-kubeconfig=/tmp/mcs-test/hub.kubeconfig &
```

## Conformance

This controller passes all 14 Required conformance tests from [mcs-api/conformance](https://github.com/kubernetes-sigs/mcs-api/tree/master/conformance).

```bash
cd ../mcs-api/conformance
go test . -contexts=kind-spoke-a,kind-spoke-b -ginkgo.label-filter="Required" -count=1
```

## Conflict Resolution

When multiple clusters export the same Service, the controller resolves conflicts using:

- **Oldest wins** — the ServiceExport with the earliest creation timestamp takes precedence
- **Alphabetical tie-break** — if timestamps are equal, the cluster name breaks the tie
- **Port union** — the ServiceImport exposes the union of all clusters' ports; for same-named ports with different values, the winner's definition is used
- **Conflict condition** — `Conflict=True` is set on all clusters' ServiceExports when any property differs (ports, type, session affinity, traffic policy, labels, annotations)
