# CLAUDE.md

## Project Overview

MCS controller implementing KEP-1645 (Multi-Cluster Services API) with a hub-and-spoke architecture. Single Go binary with `hub` and `spoke` subcommands.

## Build & Test

```bash
make build          # Build binary to bin/mcs-controller
make test           # Run unit tests
make clean          # Remove bin/
```

## Dependencies

- `sigs.k8s.io/mcs-api` — local replace directive pointing to `../mcs-api` (must be checked out alongside this repo)
- `sigs.k8s.io/controller-runtime` v0.19.4
- `k8s.io/api` v0.32.5, `k8s.io/client-go` v0.32.5

## Code Layout

- `cmd/mcs-controller/main.go` — CLI entry point (cobra), hub and spoke subcommands
- `api/v1alpha1/` — ExportRecord CRD types (internal CRD for spoke→hub communication)
- `internal/hub/` — Hub controllers (ExportRecord aggregation, conflict resolution, ServiceImport + EndpointSlice push to spokes)
- `internal/spoke/` — Spoke controllers (ServiceExport validation, EndpointSlice mirroring to hub, derived Service creation)
- `internal/common/` — Shared scheme registration and derived service name helper
- `config/crd/` — ExportRecord CRD manifest (installed on hub cluster only)

## Architecture Rules

- Hub has **zero remote watches** — only watches local ExportRecords and EndpointSlices, writes to spokes
- Spokes validate ServiceExport **locally** and report to hub via ExportRecord CRD
- Spokes mirror EndpointSlices to hub; hub pushes them to all spokes
- Conflict resolution: oldest ServiceExport wins, alphabetical cluster name tie-break

## Conformance Testing

Requires 3 kind clusters (hub, spoke-a, spoke-b) with MCS CRDs installed. Run from `../mcs-api/conformance/`:

```bash
go test . -contexts=kind-spoke-a,kind-spoke-b -ginkgo.label-filter="Required" -count=1
```

All 14 Required conformance tests pass.

## Conventions

- No Co-Authored-By lines in commits
- Controller names must be unique per manager — if two controllers watch the same GVK, use `.Named()` to disambiguate
- When creating the same object on multiple spokes, always `DeepCopy()` before `Create()` to avoid resourceVersion contamination
- Spoke must ensure the target namespace exists on the hub before writing ExportRecords
