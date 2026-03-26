package hub

import (
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

func metricsOptions(addr string) metricsserver.Options {
	return metricsserver.Options{BindAddress: addr}
}
