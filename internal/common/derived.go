package common

import (
	"crypto/sha256"
	"encoding/base32"
	"strings"

	"k8s.io/apimachinery/pkg/types"
)

// DerivedServiceAnnotation is set on a ServiceImport to reference the
// derived Service that represents the imported service for kube-proxy.
const DerivedServiceAnnotation = "multicluster.kubernetes.io/derived-service"

// DerivedName computes a deterministic derived service name from a namespaced name.
// Uses the same SHA256+base32 logic as mcs-api/controllers/common.go.
func DerivedName(name types.NamespacedName) string {
	hash := sha256.New()
	hash.Write([]byte(name.String()))
	return "derived-" + strings.ToLower(base32.HexEncoding.WithPadding(base32.NoPadding).EncodeToString(hash.Sum(nil)))[:10]
}
