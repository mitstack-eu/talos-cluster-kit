package nodeconfig

import (
	"bytes"
	stdx509 "crypto/x509"
	"encoding/base64"
	"fmt"
	"net/netip"
	"time"

	"github.com/siderolabs/crypto/x509"
	"github.com/siderolabs/talos/pkg/machinery/client/config"
	machineryconfig "github.com/siderolabs/talos/pkg/machinery/config"
	"github.com/siderolabs/talos/pkg/machinery/config/generate/secrets"
	"github.com/siderolabs/talos/pkg/machinery/role"
	"go.yaml.in/yaml/v4"
)

// versionContract is the Talos release whose configuration format the render writes.
var versionContract = machineryconfig.TalosVersion1_14

// Secrets holds every certificate authority, key and token of one cluster.
type Secrets struct {
	bundle *secrets.Bundle
}

// NewSecrets mints a new cluster's secrets, with certificates valid from now.
func NewSecrets(now time.Time) (*Secrets, error) {
	bundle, err := secrets.NewBundle(secrets.NewFixedClock(now), versionContract)
	if err != nil {
		return nil, fmt.Errorf("mint the cluster secrets: %w", err)
	}
	return &Secrets{bundle: bundle}, nil
}

// ParseSecrets reads secrets in the form Bytes writes, the form of `talosctl gen secrets`.
func ParseSecrets(data []byte) (*Secrets, error) {
	bundle := &secrets.Bundle{Clock: secrets.NewClock()}
	if err := yaml.NewDecoder(bytes.NewReader(data)).Decode(bundle); err != nil {
		return nil, fmt.Errorf("read the cluster secrets: %w", err)
	}
	if err := bundle.Validate(versionContract); err != nil {
		return nil, fmt.Errorf("read the cluster secrets: %w", err)
	}
	return &Secrets{bundle: bundle}, nil
}

// Bytes returns the secrets as YAML, which holds every key of the cluster.
func (s *Secrets) Bytes() ([]byte, error) {
	var out bytes.Buffer
	if err := yaml.NewEncoder(&out).Encode(s.bundle); err != nil {
		return nil, fmt.Errorf("write the cluster secrets: %w", err)
	}
	return out.Bytes(), nil
}

// AdminTalosconfig returns a talosconfig for node with the os:admin role, valid from now for ttl, which the etcd
// bootstrap needs because it accepts no narrower role.
func (s *Secrets) AdminTalosconfig(node netip.Addr, ttl time.Duration, now time.Time) ([]byte, error) {
	bundle := *s.bundle
	bundle.Clock = secrets.NewFixedClock(now)
	cert, err := bundle.GenerateTalosAPIClientCertificateWithTTL(role.MakeSet(role.Admin), ttl)
	if err != nil {
		return nil, fmt.Errorf("issue an admin certificate for %s: %w", node, err)
	}
	cfg := config.NewConfig("admin", []string{node.String()}, s.bundle.Certs.OS.Crt, cert)
	cfg.Contexts["admin"].Nodes = []string{node.String()}
	return cfg.Bytes()
}

// clusterAdmins is the group Kubernetes itself lets do anything, before any role exists or is restored.
const clusterAdmins = "system:masters"

// AdminKubeconfig returns a kubeconfig for the API at server, as a URL, with a cluster admin's certificate the
// cluster's own authority signs, valid from now for ttl.
func (s *Secrets) AdminKubeconfig(server string, ttl time.Duration, now time.Time) ([]byte, error) {
	authority := s.bundle.Certs.K8s
	signer, err := x509.NewCertificateAuthorityFromCertificateAndKey(authority)
	if err != nil {
		return nil, fmt.Errorf("read the cluster's Kubernetes authority: %w", err)
	}
	pair, err := x509.NewKeyPair(signer, x509.CommonName("admin"), x509.Organization(clusterAdmins),
		x509.NotBefore(now), x509.NotAfter(now.Add(ttl)), x509.KeyUsage(stdx509.KeyUsageDigitalSignature),
		x509.ExtKeyUsage([]stdx509.ExtKeyUsage{stdx509.ExtKeyUsageClientAuth}))
	if err != nil {
		return nil, fmt.Errorf("issue an admin certificate for %s: %w", server, err)
	}
	admin := x509.NewCertificateAndKeyFromKeyPair(pair)
	const name = "admin"
	return yaml.Marshal(map[string]any{
		"apiVersion": "v1", "kind": "Config", "current-context": name,
		"clusters": []any{map[string]any{"name": name, "cluster": map[string]any{
			"server": server, "certificate-authority-data": base64.StdEncoding.EncodeToString(authority.Crt)}}},
		"users": []any{map[string]any{"name": name, "user": map[string]any{
			"client-certificate-data": base64.StdEncoding.EncodeToString(admin.Crt),
			"client-key-data":         base64.StdEncoding.EncodeToString(admin.Key)}}},
		"contexts": []any{map[string]any{"name": name, "context": map[string]any{"cluster": name, "user": name}}},
	})
}
