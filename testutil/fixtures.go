// Package testutil holds the fixtures, fakes and decoders this module's tests and a block's tests share.
package testutil

import (
	"encoding/base64"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/gateway"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
)

// ToolsImage is a tools image reference for fixtures; nothing pulls it.
const ToolsImage = "ghcr.io/mitstack-eu/talos-tools:v0.1.0@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

// Testdata returns the path of a file in this package's testdata directory, which holds throwaway keys only.
func Testdata(t *testing.T, name string) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	require.True(t, ok, "runtime.Caller found no file for the testutil package")
	return filepath.Join(filepath.Dir(file), "testdata", name)
}

func ReadTestdata(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(Testdata(t, name))
	require.NoError(t, err)
	return data
}

func Secrets(t *testing.T) *nodeconfig.Secrets {
	t.Helper()
	s, err := nodeconfig.ParseSecrets(ReadTestdata(t, "secrets.yaml"))
	require.NoError(t, err)
	return s
}

// GatewayTLS returns the fixture gateway's throwaway CA, certificate and key, for 10.0.0.2.
func GatewayTLS(t *testing.T) gateway.TLS {
	t.Helper()
	return gateway.TLS{
		CA:   ReadTestdata(t, "gateway-ca.pem"),
		Cert: ReadTestdata(t, "gateway-cert.pem"),
		Key:  ReadTestdata(t, "gateway-key.pem"),
	}
}

func LogExport(t *testing.T) components.LogExport {
	t.Helper()
	return components.LogExport{Endpoint: "otlp.mitstack.dev:4317", CA: ReadTestdata(t, "logs-ca.pem")}
}

// CX23Room is what a cx23 offers job pods beside the kit's DaemonSets, whose one whole core is short of a small job's two.
var CX23Room = components.ServerRoom{Name: "cx23", MilliCPU: 1550, Memory: 2700 << 20, WholeCores: 1}

// CPX32Room is what a cpx32 offers job pods beside the kit's DaemonSets, its allocatable as a node report reads it
// less their 400m and 622Mi, which holds one small and one medium job and no large one.
var CPX32Room = components.ServerRoom{Name: "cpx32", MilliCPU: 3550, Memory: (7243 - 622) << 20, WholeCores: 3}

// CX43Room is what a cx43 offers job pods beside the kit's DaemonSets, its published size less what a cpx32's report
// shows Talos keeps, which holds two small, two medium and one large job.
var CX43Room = components.ServerRoom{Name: "cx43", MilliCPU: 7550, Memory: (16384 - 384 - 100 - 465 - 622) << 20, WholeCores: 7}

// CPX42Room is what a cpx42, of a cx43's published vCPUs and memory, offers job pods by the same reckoning.
var CPX42Room = components.ServerRoom{Name: "cpx42", MilliCPU: CX43Room.MilliCPU, Memory: CX43Room.Memory, WholeCores: CX43Room.WholeCores}

// CX53Room is what a cx53 offers job pods by the same reckoning as CX43Room, which holds four small, four medium and
// two large jobs.
var CX53Room = components.ServerRoom{Name: "cx53", MilliCPU: 15550, Memory: (32768 - 384 - 100 - 465 - 622) << 20, WholeCores: 15}

// RunnerRoom is a Cloud pool of at most cloudPoolMax servers of the types rooms lists, CPX32Room when it lists none.
func RunnerRoom(cloudPoolMax int, rooms ...components.ServerRoom) components.RunnerRoom {
	if len(rooms) == 0 {
		rooms = []components.ServerRoom{CPX32Room}
	}
	return components.RunnerRoom{CloudPoolMax: cloudPoolMax, CloudPoolTypes: rooms}
}

// TelemetryExport is what a block hands the kit for a required Scaleway Cockpit, as that resource's outputs name it.
func TelemetryExport() components.TelemetryExport {
	return components.TelemetryExport{
		Resource:        "scaleway.cockpit",
		MetricsEndpoint: "https://0f1e2d3c.metrics.cockpit.fr-par.scw.cloud/otlp/v1/metrics",
		LogsEndpoint:    "https://0f1e2d3c.logs.cockpit.fr-par.scw.cloud/otlp/v1/logs",
		TokenHeader:     "X-TOKEN",
	}
}

type ClusterOption func(*nodeconfig.Cluster)

func WithProfile(p nodeconfig.Profile) ClusterOption {
	return func(c *nodeconfig.Cluster) { c.Profile = p }
}

// WithLocations gives the cluster one private load balancer and one gateway in each of n locations.
func WithLocations(n int) ClusterOption {
	return func(c *nodeconfig.Cluster) {
		c.APIAddresses, c.Gateways = nil, nil
		for i := range n {
			c.APIAddresses = append(c.APIAddresses, netip.AddrFrom4([4]byte{10, 0, byte(i), 3}))
			c.Gateways = append(c.Gateways, netip.AddrFrom4([4]byte{10, 0, byte(i), 2}))
		}
	}
}

// NewCluster returns a one-location Cloud cluster with the fixture secrets, changed by opts.
func NewCluster(t *testing.T, opts ...ClusterOption) nodeconfig.Cluster {
	t.Helper()
	c := nodeconfig.Cluster{
		Name:           "shop",
		SubscriptionID: "sub_0123456789ab",
		Profile:        nodeconfig.HCloud,
		Components:     components.Default(),
		Secrets:        Secrets(t),
		Network:        netip.MustParsePrefix("10.0.0.0/16"),
		GatewayCA:      ReadTestdata(t, "gateway-ca.pem"),
		Logs:           LogExport(t),
		ServiceAccountIssuer: &url.URL{
			Scheme: "https",
			Host:   "mitstack-oidc-7kq2m4xw3pa3hd6rz5tn2cjvle.s3.eu-central-1.amazonaws.com",
			Path:   "/sub_0123456789ab",
		},
	}
	WithLocations(1)(&c)
	for _, opt := range opts {
		opt(&c)
	}
	return c
}

// SecretValues returns every key and token of the fixture secrets, base64 and decoded, to prove none reaches a log.
func SecretValues(t *testing.T) []string {
	t.Helper()
	var bundle map[string]any
	require.NoError(t, yaml.Unmarshal(ReadTestdata(t, "secrets.yaml"), &bundle))
	var values []string
	collectSecrets(bundle, "", &values)
	require.NotEmpty(t, values, "the fixture secrets hold no key")
	return values
}

func collectSecrets(node any, field string, values *[]string) {
	switch v := node.(type) {
	case map[string]any:
		for k, child := range v {
			collectSecrets(child, k, values)
		}
	case string:
		switch field {
		case "key", "token", "secret", "bootstraptoken", "secretboxencryptionsecret", "aescbcencryptionsecret":
			*values = append(*values, v)
			if decoded, err := base64.StdEncoding.DecodeString(v); err == nil {
				*values = append(*values, pemBodyLines(decoded)...)
			}
		}
	}
}

// pemBodyLines returns the base64 lines of a PEM block, which appear verbatim however a document indents it.
func pemBodyLines(data []byte) []string {
	var lines []string
	for _, line := range strings.Split(string(data), "\n") {
		if len(line) >= minPEMLine && !strings.HasPrefix(line, "-----") {
			lines = append(lines, line)
		}
	}
	return lines
}

// minPEMLine is the shortest PEM body line worth matching, short enough to catch a key's last line.
const minPEMLine = 16
