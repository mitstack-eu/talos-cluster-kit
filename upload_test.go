//go:build upload

// Traefik, in front of a registry and with the entry point arguments the kit renders, passes a slow upload on whole and cuts off a sender that stops.
package talosclusterkit

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const (
	// A layer of slowUploadBytes sent at slowUploadRate takes 75 seconds, past the 60 Traefik gives a request by default.
	slowUploadRate  = 100_000
	slowUploadBytes = 75 * slowUploadRate
	// shortenedLimit stands in for the rendered limit, so a test sees it reached.
	shortenedLimit = 5 * time.Second

	registryRoute = `http:
  routers:
    registry: {rule: "PathPrefix(` + "`/v2/`" + `)", entryPoints: [websecure], service: registry}
  services:
    registry: {loadBalancer: {servers: [{url: "http://registry:5000"}]}}
tls:
  stores:
    default: {defaultCertificate: {certFile: /serving/tls.crt, keyFile: /serving/tls.key}}
`
)

var readTimeoutValue = regexp.MustCompile(`(\.readTimeout=)\S+`)

// servedRegistry is a registry behind Traefik, with a client that trusts the certificate in caFile, which Traefik serves.
type servedRegistry struct {
	address, caFile string
	client          *http.Client
}

func TestUpload_ALayerThatTakesLongerThanAMinuteReachesTheRegistryWhole(t *testing.T) {
	registry := startRegistryBehindTraefik(t, entryPointArgs(t))
	layer := make([]byte, slowUploadBytes)
	_, _ = rand.Read(layer)
	file := filepath.Join(t.TempDir(), "layer")
	require.NoError(t, os.WriteFile(file, layer, 0o600))
	digest := fmt.Sprintf("sha256:%x", sha256.Sum256(layer))

	out, err := exec.Command("curl", "--silent", "--show-error", "--cacert", registry.caFile, "--limit-rate", strconv.Itoa(slowUploadRate),
		"--request", "PATCH", "--header", "Content-Type: application/octet-stream", "--upload-file", file,
		"--output", os.DevNull, "--write-out", "%{http_code} %{time_total} %header{location}", registry.startUpload(t)).CombinedOutput()

	require.NoError(t, err, "curl: %s", out)
	answer := strings.Fields(string(out))
	require.Equal(t, "202", answer[0], "the status of the upload after %s seconds", answer[1])
	seconds, err := strconv.ParseFloat(answer[1], 64)
	require.NoError(t, err)
	assert.Greater(t, seconds, 60.0, "the seconds the upload took")
	closed, _ := registry.request(t, http.MethodPut, answer[2]+"&digest="+digest)
	require.Equal(t, http.StatusCreated, closed.StatusCode, "the status of closing the upload")
	_, stored := registry.request(t, http.MethodGet, registry.address+"/v2/shop/app/blobs/"+digest)
	assert.True(t, bytes.Equal(layer, stored), "the registry hands back the layer it was sent")
}

func TestUpload_ASenderThatStopsMidwayIsCutOffOnceTheLimitPasses(t *testing.T) {
	rendered := entryPointArgs(t)
	var shortened []string
	for _, arg := range rendered {
		shortened = append(shortened, readTimeoutValue.ReplaceAllString(arg, "${1}"+shortenedLimit.String()))
	}
	require.NotEqual(t, rendered, shortened, "the arguments with the limit on reading a request shortened")
	registry := startRegistryBehindTraefik(t, shortened)
	location := registry.startUpload(t)
	upload, err := url.Parse(location)
	require.NoError(t, err)

	t.Run("a layer that stops arriving over HTTP/2", func(t *testing.T) {
		body, sender := io.Pipe()
		defer func() { _ = sender.Close() }()
		go func() { _, _ = io.WriteString(sender, "the first bytes") }()
		ctx, cancel := context.WithTimeout(t.Context(), 6*shortenedLimit)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodPatch, location, body)
		require.NoError(t, err)
		start := time.Now()

		resp, err := registry.client.Do(req)

		require.NoError(t, err, "Traefik still held the upload after %s", time.Since(start))
		defer func() { _ = resp.Body.Close() }()
		assert.Equal(t, 2, resp.ProtoMajor, "the HTTP version")
		assert.Contains(t, []int{http.StatusBadGateway, http.StatusGatewayTimeout}, resp.StatusCode, "the status of the upload")
		assert.Greater(t, time.Since(start), shortenedLimit-time.Second, "how long Traefik held the upload")
	})

	for name, sent := range map[string]string{
		"a layer that stops arriving over HTTP/1.1": "PATCH " + upload.RequestURI() + " HTTP/1.1\r\nHost: registry\r\nContent-Length: 1000\r\n\r\nthe first bytes",
		"a header that never ends over HTTP/1.1":    "GET /v2/ HTTP/1.1\r\nHost: registry\r\n",
	} {
		t.Run(name, func(t *testing.T) {
			conn, err := tls.Dial("tcp", upload.Host, &tls.Config{RootCAs: registry.client.Transport.(*http.Transport).TLSClientConfig.RootCAs})
			require.NoError(t, err)
			defer func() { _ = conn.Close() }()
			require.NoError(t, conn.SetDeadline(time.Now().Add(6*shortenedLimit)))
			start := time.Now()

			_, err = io.WriteString(conn, sent)
			require.NoError(t, err)
			_, err = io.Copy(io.Discard, conn)

			assert.NotErrorIs(t, err, os.ErrDeadlineExceeded, "Traefik still held the connection after %s", time.Since(start))
			assert.Greater(t, time.Since(start), shortenedLimit-time.Second, "how long Traefik held the connection")
		})
	}
}

// entryPointArgs are the arguments the kit's Traefik takes for its entry points.
func entryPointArgs(t *testing.T) []string {
	t.Helper()
	return testutil.TraefikArgs(t, testutil.Manifest(t, "traefik", components.HostingServed().Served), "--entryPoints.")
}

// startRegistryBehindTraefik runs a registry and the kit's Traefik image in front of it.
func startRegistryBehindTraefik(t *testing.T, args []string) servedRegistry {
	t.Helper()
	manifest := testutil.Manifest(t, "traefik", components.HostingServed().Served)
	daemonSet := testutil.Named(t, testutil.Documents(t, manifest.Bytes), "DaemonSet", "traefik")
	image := testutil.Field(t, daemonSet, "spec", "template", "spec", "containers", "0", "image").(string)
	serving := t.TempDir()
	client := writeCertificate(t, serving)
	require.NoError(t, os.WriteFile(filepath.Join(serving, "route.yaml"), []byte(registryRoute), 0o600))

	name := fmt.Sprintf("talos-cluster-kit-upload-%d", time.Now().UnixNano())
	testutil.Docker(t, "network", "create", name)
	t.Cleanup(func() { _ = exec.Command("docker", "network", "rm", name).Run() })
	for container, run := range map[string][]string{
		name + "-registry": {"--network-alias", "registry", testutil.Pull(t, components.ImageCacheImage)},
		name + "-traefik": append([]string{"--publish", "127.0.0.1::8443", "--volume", serving + ":/serving:ro", testutil.Pull(t, image),
			"--providers.file.filename=/serving/route.yaml"}, args...),
	} {
		t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", "-v", container).Run() })
		testutil.Docker(t, append([]string{"run", "-d", "--name", container, "--network", name}, run...)...)
	}

	address := "https://" + strings.TrimSpace(testutil.Docker(t, "port", name+"-traefik", "8443/tcp"))
	require.Eventually(t, func() bool {
		resp, err := client.Get(address + "/v2/")
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, time.Minute, time.Second, "the registry never answered through Traefik")
	return servedRegistry{address: address, caFile: filepath.Join(serving, "tls.crt"), client: client}
}

// writeCertificate writes a certificate for 127.0.0.1 and its key into dir, and is an HTTP/2 client that trusts it.
func writeCertificate(t *testing.T, dir string) *http.Client {
	t.Helper()
	server := httptest.NewUnstartedServer(nil)
	server.EnableHTTP2 = true
	server.StartTLS()
	t.Cleanup(server.Close)
	key, err := x509.MarshalPKCS8PrivateKey(server.TLS.Certificates[0].PrivateKey)
	require.NoError(t, err)
	for name, block := range map[string]*pem.Block{
		"tls.crt": {Type: "CERTIFICATE", Bytes: server.Certificate().Raw},
		"tls.key": {Type: "PRIVATE KEY", Bytes: key},
	} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), pem.EncodeToMemory(block), 0o600))
	}
	return server.Client()
}

// startUpload opens an upload and is the address its bytes go to.
func (r servedRegistry) startUpload(t *testing.T) string {
	t.Helper()
	opened, _ := r.request(t, http.MethodPost, r.address+"/v2/shop/app/blobs/uploads/")
	require.Equal(t, http.StatusAccepted, opened.StatusCode, "the status of opening an upload")
	location, err := opened.Location()
	require.NoError(t, err)
	return location.String()
}

func (r servedRegistry) request(t *testing.T, method, address string) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequest(method, address, nil)
	require.NoError(t, err)
	resp, err := r.client.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp, body
}
