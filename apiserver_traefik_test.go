//go:build apiserver

// Traefik, as the kit renders it, takes visitors once it has loaded the cluster's routes and certificates.
package talosclusterkit

import (
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"os/exec"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const (
	shopPage = "https://shop.example:8443/"
	// shopRoute is an app no pod of which runs, so its Service has no endpoints.
	shopRoute = `{"apiVersion": "v1", "kind": "List", "items": [
  {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": "shop"}},
  {"apiVersion": "v1", "kind": "Service", "metadata": {"name": "shop", "namespace": "shop"}, "spec": {"ports": [{"port": 80}]}},
  {"apiVersion": "networking.k8s.io/v1", "kind": "Ingress", "metadata": {"name": "shop", "namespace": "shop"}, "spec": {
    "ingressClassName": "traefik", "tls": [{"hosts": ["shop.example"], "secretName": "shop-tls"}],
    "rules": [{"host": "shop.example", "http": {"paths": [{"path": "/", "pathType": "Prefix",
      "backend": {"service": {"name": "shop", "port": {"number": 80}}}}]}}]}}]}`
	// greedyRoute has the priority one below the highest Traefik takes from a route, and its Service has no endpoints.
	greedyRoute = `{"apiVersion": "networking.k8s.io/v1", "kind": "Ingress", "metadata": {"name": "greedy", "namespace": "traefik", "annotations": {
  "traefik.ingress.kubernetes.io/router.entrypoints": "traefik", "traefik.ingress.kubernetes.io/router.priority": "9223372036854774806"}}, "spec": {
  "ingressClassName": "traefik", "rules": [{"http": {"paths": [{"path": "/", "pathType": "Prefix",
    "backend": {"service": {"name": "traefik", "port": {"name": "web"}}}}]}}]}}`
)

type traefikPod struct {
	server    *apiServer
	name      string
	container map[string]any
	started   bool
}

func TestAPIServer_ANewTraefikIsReadyOnceItServesAnAppsCertificateAndStaysReadyWithoutItsRouteOrTheAPIServer(t *testing.T) {
	server := startAPIServer(t)
	server.applyTraefik(t, "")
	server.applyShop(t)
	account := server.serviceAccount(t, "traefik", "traefik")
	testutil.Docker(t, "pause", server.etcd+"-apiserver")
	pod := server.startTraefik(t, account)
	require.Eventually(t, func() bool { return pod.passes(t, "livenessProbe") }, time.Minute, time.Second, "Traefik never answered its liveness probe")

	readyBefore := pod.ready(t)
	_, visitBefore := server.curl("--cacert", "/keys/shop.crt", shopPage)
	testutil.Docker(t, "unpause", server.etcd+"-apiserver")

	require.Error(t, visitBefore, "a visit to %s while Traefik cannot read the cluster", shopPage)
	require.False(t, readyBefore, "Traefik is ready while a visit to %s ends in: %v", shopPage, visitBefore)
	require.Eventually(t, func() bool { return pod.ready(t) }, time.Minute, time.Second, "Traefik never became ready once the API server answered")
	_, visit := server.curl("--cacert", "/keys/shop.crt", shopPage)
	require.NoError(t, visit, "a visit to %s once Traefik is ready", shopPage)
	for _, page := range []string{"http://127.0.0.1:8000/ready", "https://127.0.0.1:8443/ready"} {
		status, err := server.status(page)
		require.NoError(t, err, "a visit to %s", page)
		assert.Equal(t, "404", status, "what a visitor of %s gets", page)
	}

	server.admin(t, nil, "delete", "ingress,middlewares.traefik.io", "--all", "-n", "traefik")
	require.Eventually(t, func() bool { return !pod.passes(t, "startupProbe") }, time.Minute, time.Second, "Traefik still answers a route deleted from the cluster")
	require.True(t, pod.ready(t), "a started Traefik stays ready without the route its start waited for")
	testutil.Docker(t, "pause", server.etcd+"-apiserver")
	for range 10 {
		require.True(t, pod.ready(t), "a started Traefik stays ready while the API server is gone")
	}
	_, visit = server.curl("--cacert", "/keys/shop.crt", shopPage)
	assert.NoError(t, visit, "a visit to %s while the API server is gone", shopPage)
}

func TestAPIServer_ANewTraefikInAClusterWithNoAppIsReadyOnceItHasReadBothIngressesAndItsOwnRoutes(t *testing.T) {
	for _, tc := range []struct{ name, group string }{
		{"Ingresses are the last it reads", "networking.k8s.io"},
		{"its own routes are the last it reads", "traefik.io"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := startAPIServer(t)
			server.applyTraefik(t, tc.group)
			pod := server.startTraefik(t, server.serviceAccount(t, "traefik", "traefik"))
			followLogs(t, pod.name).await(t, time.Minute, "is forbidden", `API group \"`+tc.group+`\"`)

			for range 10 {
				require.False(t, pod.ready(t), "Traefik is ready while it cannot read the API group %s", tc.group)
			}

			server.applyTraefik(t, "")
			require.Eventually(t, func() bool { return pod.ready(t) }, 2*time.Minute, time.Second, "Traefik never became ready once it could read the API group %s", tc.group)
		})
	}
}

func TestAPIServer_ATraefikThatStartsBeforeItsReadyRouteIsReadyOnceTheRouteArrives(t *testing.T) {
	for _, tc := range []struct{ late, loadedRoute string }{
		{"middlewares.traefik.io", `{"apiVersion": "networking.k8s.io/v1", "kind": "Ingress", "metadata": {"name": "loaded", "namespace": "traefik"}, "spec": {
  "ingressClassName": "traefik", "rules": [{"http": {"paths": [{"path": "/loaded", "pathType": "Exact",
    "backend": {"service": {"name": "traefik", "port": {"name": "web"}}}}]}}]}}`},
		{"ingress", `{"apiVersion": "traefik.io/v1alpha1", "kind": "IngressRoute", "metadata": {"name": "loaded", "namespace": "traefik"}, "spec": {
  "entryPoints": ["web"], "routes": [{"kind": "Rule", "match": "Path(` + "`/loaded`" + `)", "services": [{"name": "traefik", "port": "web"}]}]}}`},
	} {
		t.Run(tc.late+" comes last", func(t *testing.T) {
			server := startAPIServer(t)
			server.applyTraefik(t, "")
			server.admin(t, nil, "delete", tc.late, "ready", "-n", "traefik")
			server.admin(t, []byte(tc.loadedRoute), "apply", "-f", "-")
			pod := server.startTraefik(t, server.serviceAccount(t, "traefik", "traefik"))
			// The Service holds no pod, so 503 shows that Traefik loaded everything the source of loadedRoute held at its start.
			require.Eventually(t, func() bool {
				status, err := server.status("http://127.0.0.1:8000/loaded")
				return err == nil && status == "503"
			}, time.Minute, time.Second, "Traefik never loaded the route beside its missing %s", tc.late)

			for range 10 {
				require.False(t, pod.ready(t), "Traefik is ready before its %s arrives", tc.late)
			}

			server.applyTraefik(t, "")
			require.Eventually(t, func() bool { return pod.ready(t) }, time.Minute, time.Second, "Traefik never became ready once its %s arrived", tc.late)
		})
	}
}

func TestAPIServer_ANewTraefikIsReadyBesideAnAppThatClaimsEveryPathOnItsHealthPort(t *testing.T) {
	server := startAPIServer(t)
	server.applyTraefik(t, "")
	server.admin(t, []byte(greedyRoute), "apply", "-f", "-")
	pod := server.startTraefik(t, server.serviceAccount(t, "traefik", "traefik"))

	require.Eventually(t, func() bool {
		status, err := server.status("http://127.0.0.1:8080/any")
		return err == nil && status == "503"
	}, time.Minute, time.Second, "Traefik never loaded the app's route on its health port")

	require.Eventually(t, func() bool { return pod.ready(t) }, 30*time.Second, time.Second, "the app's route answers Traefik's own probe")
}

// applyTraefik applies the kit's Traefik, whose account may not read the API group unread.
func (s *apiServer) applyTraefik(t *testing.T, unread string) {
	t.Helper()
	docs := testutil.Documents(t, testutil.Manifest(t, "traefik", components.HostingServed().Served).Bytes)
	role := testutil.Named(t, docs, "ClusterRole", "traefik-traefik")
	role["rules"] = slices.DeleteFunc(testutil.ListOf(role["rules"]), func(rule any) bool {
		return unread != "" && slices.Contains(testutil.ListOf(testutil.Field(t, rule, "apiGroups")), any(unread))
	})
	manifest := jsonOf(t, map[string]any{"apiVersion": "v1", "kind": "List", "items": docs})
	// The API server takes a custom resource only some time after its definition, as a cluster's first apply meets it.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		out, err := s.adminCommand(manifest, "apply", "-f", "-").CombinedOutput()
		assert.NoError(c, err, "applying Traefik printed:\n%s", out)
	}, time.Minute, time.Second)
}

// applyShop applies shopRoute with a certificate of its own, which it leaves at /keys/shop.crt for a visitor to trust.
func (s *apiServer) applyShop(t *testing.T) {
	t.Helper()
	serving, _ := testutil.ServerTLS(t, "shop.example")
	key, err := x509.MarshalPKCS8PrivateKey(serving.Certificates[0].PrivateKey)
	require.NoError(t, err)
	writeFiles(t, s.keys, map[string][]byte{
		"shop.crt": pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: serving.Certificates[0].Certificate[0]}),
		"shop.key": pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key})})
	s.admin(t, []byte(shopRoute), "apply", "-f", "-")
	s.admin(t, nil, "create", "secret", "tls", "shop-tls", "-n", "shop", "--cert", "/keys/shop.crt", "--key", "/keys/shop.key")
}

func (s *apiServer) startTraefik(t *testing.T, accountDir string) *traefikPod {
	t.Helper()
	daemonSet := testutil.Named(t, testutil.Documents(t, testutil.Manifest(t, "traefik", components.HostingServed().Served).Bytes), "DaemonSet", "traefik")
	pod := testutil.Field(t, daemonSet, "spec", "template", "spec")
	container := testutil.Item(t, pod, "traefik", "containers")
	args := append(containerArgs(t, daemonSet, pod, container, nil), "-v", accountDir+":"+serviceAccountDir+":ro",
		"-e", "KUBERNETES_SERVICE_HOST=127.0.0.1", "-e", "KUBERNETES_SERVICE_PORT="+apiServerPort, "--")
	for _, arg := range testutil.ListOf(container["args"]) {
		args = append(args, arg.(string))
	}
	return &traefikPod{server: s, name: s.run(t, "traefik", container["image"].(string), args...), container: container}
}

// ready is whether the pod takes visitors: its readiness probe passes, after its startup probe did once if it has one.
func (p *traefikPod) ready(t *testing.T) bool {
	t.Helper()
	p.started = p.started || p.container["startupProbe"] == nil || p.passes(t, "startupProbe")
	return p.started && p.passes(t, "readinessProbe")
}

// passes is whether the kubelet takes Traefik's answer to probe as a pass, a redirect followed.
func (p *traefikPod) passes(t *testing.T, probe string) bool {
	t.Helper()
	get := testutil.Field(t, p.container, probe, "httpGet")
	_, err := p.server.curl("--fail", "--location", fmt.Sprintf("http://127.0.0.1:%v%v", testutil.Field(t, get, "port"), testutil.Field(t, get, "path")))
	return err == nil
}

func (s *apiServer) status(page string) (string, error) {
	return s.curl("--insecure", "--output", "/dev/null", "--write-out", "%{http_code}", page)
}

func (s *apiServer) curl(args ...string) (string, error) {
	out, err := exec.Command("docker", append([]string{"run", "--rm", "--network", "container:" + s.etcd, "-v", s.keys + ":/keys:ro",
		s.toolsImage, "curl", "--silent", "--show-error", "--max-time", "5", "--resolve", "shop.example:8443:127.0.0.1"}, args...)...).CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("%w: %s", err, out)
	}
	return string(out), nil
}
