package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/hetznercloud/hcloud-go/v2/hcloud"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"golang.org/x/crypto/ssh"
)

const (
	accessImage = "debian-12"
	tunnelReady = "scratch-cluster-tunnel-ready"
	// sshAttempts is how many times ssh tries the jump host, a second apart, while a new server starts its SSH.
	sshAttempts = "120"
)

// access is the run's way into a cluster whose API answers on its private network alone: a jump host on that network,
// an SSH tunnel through it, and an admin client over the tunnel.
type access struct {
	tunnel *exec.Cmd
	kube   *http.Client
	base   string
}

func (a *access) close() { endForward(a.tunnel) }

func endForward(forward *exec.Cmd) {
	if forward != nil && forward.Process != nil {
		_ = forward.Process.Kill()
		_ = forward.Wait()
	}
}

func hetzner(in inputs) *hcloud.Client {
	return hcloud.NewClient(hcloud.WithToken(in.hetznerToken), hcloud.WithHTTPClient(&http.Client{Transport: ownCalls{}}))
}

func clusterSelector(in inputs) string {
	return controlplane.KeyBlock + "=" + scratchBlock + "," + controlplane.KeySubscription + "=" + in.label.subscription()
}

func loopSelector(in inputs) string { return loopLabel + "=" + string(in.label) }

// runSelectors find everything of the run: the kit's cluster, the run's own resources, and the kit's helpers, which
// carry no subscription label.
func runSelectors(in inputs) []string {
	return []string{clusterSelector(in), loopSelector(in), robotcluster.HelperSelector(scratchBlock, in.label.subscription())}
}

func accessName(in inputs) string { return string(in.label) + "-access" }

func findNetwork(ctx context.Context, hc *hcloud.Client, in inputs) (*hcloud.Network, error) {
	const what = "finding the cluster's one network"
	networks, err := hc.Network.AllWithOpts(ctx, hcloud.NetworkListOpts{ListOpts: hcloud.ListOpts{LabelSelector: clusterSelector(in)}})
	if err != nil {
		return nil, fmt.Errorf("%s: %w", what, err)
	}
	if len(networks) != 1 {
		return nil, fmt.Errorf("%s: %d found", what, len(networks))
	}
	return networks[0], nil
}

// findAPI is the cluster's network, and the address its API load balancer answers at on it.
func findAPI(ctx context.Context, hc *hcloud.Client, in inputs) (*hcloud.Network, string, error) {
	const balancer = "finding the cluster's API load balancer on its network"
	network, err := findNetwork(ctx, hc, in)
	if err != nil {
		return nil, "", err
	}
	lbs, err := hc.LoadBalancer.AllWithOpts(ctx, hcloud.LoadBalancerListOpts{ListOpts: hcloud.ListOpts{
		LabelSelector: clusterSelector(in) + "," + controlplane.KeyRole + "=" + string(controlplane.RoleAPI)}})
	if err != nil {
		return nil, "", fmt.Errorf("%s: %w", balancer, err)
	}
	if len(lbs) != 1 || len(lbs[0].PrivateNet) == 0 {
		return nil, "", fmt.Errorf("%s: %d found", balancer, len(lbs))
	}
	return network, lbs[0].PrivateNet[0].IP.String(), nil
}

// openAccess opens the tunnel to the API load balancer and writes the admin kubeconfig beside the run's keys, for a
// person to read the cluster with too.
func openAccess(ctx context.Context, in inputs) (*access, error) {
	hc := hetzner(in)
	network, apiAddress, err := findAPI(ctx, hc, in)
	if err != nil {
		return nil, err
	}
	return openAccessTo(ctx, hc, in, network, apiAddress, filepath.Join(stateDir(in.label), "kubeconfig"))
}

// openNodeAccess opens the tunnel to one control-plane node, under the name its own certificate carries.
func openNodeAccess(ctx context.Context, in inputs, address string) (*access, error) {
	hc := hetzner(in)
	network, err := findNetwork(ctx, hc, in)
	if err != nil {
		return nil, err
	}
	return openAccessTo(ctx, hc, in, network, address, "")
}

// openAccessTo makes or reuses the jump host and opens a tunnel through it to the API server at apiAddress, which must
// answer under that address; kubeconfig is the file it keeps the credential in, empty for none.
func openAccessTo(ctx context.Context, hc *hcloud.Client, in inputs, network *hcloud.Network, apiAddress, kubeconfig string) (*access, error) {
	dir := stateDir(in.label)
	keyFile := filepath.Join(dir, "access_ed25519")
	public, err := keptSSHKey(keyFile)
	if err != nil {
		return nil, err
	}
	host, err := ensureJumpHost(ctx, hc, in, network, public)
	if err != nil {
		return nil, err
	}
	bundle, err := os.ReadFile(filepath.Join(dir, "talos-secrets.yaml"))
	if err != nil {
		return nil, fmt.Errorf("reading the cluster's keys the run minted: %w", err)
	}
	local, err := freeLocalAddress()
	if err != nil {
		return nil, err
	}
	config, err := adminKubeconfig(bundle, "https://"+local, apiAddress, time.Now())
	if err != nil {
		return nil, err
	}
	if kubeconfig != "" {
		if err := os.WriteFile(kubeconfig, config, 0o600); err != nil {
			return nil, err
		}
		say("the kubeconfig is at %s", kubeconfig)
	}
	kube, err := kubeClient(config)
	if err != nil {
		return nil, err
	}
	a := &access{kube: kube, base: "https://" + local}
	if err := a.openTunnel(ctx, keyFile, filepath.Join(dir, "known_hosts"), host, local, apiAddress); err != nil {
		return nil, err
	}
	say("tunnel to the API at %s through %s", apiAddress, host)
	var version struct {
		GitVersion string `json:"gitVersion"`
	}
	if err := a.get(ctx, "/version", &version); err != nil {
		a.close()
		return nil, fmt.Errorf("the cluster's API through the tunnel: %w", err)
	}
	say("the API answers, Kubernetes %s", version.GitVersion)
	return a, nil
}

func (a *access) openTunnel(ctx context.Context, keyFile, knownHosts, host, local, apiAddress string) (err error) {
	a.tunnel, err = startForward(ctx, jumpHost{address: host, keyFile: keyFile, knownHosts: knownHosts}, "-L", local+":"+apiAddress+":6443")
	return err
}

// jumpHost is how ssh reaches the run's jump host.
type jumpHost struct{ address, keyFile, knownHosts string }

// startForward returns once ssh has the forward of its option kind listening: ssh retries a jump host whose SSH is not
// up yet, and prints its local command only after the forward is set up, exiting instead when the forward fails. It also
// exits within a minute of losing the jump host, so what uses the forward fails instead of waiting on a dead line.
func startForward(ctx context.Context, jump jumpHost, kind, forward string) (*exec.Cmd, error) {
	cmd := exec.Command("ssh", append(sshOptions(jump.keyFile, jump.knownHosts), "-N", "-o", "ExitOnForwardFailure=yes",
		"-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=4",
		"-o", "PermitLocalCommand=yes", "-o", "LocalCommand=echo "+tunnelReady, kind, forward, "root@"+jump.address)...)
	cmd.Stderr = os.Stderr
	// The terminal's Ctrl-C must not end a forward that stands, since the run still deletes what it made in the cluster.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	stopWaiting := context.AfterFunc(ctx, func() { _ = cmd.Process.Kill() })
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if !stopWaiting() || strings.TrimSpace(line) != tunnelReady {
		endForward(cmd)
		return nil, fmt.Errorf("ssh to the jump host %s ended before its forward stood: %v", jump.address, err)
	}
	return cmd, nil
}

// freeLocalAddress asks the system for a free loopback port, so runs of different labels tunnel side by side.
func freeLocalAddress() (string, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	defer listener.Close()
	return listener.Addr().String(), nil
}

// ensureJumpHost makes the jump host once per label, its firewall admitting SSH alone, from the operator's address.
func ensureJumpHost(ctx context.Context, hc *hcloud.Client, in inputs, network *hcloud.Network, public []byte) (string, error) {
	labels := map[string]string{loopLabel: string(in.label)}
	if server, _, err := hc.Server.GetByName(ctx, accessName(in)); err != nil || server != nil {
		if err != nil {
			return "", err
		}
		if err := in.label.refuseForeign("server", server.Name, server.Labels); err != nil {
			return "", err
		}
		return server.PublicNet.IPv4.IP.String(), nil
	}
	serverType, err := smallServerType(ctx, hc)
	if err != nil {
		return "", err
	}
	key, err := ensureAccessKey(ctx, hc, in, public)
	if err != nil {
		return "", err
	}
	source := in.egress.String() + "/32"
	admitted := net.IPNet{IP: in.egress.AsSlice(), Mask: net.CIDRMask(32, 32)}
	firewall, _, err := hc.Firewall.GetByName(ctx, accessName(in))
	if err == nil && firewall == nil {
		var made hcloud.FirewallCreateResult
		made, _, err = hc.Firewall.Create(ctx, hcloud.FirewallCreateOpts{Name: accessName(in), Labels: labels, Rules: []hcloud.FirewallRule{{
			Direction: hcloud.FirewallRuleDirectionIn, Protocol: hcloud.FirewallRuleProtocolTCP, Port: hcloud.Ptr("22"),
			SourceIPs: []net.IPNet{admitted}}}})
		firewall = made.Firewall
	} else if err == nil {
		err = in.label.refuseForeign("firewall", firewall.Name, firewall.Labels)
	}
	if err != nil {
		return "", fmt.Errorf("the jump host's firewall: %w", err)
	}
	say("making the jump host %s as a %s, SSH admitted from %s", accessName(in), serverType, source)
	made, _, err := hc.Server.Create(ctx, hcloud.ServerCreateOpts{
		Name: accessName(in), ServerType: &hcloud.ServerType{Name: serverType}, Image: &hcloud.Image{Name: accessImage},
		Location: &hcloud.Location{Name: poolLocation}, SSHKeys: []*hcloud.SSHKey{key}, Networks: []*hcloud.Network{network},
		Firewalls: []*hcloud.ServerCreateFirewall{{Firewall: *firewall}}, Labels: labels,
	})
	if err != nil {
		return "", fmt.Errorf("the jump host: %w", err)
	}
	if err := hc.Action.WaitFor(ctx, append([]*hcloud.Action{made.Action}, made.NextActions...)...); err != nil {
		return "", fmt.Errorf("waiting for the jump host: %w", err)
	}
	return made.Server.PublicNet.IPv4.IP.String(), nil
}

// ensureAccessKey is the run's SSH key at Hetzner, which the jump host and the stand-in's server both admit.
func ensureAccessKey(ctx context.Context, hc *hcloud.Client, in inputs, public []byte) (*hcloud.SSHKey, error) {
	key, _, err := hc.SSHKey.GetByName(ctx, accessName(in))
	if err == nil && key == nil {
		key, _, err = hc.SSHKey.Create(ctx, hcloud.SSHKeyCreateOpts{Name: accessName(in), PublicKey: string(public),
			Labels: map[string]string{loopLabel: string(in.label)}})
	} else if err == nil {
		err = in.label.refuseForeign("SSH key", key.Name, key.Labels)
	}
	if err != nil {
		return nil, fmt.Errorf("the run's SSH key: %w", err)
	}
	return key, nil
}

// smallServerType is the first of the kit's gateway types Hetzner sells in the pool's location now, so one type out of
// stock does not stop a run.
func smallServerType(ctx context.Context, hc *hcloud.Client) (string, error) {
	types, err := hc.ServerType.All(ctx)
	if err != nil {
		return "", fmt.Errorf("listing server types: %w", err)
	}
	var offered []controlplane.ServerType
	for _, t := range types {
		if slices.ContainsFunc(t.Locations, func(l hcloud.ServerTypeLocation) bool {
			return l.Available && l.Location != nil && l.Location.Name == poolLocation
		}) {
			offered = append(offered, controlplane.ServerType{Name: t.Name})
		}
	}
	if name := controlplane.FirstFitting(offered, controlplane.GatewayServerTypes, 0); name != "" {
		return name, nil
	}
	return "", fmt.Errorf("none of %s is on sale at Hetzner in %s now; retry once it sells one there again",
		strings.Join(controlplane.GatewayServerTypes, ", "), poolLocation)
}

func keptSSHKey(file string) ([]byte, error) {
	if data, err := os.ReadFile(file + ".pub"); !errors.Is(err, os.ErrNotExist) {
		return data, err
	}
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	block, err := ssh.MarshalPrivateKey(priv, "scratch-cluster")
	if err != nil {
		return nil, err
	}
	sshPub, err := ssh.NewPublicKey(pub)
	if err != nil {
		return nil, err
	}
	public := ssh.MarshalAuthorizedKey(sshPub)
	if err := os.WriteFile(file, pem.EncodeToMemory(block), 0o600); err != nil {
		return nil, err
	}
	return public, os.WriteFile(file+".pub", public, 0o600)
}

// kubeClient reads back the kubeconfig adminKubeconfig wrote, so the run and a person use the one credential.
func kubeClient(config []byte) (*http.Client, error) {
	var cfg struct {
		Clusters []struct {
			Cluster struct {
				TLSServerName string `json:"tls-server-name"`
				CA            []byte `json:"certificate-authority-data"`
			} `json:"cluster"`
		} `json:"clusters"`
		Users []struct {
			User struct {
				Cert []byte `json:"client-certificate-data"`
				Key  []byte `json:"client-key-data"`
			} `json:"user"`
		} `json:"users"`
	}
	if err := json.Unmarshal(config, &cfg); err != nil || len(cfg.Clusters) != 1 || len(cfg.Users) != 1 {
		return nil, fmt.Errorf("reading the admin kubeconfig: %v", err)
	}
	pair, err := tls.X509KeyPair(cfg.Users[0].User.Cert, cfg.Users[0].User.Key)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(cfg.Clusters[0].Cluster.CA) {
		return nil, errors.New("the kubeconfig's CA is no PEM certificate")
	}
	return &http.Client{Timeout: 30 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{
		RootCAs: roots, Certificates: []tls.Certificate{pair}, ServerName: cfg.Clusters[0].Cluster.TLSServerName, MinVersion: tls.VersionTLS12}}}, nil
}

func (a *access) do(ctx context.Context, method, path string, body any, into any) error {
	return a.send(ctx, method, path, "application/json", body, into)
}

// fieldManager names the run as the owner of the fields it applies.
const fieldManager = "scratch-cluster"

// apply server-side applies obj at path, the object's own path ending in its name, taking over any field another
// manager set, so a rerun on a cluster that already holds obj lands the run's version.
func (a *access) apply(ctx context.Context, path string, obj any) error {
	return a.send(ctx, http.MethodPatch, path+"?fieldManager="+fieldManager+"&force=true", "application/apply-patch+yaml", obj, nil)
}

// responseCap is the most the run reads of one answer from the API server.
const responseCap = 16 << 20

func (a *access) send(ctx context.Context, method, path, contentType string, body any, into any) error {
	var reader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reader = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, a.base+path, reader)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", contentType)
	resp, err := a.kube.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, responseCap))
	if err != nil {
		return err
	}
	if resp.StatusCode >= 300 {
		return fmt.Errorf("%s %s answered %d: %s", method, path, resp.StatusCode, strings.TrimSpace(string(data)))
	}
	if s, ok := into.(*string); ok {
		*s = string(data)
		return nil
	}
	if into != nil {
		return json.Unmarshal(data, into)
	}
	return nil
}

func (a *access) get(ctx context.Context, path string, into any) error {
	return a.do(ctx, http.MethodGet, path, nil, into)
}

type jobStatus struct {
	Conditions []struct {
		Type    string `json:"type"`
		Status  string `json:"status"`
		Reason  string `json:"reason"`
		Message string `json:"message"`
	} `json:"conditions"`
}

// jobEnded reads the Job's end from its Complete or Failed condition, since a failed pod alone leaves the Job retrying.
func jobEnded(status jobStatus) (bool, error) {
	for _, c := range status.Conditions {
		if c.Status != "True" {
			continue
		}
		switch c.Type {
		case "Complete":
			return true, nil
		case "Failed":
			return true, fmt.Errorf("the Job failed: %s: %s", c.Reason, c.Message)
		}
	}
	return false, nil
}

func (a *access) watchJob(ctx context.Context, namespace, name string, within time.Duration) error {
	return a.watch(ctx, "/apis/batch/v1/namespaces/"+namespace+"/jobs", "Job "+name, name, within, func(object json.RawMessage) (bool, error) {
		var job struct {
			Status jobStatus `json:"status"`
		}
		if err := json.Unmarshal(object, &job); err != nil {
			return false, err
		}
		return jobEnded(job.Status)
	})
}

// watch follows the object called name in the collection at path until ended says it ended or within passes.
func (a *access) watch(ctx context.Context, path, what, name string, within time.Duration,
	ended func(object json.RawMessage) (bool, error)) error {
	return a.stream(ctx, path+fmt.Sprintf("?watch=true&fieldSelector=metadata.name%%3D%s&timeoutSeconds=%d", url.QueryEscape(name), int(within.Seconds())),
		what, ended)
}

// stream hands ended each object the watch at path sends, until ended says it is done.
func (a *access) stream(ctx context.Context, path, what string, ended func(object json.RawMessage) (bool, error)) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, a.base+path, nil)
	if err != nil {
		return err
	}
	resp, err := (&http.Client{Transport: a.kube.Transport}).Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("watching the %s answered %d", what, resp.StatusCode)
	}
	events := json.NewDecoder(resp.Body)
	for {
		var event struct {
			Object json.RawMessage `json:"object"`
		}
		if err := events.Decode(&event); err != nil {
			return fmt.Errorf("the watch of the %s ended before it did: %w", what, err)
		}
		if done, err := ended(event.Object); done || err != nil {
			return err
		}
	}
}

// runJob starts job in namespace, waits for it to end within checkJobWait, and returns its newest pod's log whether
// or not it failed, since a failed Job's log says why.
func (a *access) runJob(ctx context.Context, namespace, name string, job map[string]any) (string, error) {
	if err := a.do(ctx, http.MethodPost, "/apis/batch/v1/namespaces/"+namespace+"/jobs", job, nil); err != nil {
		return "", fmt.Errorf("starting the Job %s: %w", name, err)
	}
	say("started the Job %s in %s", name, namespace)
	watched := a.watchJob(ctx, namespace, name, checkJobWait)
	var pods struct {
		Items []struct {
			Metadata struct {
				Name              string    `json:"name"`
				CreationTimestamp time.Time `json:"creationTimestamp"`
			} `json:"metadata"`
		} `json:"items"`
	}
	podsPath := "/api/v1/namespaces/" + namespace + "/pods"
	if err := a.get(ctx, podsPath+"?labelSelector=job-name%3D"+name, &pods); err != nil || len(pods.Items) == 0 {
		return "", errors.Join(watched, fmt.Errorf("finding the pod of the Job %s: %d found, %v", name, len(pods.Items), err))
	}
	newest := pods.Items[0].Metadata
	for _, p := range pods.Items[1:] {
		if p.Metadata.CreationTimestamp.After(newest.CreationTimestamp) {
			newest = p.Metadata
		}
	}
	var log string
	read := a.get(ctx, podsPath+"/"+newest.Name+"/log", &log)
	return log, errors.Join(watched, read)
}

const applicationsPath = "/apis/argoproj.io/v1alpha1/namespaces/argocd/applications"

type applicationStatus struct {
	Sync   struct{ Status, Revision string }
	Health struct{ Status string }
}

func (s applicationStatus) wellAndSynced() bool {
	return s.Sync.Status == "Synced" && s.Health.Status == "Healthy"
}

type applicationList struct {
	Items []struct {
		Metadata struct{ Name string }
		Status   applicationStatus
	}
}

// checkApplications judges a component that ships no check by Argo CD reading each Application Synced and Healthy.
func checkApplications(ctx context.Context, a *access) error {
	var apps applicationList
	if err := a.get(ctx, applicationsPath, &apps); err != nil {
		return err
	}
	lines, err := judgeApplications(apps)
	for _, line := range lines {
		say("%s", line)
	}
	return err
}

// judgeApplications refuses an empty list, since a cluster with no Application proves nothing about its components.
func judgeApplications(apps applicationList) ([]string, error) {
	if len(apps.Items) == 0 {
		return nil, errors.New("no Application is in Argo CD, so nothing on the cluster was judged")
	}
	lines := []string{"the components this run switches on ship no check of their own, " +
		"so Argo CD's reading of each Application judges them"}
	var off []string
	for _, app := range apps.Items {
		lines = append(lines, fmt.Sprintf("Argo CD reads %s %s and %s", app.Metadata.Name, app.Status.Sync.Status, app.Status.Health.Status))
		if !app.Status.wellAndSynced() {
			off = append(off, app.Metadata.Name)
		}
	}
	if len(off) > 0 {
		return lines, fmt.Errorf("these Applications read other than Synced and Healthy in Argo CD: %s", strings.Join(off, ", "))
	}
	return lines, nil
}
