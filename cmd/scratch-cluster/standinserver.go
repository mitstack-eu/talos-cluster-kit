package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/hetznercloud/hcloud-go/v2/hcloud"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
)

const (
	standInUnit   = "scratch-stand-in"
	standInBinary = "/usr/local/bin/scratch-stand-in"
	standInState  = "/var/lib/scratch-stand-in"
	// standInServing is the line the stand-in logs once it holds its certificate and serves.
	standInServing = "serving the platform's calls"
	standInStart   = 10 * time.Minute
)

// platformKinds are the lists the run reads for mitstack's platform address once the cluster stands.
var platformKinds = map[string]string{
	"pods": "/api/v1/pods", "configmaps": "/api/v1/configmaps", "deployments": "/apis/apps/v1/deployments",
	"daemonsets": "/apis/apps/v1/daemonsets", "statefulsets": "/apis/apps/v1/statefulsets",
	"jobs": "/apis/batch/v1/jobs", "cronjobs": "/apis/batch/v1/cronjobs",
}

func standInName(in inputs) string { return string(in.label) + "-platform" }

// ensureStandIn makes the stand-in's server once per label, starts this command on it as the stand-in, and returns its
// https origin once it serves under a certificate the nodes trust.
func ensureStandIn(ctx context.Context, in inputs) (string, error) {
	hc := hetzner(in)
	dir := stateDir(in.label)
	keyFile := filepath.Join(dir, "access_ed25519")
	public, err := keptSSHKey(keyFile)
	if err != nil {
		return "", err
	}
	host, err := ensureStandInServer(ctx, hc, in, public)
	if err != nil {
		return "", err
	}
	binary := filepath.Join(dir, "stand-in")
	build := exec.CommandContext(ctx, filepath.Join(runtime.GOROOT(), "bin", "go"), "build", "-o", binary, ".")
	build.Env = append(os.Environ(), "GOOS=linux", "GOARCH=amd64", "CGO_ENABLED=0")
	if out, err := build.CombinedOutput(); err != nil {
		return "", fmt.Errorf("building the stand-in: %w: %s", err, bytes.TrimSpace(out))
	}
	ssh := sshOptions(keyFile, filepath.Join(dir, "known_hosts"))
	remote := "root@" + host
	say("starting the stand-in for the platform on %s", host)
	steps := [][]string{
		append(append([]string{"ssh"}, ssh...), remote, "systemctl stop "+standInUnit+"; systemctl reset-failed "+standInUnit+"; true"),
		append(append([]string{"scp"}, ssh...), binary, remote+":"+standInBinary),
		append(append([]string{"ssh"}, ssh...), remote, "systemd-run --unit="+standInUnit+" "+standInBinary+" "+standInCommand+
			" -label "+string(in.label)+" -run "+in.egress.String()+" -address "+host+" -state "+standInState),
	}
	for _, step := range steps {
		if _, err := output(ctx, "", step[0], step[1:]...); err != nil {
			return "", err
		}
	}
	if err := awaitStandIn(ctx, ssh, remote); err != nil {
		return "", err
	}
	origin := "https://" + host
	resp, err := (&http.Client{Timeout: 30 * time.Second}).Get(origin + "/")
	if err != nil {
		return "", fmt.Errorf("the stand-in at %s over a trusted certificate: %w", origin, err)
	}
	resp.Body.Close()
	say("the stand-in serves at %s under a certificate the system trusts", origin)
	return origin, nil
}

func sshOptions(keyFile, knownHosts string) []string {
	return []string{"-i", keyFile, "-o", "IdentitiesOnly=yes", "-o", "BatchMode=yes", "-o", "ConnectionAttempts=" + sshAttempts,
		"-o", "StrictHostKeyChecking=accept-new", "-o", "UserKnownHostsFile=" + knownHosts}
}

// awaitStandIn follows the stand-in's log until it serves, or names the line it stopped on.
func awaitStandIn(ctx context.Context, ssh []string, remote string) error {
	ctx, cancel := context.WithTimeout(ctx, standInStart)
	defer cancel()
	follow := exec.CommandContext(ctx, "ssh", append(ssh, remote, "journalctl -u "+standInUnit+" -o cat -f --no-pager")...)
	stdout, err := follow.StdoutPipe()
	if err != nil {
		return err
	}
	if err := follow.Start(); err != nil {
		return err
	}
	defer func() { _ = follow.Process.Kill(); _ = follow.Wait() }()
	lines := bufio.NewScanner(stdout)
	for lines.Scan() {
		line := lines.Text()
		say("stand-in: %s", line)
		switch {
		case strings.Contains(line, standInServing):
			return nil
		case strings.Contains(line, "certificate:") || strings.Contains(line, "stopped:"):
			return fmt.Errorf("the stand-in stopped: %s", line)
		}
	}
	return fmt.Errorf("the stand-in's log ended within %s before it served", standInStart)
}

// ensureStandInServer makes the stand-in's server, its firewall admitting SSH from the operator's address alone and
// HTTP and HTTPS from anywhere, since Let's Encrypt and the cluster's gateway call from addresses the run cannot know.
func ensureStandInServer(ctx context.Context, hc *hcloud.Client, in inputs, public []byte) (string, error) {
	labels := map[string]string{loopLabel: string(in.label)}
	if server, _, err := hc.Server.GetByName(ctx, standInName(in)); err != nil || server != nil {
		if err != nil {
			return "", err
		}
		return server.PublicNet.IPv4.IP.String(), nil
	}
	key, err := ensureAccessKey(ctx, hc, in, public)
	if err != nil {
		return "", err
	}
	anywhere := net.IPNet{IP: net.IPv4zero, Mask: net.CIDRMask(0, 32)}
	rule := func(port string, from net.IPNet) hcloud.FirewallRule {
		return hcloud.FirewallRule{Direction: hcloud.FirewallRuleDirectionIn, Protocol: hcloud.FirewallRuleProtocolTCP,
			Port: hcloud.Ptr(port), SourceIPs: []net.IPNet{from}}
	}
	firewall, _, err := hc.Firewall.GetByName(ctx, standInName(in))
	if err == nil && firewall == nil {
		var made hcloud.FirewallCreateResult
		made, _, err = hc.Firewall.Create(ctx, hcloud.FirewallCreateOpts{Name: standInName(in), Labels: labels, Rules: []hcloud.FirewallRule{
			rule("22", net.IPNet{IP: in.egress.AsSlice(), Mask: net.CIDRMask(32, 32)}), rule("80", anywhere), rule("443", anywhere)}})
		firewall = made.Firewall
	}
	if err != nil {
		return "", fmt.Errorf("the stand-in's firewall: %w", err)
	}
	say("making the stand-in's server %s", standInName(in))
	made, _, err := hc.Server.Create(ctx, hcloud.ServerCreateOpts{
		Name: standInName(in), ServerType: &hcloud.ServerType{Name: accessServerType}, Image: &hcloud.Image{Name: accessImage},
		Location: &hcloud.Location{Name: poolLocation}, SSHKeys: []*hcloud.SSHKey{key},
		Firewalls: []*hcloud.ServerCreateFirewall{{Firewall: *firewall}}, Labels: labels,
	})
	if err != nil {
		return "", fmt.Errorf("the stand-in's server: %w", err)
	}
	if err := hc.Action.WaitFor(ctx, append([]*hcloud.Action{made.Action}, made.NextActions...)...); err != nil {
		return "", fmt.Errorf("waiting for the stand-in's server: %w", err)
	}
	return made.Server.PublicNet.IPv4.IP.String(), nil
}

// sayStandInLog prints each distinct call the stand-in logged, with how often it came.
func sayStandInLog(ctx context.Context, in inputs) {
	dir := stateDir(in.label)
	host := strings.TrimPrefix(in.platform, "https://")
	log, err := output(ctx, "", "ssh", append(sshOptions(filepath.Join(dir, "access_ed25519"), filepath.Join(dir, "known_hosts")),
		"root@"+host, "journalctl -u "+standInUnit+" -o cat --no-pager | sort | uniq -c")...)
	if err != nil {
		say("reading the stand-in's log: %v", err)
		return
	}
	say("the calls the stand-in answered, counted:\n%s", log)
}

// platformMentions counts, in each kind's list, how often address appears.
func platformMentions(address string, lists map[string][]byte) map[string]int {
	counts := make(map[string]int, len(lists))
	for kind, list := range lists {
		counts[kind] = bytes.Count(list, []byte(address))
	}
	return counts
}

// refuseMentions fails the run when any workload or config map of the cluster names mitstack's own platform's host.
func refuseMentions(ctx context.Context, a *access) error {
	platform, err := url.Parse(robotcluster.PlatformURL)
	if err != nil {
		return err
	}
	lists := map[string][]byte{}
	for kind, path := range platformKinds {
		var list json.RawMessage
		if err := a.get(ctx, path, &list); err != nil {
			return fmt.Errorf("listing the cluster's %s: %w", kind, err)
		}
		lists[kind] = list
	}
	counts := platformMentions(platform.Host, lists)
	say("mentions of %s in the cluster, by kind: %v", platform.Host, counts)
	for _, n := range counts {
		if n > 0 {
			return fmt.Errorf("the cluster names %s, so a call may reach mitstack's own platform", platform.Host)
		}
	}
	return nil
}
