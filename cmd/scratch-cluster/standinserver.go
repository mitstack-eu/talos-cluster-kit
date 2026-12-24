package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/hetznercloud/hcloud-go/v2/hcloud"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
)

const (
	standInUnit   = "scratch-stand-in"
	standInBinary = "/usr/local/bin/scratch-stand-in"
	standInState  = "/var/lib/scratch-stand-in"
	// standInReachHosts is the stand-in's copy of the hosts the run names for its reach route.
	standInReachHosts = standInState + "/reach-hosts"
	// standInServing is the line the stand-in logs once it holds its certificate and serves.
	standInServing = "serving the platform's calls"
	standInStart   = 10 * time.Minute
	// standInLogRead bounds the one read of the stand-in's log after a start that never served, which journalctl
	// answers in a second, so a hung connection cannot hold the run's report of the failure.
	standInLogRead = time.Minute
	// standInCursorFile keeps where the stand-in's latest start begins in its journal, for the count the run says last.
	standInCursorFile = "stand-in.cursor"
)

// platformKinds are the lists the run reads for mitstack's platform address once the cluster stands.
var platformKinds = map[string]string{
	"pods": "/api/v1/pods", "configmaps": "/api/v1/configmaps", "deployments": "/apis/apps/v1/deployments",
	"daemonsets": "/apis/apps/v1/daemonsets", "statefulsets": "/apis/apps/v1/statefulsets",
	"jobs": "/apis/batch/v1/jobs", "cronjobs": "/apis/batch/v1/cronjobs",
}

func standInName(in inputs) string { return string(in.label) + "-platform" }

// ensureStandIn starts the stand-in and returns its https origin with the token the operator opens the helpers'
// mailboxes under, which the stand-in keeps and the run reads into memory alone.
func ensureStandIn(ctx context.Context, in inputs) (origin, token string, err error) {
	if origin, err = startStandIn(ctx, in); err != nil {
		return "", "", err
	}
	dir := stateDir(in.label)
	ssh := sshOptions(filepath.Join(dir, "access_ed25519"), filepath.Join(dir, "known_hosts"))
	remote := "root@" + strings.TrimPrefix(origin, "https://")
	if token, err = output(ctx, "", "ssh", append(ssh, remote, "cat "+standInState+"/"+mailboxTokenName)...); err != nil {
		return "", "", fmt.Errorf("reading the stand-in's mailbox token: %w", err)
	}
	if token == "" {
		return "", "", errors.New("the stand-in keeps an empty mailbox token")
	}
	return origin, token, nil
}

// startStandIn makes the stand-in's server once per label, starts this command on it as the stand-in, and returns its
// https origin once it serves under a certificate the nodes trust.
func startStandIn(ctx context.Context, in inputs) (string, error) {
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
	// go run puts its own toolchain's bin first on PATH, so "go" is the go that runs this command.
	build := exec.CommandContext(ctx, "go", "build", "-o", binary, ".")
	build.Env = append(os.Environ(), "GOOS=linux", "GOARCH=amd64", "CGO_ENABLED=0")
	if out, err := build.CombinedOutput(); err != nil {
		return "", fmt.Errorf("building the stand-in: %w: %s", err, bytes.TrimSpace(out))
	}
	reachFile, err := stageReachHosts(in, dir)
	if err != nil {
		return "", err
	}
	ssh := sshOptions(keyFile, filepath.Join(dir, "known_hosts"))
	remote := "root@" + host
	say("starting the stand-in for the platform on %s", host)
	steps := [][]string{
		append(append([]string{"ssh"}, ssh...), remote, "systemctl stop "+standInUnit+"; systemctl reset-failed "+standInUnit+
			"; install -d -m 700 "+standInState),
		append(append([]string{"scp"}, ssh...), binary, remote+":"+standInBinary),
		append(append([]string{"scp"}, ssh...), reachFile, remote+":"+standInReachHosts),
	}
	for _, step := range steps {
		if _, err := output(ctx, "", step[0], step[1:]...); err != nil {
			return "", err
		}
	}
	cache := certificateCacheDir(host)
	seeded, err := seedCertificate(ctx, ssh, remote, cache, time.Now())
	if err != nil {
		return "", fmt.Errorf("copying the certificate kept for %s onto the stand-in: %w", host, err)
	}
	if seeded {
		say("the stand-in serves the certificate this workstation keeps for %s", host)
	}
	shown, err := output(ctx, "", "ssh", append(ssh, remote, "journalctl -n 1 --show-cursor -o cat --no-pager")...)
	if err != nil {
		return "", err
	}
	cursor, err := standInCursor(shown)
	if err != nil {
		return "", err
	}
	if err := os.WriteFile(filepath.Join(dir, standInCursorFile), []byte(cursor), 0o600); err != nil {
		return "", err
	}
	if _, err := output(ctx, "", "ssh", append(ssh, remote, "systemd-run --unit="+standInUnit+" "+standInBinary+" "+standInCommand+
		" -label "+string(in.label)+" -run "+in.egress.String()+" -address "+host+" -state "+standInState+
		" -reach-hosts "+standInReachHosts)...); err != nil {
		return "", err
	}
	if err := awaitStandIn(ctx, ssh, remote, cursor); err != nil {
		return "", err
	}
	if err := cacheCertificate(ctx, ssh, remote, cache); err != nil {
		return "", fmt.Errorf("keeping the stand-in's certificate on this workstation: %w", err)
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

// certificateCacheDir keeps host's certificate outside every label's state, so a teardown leaves it for the next
// server Hetzner gives that address, since Let's Encrypt issues five certificates for one address a week.
func certificateCacheDir(host string) string {
	return filepath.Join(cacheBase(), "scratch-cluster-certificates", host)
}

// seedCertificate copies the certificate cached in cache onto the stand-in while it lasts past certificateMargin, and
// says whether it did.
func seedCertificate(ctx context.Context, ssh []string, remote, cache string, now time.Time) (bool, error) {
	cert, err := os.ReadFile(filepath.Join(cache, certificateName))
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !certificateLasts(cert, now) {
		return false, nil
	}
	if _, err := output(ctx, "", "ssh", append(slices.Clone(ssh), remote, "install -d -m 700 "+standInState)...); err != nil {
		return false, err
	}
	if _, err := output(ctx, "", "scp", append(slices.Clone(ssh), filepath.Join(cache, certificateName),
		filepath.Join(cache, certificateKeyName), remote+":"+standInState+"/")...); err != nil {
		return false, err
	}
	return true, nil
}

// cacheCertificate replaces cache with the certificate and key the stand-in serves, once they pair, readable by the
// user alone.
func cacheCertificate(ctx context.Context, ssh []string, remote, cache string) error {
	if err := os.MkdirAll(filepath.Dir(cache), 0o700); err != nil {
		return err
	}
	fetched, err := os.MkdirTemp(filepath.Dir(cache), ".fetching-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(fetched)
	if _, err := output(ctx, "", "scp", append(slices.Clone(ssh), remote+":"+path.Join(standInState, certificateName),
		remote+":"+path.Join(standInState, certificateKeyName), fetched+"/")...); err != nil {
		return err
	}
	cert, key := filepath.Join(fetched, certificateName), filepath.Join(fetched, certificateKeyName)
	for _, file := range []string{cert, key} {
		if err := os.Chmod(file, 0o600); err != nil {
			return err
		}
	}
	if _, err := tls.LoadX509KeyPair(cert, key); err != nil {
		return fmt.Errorf("the stand-in's certificate and key do not pair: %w", err)
	}
	if err := os.RemoveAll(cache); err != nil {
		return err
	}
	return os.Rename(fetched, cache)
}

func sshOptions(keyFile, knownHosts string) []string {
	return []string{"-i", keyFile, "-o", "IdentitiesOnly=yes", "-o", "BatchMode=yes", "-o", "ConnectionAttempts=" + sshAttempts,
		"-o", "StrictHostKeyChecking=accept-new", "-o", "UserKnownHostsFile=" + knownHosts}
}

// standInCursor reads the cursor journalctl --show-cursor prints after its last line, refusing one holding a quote,
// which would break the remote shell's quoting.
func standInCursor(shown string) (string, error) {
	lines := strings.Split(strings.TrimSpace(shown), "\n")
	cursor, found := strings.CutPrefix(lines[len(lines)-1], "-- cursor: ")
	if !found || cursor == "" || strings.Contains(cursor, "'") {
		return "", fmt.Errorf("the stand-in's journal showed no cursor: %s", strings.TrimSpace(shown))
	}
	return cursor, nil
}

// standInJournal reads the stand-in's lines after cursor, so a start never reads an earlier start's lines.
func standInJournal(cursor string, follow bool) string {
	command := "journalctl -u " + standInUnit + " --after-cursor='" + cursor + "' -o cat --no-pager"
	if follow {
		command += " -f"
	}
	return command
}

// awaitStandIn follows the stand-in's log from cursor until it serves, else names the line it stopped on or how the
// follow ended and what the log holds read once.
func awaitStandIn(ctx context.Context, ssh []string, remote, cursor string) error {
	waitCtx, cancel := context.WithTimeout(ctx, standInStart)
	defer cancel()
	follow := exec.CommandContext(waitCtx, "ssh", append(ssh, remote, standInJournal(cursor, true))...)
	var followErr bytes.Buffer
	follow.Stderr = &followErr
	stdout, err := follow.StdoutPipe()
	if err != nil {
		return err
	}
	if err := follow.Start(); err != nil {
		return err
	}
	lines := bufio.NewScanner(stdout)
	for lines.Scan() {
		line := lines.Text()
		say("stand-in: %s", line)
		switch {
		case strings.Contains(line, standInServing):
			_ = follow.Process.Kill()
			_ = follow.Wait()
			return nil
		case strings.Contains(line, "certificate:") || strings.Contains(line, "stopped:"):
			_ = follow.Process.Kill()
			_ = follow.Wait()
			return fmt.Errorf("the stand-in stopped: %s", line)
		}
	}
	scanErr := lines.Err()
	if scanErr != nil {
		_ = follow.Process.Kill()
	}
	ended := follow.Wait()
	var how string
	switch {
	case scanErr != nil:
		how = fmt.Sprintf("reading the followed log failed: %v", scanErr)
	case errors.Is(waitCtx.Err(), context.DeadlineExceeded):
		how = fmt.Sprintf("its log, followed for %s, showed no line saying it serves", standInStart)
	case ended != nil:
		how = fmt.Sprintf("following its log ended before it served, ssh exiting with %v: %s", ended, bytes.TrimSpace(followErr.Bytes()))
	default:
		how = fmt.Sprintf("following its log ended before it served, ssh exiting cleanly: %s", bytes.TrimSpace(followErr.Bytes()))
	}
	readCtx, cancelRead := context.WithTimeout(ctx, standInLogRead)
	defer cancelRead()
	once, err := output(readCtx, "", "ssh", append(ssh, remote, standInJournal(cursor, false))...)
	switch {
	case err != nil:
		return fmt.Errorf("the stand-in did not serve: %s; reading its log once after the wait failed: %w", how, err)
	case once == "":
		return fmt.Errorf("the stand-in did not serve: %s; the stand-in's log, read once after the wait, holds no line", how)
	}
	return fmt.Errorf("the stand-in did not serve: %s; the stand-in's log, read once after the wait, holds:\n%s", how, once)
}

// ensureStandInServer makes the stand-in's server, its firewall admitting SSH from the operator's address alone and
// HTTP and HTTPS from anywhere, since Let's Encrypt and the cluster's gateway call from addresses the run cannot know.
func ensureStandInServer(ctx context.Context, hc *hcloud.Client, in inputs, public []byte) (string, error) {
	labels := map[string]string{loopLabel: string(in.label)}
	if server, _, err := hc.Server.GetByName(ctx, standInName(in)); err != nil || server != nil {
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
	} else if err == nil {
		err = in.label.refuseForeign("firewall", firewall.Name, firewall.Labels)
	}
	if err != nil {
		return "", fmt.Errorf("the stand-in's firewall: %w", err)
	}
	say("making the stand-in's server %s as a %s", standInName(in), serverType)
	made, _, err := hc.Server.Create(ctx, hcloud.ServerCreateOpts{
		Name: standInName(in), ServerType: &hcloud.ServerType{Name: serverType}, Image: &hcloud.Image{Name: accessImage},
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
	cursor, err := os.ReadFile(filepath.Join(dir, standInCursorFile))
	if err != nil {
		say("reading where the stand-in's start began in its log: %v", err)
		return
	}
	log, err := output(ctx, "", "ssh", append(sshOptions(filepath.Join(dir, "access_ed25519"), filepath.Join(dir, "known_hosts")),
		"root@"+host, standInJournal(string(cursor), false)+" | sort | uniq -c")...)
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
