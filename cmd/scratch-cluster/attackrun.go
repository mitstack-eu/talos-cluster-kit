package main

import (
	"bufio"
	"cmp"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mitstack-eu/block-kit/helpers/egressnames"
	"github.com/mitstack-eu/block-kit/helpers/reportproof"
	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/report"
)

const (
	// attackSetWait outlasts a node report's interval, since the set names the copy's subject only once a report carried it.
	attackSetWait = report.Interval + 2*time.Minute
	// denyListWait outlasts a node report's interval, since a report brings a joined node's address to the deny list.
	denyListWait = report.Interval + 2*time.Minute
	// guardRolloutWait leaves room for each guard replica in turn to pull its image and start.
	guardRolloutWait = 5 * time.Minute
	// monitorSeconds outlasts every wait between the monitor's start and the bypass call's drop, since the monitor's clock
	// starts first.
	monitorSeconds   = int((monitorReadyWait + checkJobWait + dropAfterBypass + time.Minute) / time.Second)
	fetchRetryPause  = 5 * time.Second
	monitorReadyWait = 2 * time.Minute
	// monitorStarted is the line Cilium's monitor prints just before it connects to the agent, since it prints its
	// "Listening for events" line only when another reader, such as Hubble, already reads the agent's events.
	monitorStarted = "Press Ctrl-C to quit"
	// dropAfterBypass bounds the wait for the drop line after the bypass Job ends, since the run goes on at the line.
	dropAfterBypass   = 30 * time.Second
	registryWait      = 30 * time.Second
	otherAudience     = "scratch-attack-audience"
	foreignKeyBits    = 2048
	attackFileName    = "attack-reach-hosts"
	unsignedGuardName = "scratch-unsigned-guard"
	ciliumAgent       = "cilium-agent"
	// systemNamespace holds Cilium's agents and the run's packet capture, since Pod Security exempts it alone and the
	// kit's pod policies skip it.
	systemNamespace = "kube-system"
	ciliumRunVolume = "cilium-run"
	guardLogSlack   = time.Minute
)

// attackPrep is what the run readies before the guard's other proofs, so the token it lets expire ages meanwhile.
type attackPrep struct {
	targets attackTargets
	expired string
	expiry  time.Time
}

// prepareAttack makes the run's guard-only namespace with its copies' accounts and the names its Services answer, and
// mints the copy's token the attack carries once it expired.
func prepareAttack(ctx context.Context, in inputs, a *access, pods []guardPod) (attackPrep, error) {
	origin, err := url.Parse(in.platform)
	if err != nil {
		return attackPrep{}, fmt.Errorf("reading the stand-in's origin %s: %w", in.platform, err)
	}
	standIn, err := netip.ParseAddr(origin.Hostname())
	if err != nil || !standIn.Is4() {
		return attackPrep{}, fmt.Errorf("the attack calls the stand-in at its IPv4 address, and the stand-in serves at %s", origin.Hostname())
	}
	inCluster, err := netip.ParseAddr(pods[0].ip)
	if err != nil {
		return attackPrep{}, fmt.Errorf("reading the guard pod %s's address %q: %w", pods[0].name, pods[0].ip, err)
	}
	var list string
	if err := a.get(ctx, "/api/v1/nodes", &list); err != nil {
		return attackPrep{}, fmt.Errorf("listing the nodes: %w", err)
	}
	nodes, err := readClusterNodes([]byte(list))
	if err != nil {
		return attackPrep{}, err
	}
	targets := attackTargets{standIn: standIn, inCluster: inCluster, nodes: nodes}
	if err := applyAttackNamespace(ctx, in, a, targets); err != nil {
		return attackPrep{}, err
	}
	expired, err := requestAccountToken(ctx, a, attackNamespace, egressnames.CopyAccountPrefix+attackBlock, []string{egressnames.GuardAudience})
	if err != nil {
		return attackPrep{}, err
	}
	expiry, err := tokenExpiry(expired)
	if err != nil {
		return attackPrep{}, fmt.Errorf("reading when the copy's first token expires: %w", err)
	}
	if wait := time.Until(expiry); wait > 2*tokenLifetimeSeconds*time.Second {
		return attackPrep{}, fmt.Errorf("the API server minted the copy a token expiring in %s, longer than the run waits", wait.Round(time.Second))
	}
	say("made the guard-only namespace %s with the copies of %s and %s, %d answered names, and a copy token that expires at %s",
		attackNamespace, attackBlock, attackOtherBlock, len(attackAnswers(targets))+2, clock(expiry))
	return attackPrep{targets: targets, expired: expired, expiry: expiry}, nil
}

func applyAttackNamespace(ctx context.Context, in inputs, a *access, targets attackTargets) error {
	labels := map[string]string{loopLabel: string(in.label)}
	namespace := map[string]any{"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]any{"name": attackNamespace,
		"labels": map[string]string{loopLabel: string(in.label), egressnames.GuardOnlyNamespaceLabel: egressnames.GuardOnlyNamespaceValue}}}
	if err := a.apply(ctx, "/api/v1/namespaces/"+attackNamespace, namespace); err != nil {
		return fmt.Errorf("making the namespace %s: %w", attackNamespace, err)
	}
	base := "/api/v1/namespaces/" + attackNamespace
	accounts := map[string]map[string]string{
		egressnames.CopyAccountPrefix + attackBlock:      {loopLabel: string(in.label), egressnames.CopyBlockLabel: attackBlock},
		egressnames.CopyAccountPrefix + attackOtherBlock: {loopLabel: string(in.label), egressnames.CopyBlockLabel: attackOtherBlock},
		attackStrangerAccount:                            labels,
	}
	for name, accountLabels := range accounts {
		account := map[string]any{"apiVersion": "v1", "kind": "ServiceAccount", "automountServiceAccountToken": false,
			"metadata": map[string]any{"name": name, "namespace": attackNamespace, "labels": accountLabels}}
		if err := a.apply(ctx, base+"/serviceaccounts/"+name, account); err != nil {
			return fmt.Errorf("making the account %s: %w", name, err)
		}
	}
	for short, addrs := range attackAnswers(targets) {
		if err := a.apply(ctx, base+"/services/"+short, attackService(short)); err != nil {
			return fmt.Errorf("making the Service %s: %w", short, err)
		}
		slicePath := "/apis/discovery.k8s.io/v1/namespaces/" + attackNamespace + "/endpointslices/" + short
		if err := a.apply(ctx, slicePath, attackSlice(short, addrs)); err != nil {
			return fmt.Errorf("making the EndpointSlice %s: %w", short, err)
		}
	}
	return nil
}

func runAttack(ctx context.Context, in inputs, a *access, route reachRoute, j followedJournal, prep attackPrep) error {
	want := attackReachHosts(prep.targets)
	job, err := serveAttackSet(ctx, in, a, route, j, want)
	if err != nil {
		return err
	}
	deny, err := checkDenyList(ctx, a, prep.targets.nodes)
	errs := []error{err}
	if err := awaitGuardRollout(ctx, a, deny); err != nil {
		return errors.Join(append(errs, err)...)
	}
	pods, err := guardPods(ctx, a)
	if err != nil {
		return errors.Join(append(errs, err)...)
	}
	if prep.targets, err = refreshInCluster(ctx, a, prep.targets, pods[0]); err != nil {
		return errors.Join(append(errs, err)...)
	}
	errs = append(errs, followAndJudge(ctx, j, grownSetWait, func(lines []standInLine) ([]string, error) {
		return judgeServedVersion(lines, podNames(pods), job.Version)
	}))
	policy, err := attackLookupPolicy(in, job)
	if err != nil {
		return errors.Join(append(errs, err)...)
	}
	policyPath := "/apis/cilium.io/v2/namespaces/" + components.EgressGuardNamespace + "/ciliumnetworkpolicies/" + attackLookupPolicyName
	if err := a.apply(ctx, policyPath, policy); err != nil {
		return errors.Join(append(errs, fmt.Errorf("letting the guard look up the attack's names: %w", err))...)
	}
	defer func() { reportDelete(ctx, a, policyPath, "the run's policy "+attackLookupPolicyName) }()
	say("let the guard look up and reach the attack's names by exact name, as the policy writer renders a set's policy")
	errs = append(errs, attackGuardPod(ctx, in, a, prep, pods[0]), checkTokenCapture(ctx, in, a, pods), checkNoMatchPattern(ctx, a),
		checkBypassDrop(ctx, in, a, pods[0], prep.targets.standIn), checkUnsignedGuard(ctx, a))
	return errors.Join(errs...)
}

// refreshInCluster points the pod-address name at pod, since the guard's rollout may have replaced the pod it answered.
func refreshInCluster(ctx context.Context, a *access, t attackTargets, pod guardPod) (attackTargets, error) {
	addr, err := netip.ParseAddr(pod.ip)
	if err != nil {
		return t, fmt.Errorf("reading the guard pod %s's address %q: %w", pod.name, pod.ip, err)
	}
	if addr == t.inCluster {
		return t, nil
	}
	t.inCluster = addr
	const short = "in-cluster"
	slicePath := "/apis/discovery.k8s.io/v1/namespaces/" + attackNamespace + "/endpointslices/" + short
	if err := a.apply(ctx, slicePath, attackSlice(short, attackAnswers(t)[short])); err != nil {
		return t, fmt.Errorf("pointing %s at the guard pod %s: %w", attackHost(short), pod.name, err)
	}
	say("pointed %s at the running guard pod %s, %s", attackHost(short), pod.name, addr)
	return t, nil
}

func reportDelete(ctx context.Context, a *access, path, what string) {
	if err := a.do(ctx, http.MethodDelete, path, nil, nil); err != nil {
		say("deleting %s: %v", what, err)
		return
	}
	say("deleted %s", what)
}

// serveAttackSet fetches the set as the guard does, since a node report must first bring the copy's account.
func serveAttackSet(ctx context.Context, in inputs, a *access, route reachRoute, j followedJournal, want reachHosts) (report.ReachJob, error) {
	baseFile := in.reachHosts
	if in.reachHostsNext != "" {
		baseFile = in.reachHostsNext
	}
	base, err := readReachHostsFile(baseFile)
	if err != nil {
		return report.ReachJob{}, fmt.Errorf("%s: %w", baseFile, err)
	}
	file := filepath.Join(stateDir(in.label), attackFileName)
	if err := os.WriteFile(file, []byte(formatReachHosts(mergeReachHosts(base, want))), 0o600); err != nil {
		return report.ReachJob{}, fmt.Errorf("writing the attack's hosts file: %w", err)
	}
	if err := handReachHosts(ctx, j, file); err != nil {
		return report.ReachJob{}, err
	}
	say("handed the stand-in %s, the run's hosts with the attack's added", file)
	token, err := requestAccountToken(ctx, a, components.EgressGuardNamespace, components.EgressGuardName, []string{report.ReachAudience})
	if err != nil {
		return report.ReachJob{}, err
	}
	return awaitAttackSet(ctx, route, token, want, attackSetWait, fetchRetryPause)
}

// awaitAttackSet asks past a set that lacks the copy at once, since the stand-in holds a fetch naming its current version
// until the set changes.
func awaitAttackSet(ctx context.Context, route reachRoute, token string, want reachHosts, wait, pause time.Duration) (report.ReachJob, error) {
	deadline := time.Now().Add(wait)
	after, last := "", errors.New("no fetch ran")
	for time.Now().Before(deadline) {
		code, job, err := route.fetch(ctx, token, after)
		switch {
		case err != nil:
			last = err
		case code != http.StatusOK:
			last = fmt.Errorf("the reach route answered %d", code)
		default:
			if last = judgeAttackSet(job, want); last == nil {
				say("the stand-in serves the attack's set %s, each attack block under its copy's subject", job.Version)
				return job, nil
			}
			after = job.Version
			continue
		}
		select {
		case <-time.After(pause):
		case <-ctx.Done():
			return report.ReachJob{}, ctx.Err()
		}
	}
	return report.ReachJob{}, fmt.Errorf("within %s the stand-in never served the attack's set: %w", wait, last)
}

func handReachHosts(ctx context.Context, j followedJournal, file string) error {
	if _, err := output(ctx, "", "scp", append(slices.Clone(j.ssh), file, j.remote+":"+standInReachHosts)...); err != nil {
		return fmt.Errorf("copying %s onto the stand-in: %w", file, err)
	}
	if _, err := output(ctx, "", "ssh", append(slices.Clone(j.ssh), j.remote, "systemctl kill --signal=HUP "+standInUnit)...); err != nil {
		return fmt.Errorf("asking the stand-in to serve %s: %w", file, err)
	}
	return nil
}

// checkDenyList waits until the guard's deny list names every node address, says which node joined after the guard, and
// returns the list it read last.
func checkDenyList(ctx context.Context, a *access, nodes []clusterNode) (string, error) {
	var deployment struct {
		Metadata struct {
			CreationTimestamp time.Time `json:"creationTimestamp"`
		} `json:"metadata"`
	}
	if err := a.get(ctx, "/apis/apps/v1/namespaces/"+components.EgressGuardNamespace+"/deployments/"+components.EgressGuardName,
		&deployment); err != nil {
		return "", fmt.Errorf("reading when the guard's Deployment was made: %w", err)
	}
	started := deployment.Metadata.CreationTimestamp.UTC()
	type configMap struct {
		Data map[string]string `json:"data"`
	}
	path := "/api/v1/namespaces/" + components.EgressGuardNamespace + "/configmaps"
	watched := a.watch(ctx, path, "guard's ConfigMap", components.EgressGuardName, denyListWait, func(object json.RawMessage) (bool, error) {
		var cm configMap
		if err := json.Unmarshal(object, &cm); err != nil {
			return false, err
		}
		_, err := judgeDenyList(cm.Data[components.EgressGuardDenyKey], nodes, started)
		return err == nil, nil
	})
	var cm configMap
	if err := a.get(ctx, path+"/"+components.EgressGuardName, &cm); err != nil {
		return "", errors.Join(watched, fmt.Errorf("reading the guard's ConfigMap: %w", err))
	}
	deny := cm.Data[components.EgressGuardDenyKey]
	lines, err := judgeDenyList(deny, nodes, started)
	sayAll(lines)
	if err != nil {
		return deny, errors.Join(err, watched)
	}
	return deny, nil
}

// awaitGuardRollout waits until every replica of the guard runs the template naming deny's digest, since the policy
// writer restarts the guard only after it writes the list.
func awaitGuardRollout(ctx context.Context, a *access, deny string) error {
	path := "/apis/apps/v1/namespaces/" + components.EgressGuardNamespace + "/deployments"
	return a.watch(ctx, path, "guard's Deployment", components.EgressGuardName, guardRolloutWait, func(object json.RawMessage) (bool, error) {
		return guardRolledOut(object, deny)
	})
}

// guardRolledOut passes once the Deployment's template names deny's digest and every replica runs that template.
func guardRolledOut(object json.RawMessage, deny string) (bool, error) {
	var d struct {
		Metadata struct {
			Generation int64 `json:"generation"`
		} `json:"metadata"`
		Spec struct {
			Replicas int `json:"replicas"`
			Template struct {
				Metadata struct {
					Annotations map[string]string `json:"annotations"`
				} `json:"metadata"`
			} `json:"template"`
		} `json:"spec"`
		Status struct {
			ObservedGeneration int64 `json:"observedGeneration"`
			Replicas           int   `json:"replicas"`
			UpdatedReplicas    int   `json:"updatedReplicas"`
			ReadyReplicas      int   `json:"readyReplicas"`
			AvailableReplicas  int   `json:"availableReplicas"`
		} `json:"status"`
	}
	if err := json.Unmarshal(object, &d); err != nil {
		return false, err
	}
	sum := sha256.Sum256([]byte(deny))
	s := d.Status
	return d.Spec.Template.Metadata.Annotations[report.DenyDigestAnnotation] == hex.EncodeToString(sum[:]) &&
		s.ObservedGeneration >= d.Metadata.Generation && s.Replicas == d.Spec.Replicas && s.UpdatedReplicas == d.Spec.Replicas &&
		s.ReadyReplicas == d.Spec.Replicas && s.AvailableReplicas == d.Spec.Replicas, nil
}

func countersScript() string {
	return fmt.Sprintf("set -o pipefail\ncurl -sS --max-time %d http://127.0.0.1:%d/metrics | grep '^%s{'\n", probeSeconds,
		components.EgressGuardMetricsPort, egressnames.RefusedTunnelsMetric)
}

// attackGuardPod runs the attack through pod and judges its answers, log lines and counts, starting only once the copy's
// first token expired past the guard's leeway, so the expired case carries a token the guard once took.
func attackGuardPod(ctx context.Context, in inputs, a *access, prep attackPrep, pod guardPod) error {
	if err := waitUntil(ctx, prep.expiry.Add(reportproof.Leeway+holdSlack)); err != nil {
		return err
	}
	tokens, err := attackTokens(ctx, a, prep.expired)
	if err != nil {
		return err
	}
	secretPath := "/api/v1/namespaces/" + attackNamespace + "/secrets/" + attackTokensSecret
	labels := map[string]string{loopLabel: string(in.label)}
	secret := map[string]any{"apiVersion": "v1", "kind": "Secret", "type": "Opaque", "stringData": tokens,
		"metadata": map[string]any{"name": attackTokensSecret, "namespace": attackNamespace, "labels": labels}}
	if err := a.apply(ctx, secretPath, secret); err != nil {
		return fmt.Errorf("handing the attack its tokens: %w", err)
	}
	defer func() { reportDelete(ctx, a, secretPath, "the attack's tokens") }()
	before, err := runEphemeralProbe(ctx, a, pod.name, probeName(in, "attack-before"), in.toolsImage, countersScript())
	if err != nil {
		return fmt.Errorf("reading the guard pod %s's counters before the attack: %w", pod.name, err)
	}
	name := probeName(in, "attack")
	cases := attackCases(name, prep.targets)
	started := time.Now()
	guard := net.JoinHostPort(pod.ip, strconv.Itoa(components.EgressGuardPort))
	podLog, err := a.runJob(ctx, attackNamespace, name, attackJob(in, name, attackScript(guard, attackTokensDir, cases),
		egressnames.CopyAccountPrefix+attackBlock, "", true))
	if err != nil {
		return fmt.Errorf("%w; the attack printed:\n%s", err, podLog)
	}
	after, err := runEphemeralProbe(ctx, a, pod.name, probeName(in, "attack-after"), in.toolsImage, countersScript())
	if err != nil {
		return fmt.Errorf("reading the guard pod %s's counters after the attack: %w", pod.name, err)
	}
	pods := "/api/v1/namespaces/" + components.EgressGuardNamespace + "/pods/"
	var guardLog string
	since := url.QueryEscape(started.Add(-guardLogSlack).UTC().Format(time.RFC3339))
	if err := a.get(ctx, pods+pod.name+"/log?sinceTime="+since, &guardLog); err != nil {
		return fmt.Errorf("reading the guard pod %s's log: %w", pod.name, err)
	}
	lines, attacked := judgeAttack(cases, attackReading{pod: podLog, guard: guardLog, before: before, after: after})
	for _, line := range lines {
		say("guard pod %s: %s", pod.name, line)
	}
	return errors.Join(attacked, checkTokensAbsent(ctx, a, tokens))
}

func waitUntil(ctx context.Context, at time.Time) error {
	wait := time.Until(at)
	if wait <= 0 {
		return nil
	}
	say("waiting %s, until the copy's first token expired past the guard's leeway", wait.Round(time.Second))
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// attackTokens are the tokens the attack carries, by the file name its script reads each from.
func attackTokens(ctx context.Context, a *access, expired string) (map[string]string, error) {
	copyAccount := egressnames.CopyAccountPrefix + attackBlock
	tokens := map[string]string{"expired": expired}
	for name, request := range map[string]struct {
		account  string
		audience string
	}{
		"copy":     {copyAccount, egressnames.GuardAudience},
		"audience": {copyAccount, otherAudience},
		"stranger": {attackStrangerAccount, egressnames.GuardAudience},
	} {
		token, err := requestAccountToken(ctx, a, attackNamespace, request.account, []string{request.audience})
		if err != nil {
			return nil, err
		}
		tokens[name] = token
	}
	key, err := rsa.GenerateKey(rand.Reader, foreignKeyBits)
	if err != nil {
		return nil, err
	}
	if tokens["foreign"], err = foreignToken(tokens["copy"], key, time.Now()); err != nil {
		return nil, fmt.Errorf("signing the foreign token: %w", err)
	}
	return tokens, nil
}

// checkTokensAbsent reads a restarted container's previous log too, since a token logged before the restart sits there.
func checkTokensAbsent(ctx context.Context, a *access, tokens map[string]string) error {
	pods, err := guardPods(ctx, a)
	if err != nil {
		return err
	}
	logs := map[string]string{}
	for _, p := range pods {
		path := "/api/v1/namespaces/" + components.EgressGuardNamespace + "/pods/" + p.name + "/log"
		var log string
		if err := a.get(ctx, path, &log); err != nil {
			return fmt.Errorf("reading the guard pod %s's log: %w", p.name, err)
		}
		logs[p.name] = log
		if p.restarts == 0 {
			continue
		}
		var previous string
		if err := a.get(ctx, path+"?previous=true", &previous); err != nil {
			return fmt.Errorf("reading the guard pod %s's log from before its restart: %w", p.name, err)
		}
		logs[p.name+" before its restart"] = previous
	}
	lines, err := judgeTokensAbsent(logs, tokens)
	sayAll(lines)
	return err
}

func checkNoMatchPattern(ctx context.Context, a *access) error {
	var list struct {
		Items []json.RawMessage `json:"items"`
	}
	if err := a.get(ctx, "/apis/cilium.io/v2/namespaces/"+components.EgressGuardNamespace+"/ciliumnetworkpolicies", &list); err != nil {
		return fmt.Errorf("listing the guard's policies: %w", err)
	}
	policies := map[string]json.RawMessage{}
	for _, item := range list.Items {
		var meta struct {
			Metadata struct {
				Name string `json:"name"`
			} `json:"metadata"`
		}
		if err := json.Unmarshal(item, &meta); err != nil {
			return err
		}
		policies[meta.Metadata.Name] = item
	}
	var flows string
	if err := a.get(ctx, "/apis/cilium.io/v2/ciliumclusterwidenetworkpolicies/"+components.EgressGuardFlowsName, &flows); err != nil {
		return fmt.Errorf("reading the guard-only flows: %w", err)
	}
	policies[components.EgressGuardFlowsName] = json.RawMessage(flows)
	lines, err := judgeNoMatchPattern(policies)
	sayAll(lines)
	return err
}

// attackJob pins the pod to node when one is given, since the drop monitor reads only that node's Cilium agent.
func attackJob(in inputs, name, script, account, node string, withTokens bool) map[string]any {
	tokens := ""
	if withTokens {
		tokens = attackTokensSecret
	}
	labels, spec := attackPodSpec(in, script, account, node, tokens)
	return map[string]any{"apiVersion": "batch/v1", "kind": "Job",
		"metadata": map[string]any{"name": name, "namespace": attackNamespace, "labels": labels},
		"spec": map[string]any{"backoffLimit": 0, "ttlSecondsAfterFinished": probeJobTTLSeconds,
			"template": map[string]any{"metadata": map[string]any{"labels": labels}, "spec": spec}}}
}

// attackPodSpec runs script restricted under account, mounting the Secret tokens at the attack's tokens folder when one
// is named.
func attackPodSpec(in inputs, script, account, node, tokens string) (map[string]string, map[string]any) {
	labels := map[string]string{loopLabel: string(in.label), appLabel: attackBlock}
	podIP := map[string]any{"name": "POD_IP", "valueFrom": map[string]any{"fieldRef": map[string]string{"fieldPath": "status.podIP"}}}
	container := map[string]any{"name": "attack", "image": in.toolsImage, "command": []string{"bash", "-c", script},
		"securityContext": restrictedContext(), "env": []any{podIP},
		"resources": map[string]any{"limits": map[string]string{"cpu": "200m", "memory": "64Mi"},
			"requests": map[string]string{"cpu": "10m", "memory": "32Mi"}}}
	spec := map[string]any{"restartPolicy": "Never", "serviceAccountName": account, "automountServiceAccountToken": false,
		"containers": []any{container}}
	if tokens != "" {
		container["volumeMounts"] = []any{map[string]any{"name": "tokens", "mountPath": attackTokensDir, "readOnly": true}}
		spec["volumes"] = []any{map[string]any{"name": "tokens", "secret": map[string]any{"secretName": tokens}}}
	}
	if node != "" {
		spec["nodeName"] = node
	}
	return labels, spec
}

// agentContainer is the Cilium agent's image and where it mounts its run directory, which holds its monitor's socket.
type agentContainer struct {
	image, runPath string
}

func agentOf(pod []byte) (agentContainer, error) {
	var p struct {
		Spec struct {
			Containers []struct {
				Name         string `json:"name"`
				Image        string `json:"image"`
				VolumeMounts []struct {
					Name      string `json:"name"`
					MountPath string `json:"mountPath"`
				} `json:"volumeMounts"`
			} `json:"containers"`
		} `json:"spec"`
	}
	if err := json.Unmarshal(pod, &p); err != nil {
		return agentContainer{}, fmt.Errorf("reading the Cilium pod: %w", err)
	}
	for _, c := range p.Spec.Containers {
		if c.Name != ciliumAgent {
			continue
		}
		for _, m := range c.VolumeMounts {
			if m.Name == ciliumRunVolume {
				return agentContainer{image: c.Image, runPath: m.MountPath}, nil
			}
		}
		return agentContainer{}, fmt.Errorf("the container %s mounts no %s", ciliumAgent, ciliumRunVolume)
	}
	return agentContainer{}, fmt.Errorf("the pod runs no container %s", ciliumAgent)
}

// monitorProbe is the patch adding a container that prints the drops Cilium's agent sees for seconds.
func monitorProbe(name string, agent agentContainer, seconds int) map[string]any {
	return map[string]any{"spec": map[string]any{"ephemeralContainers": []any{map[string]any{
		"name": name, "image": agent.image,
		"command":         []string{"timeout", strconv.Itoa(seconds), "cilium-dbg", "monitor", "--type", "drop"},
		"securityContext": map[string]any{"runAsUser": 0},
		"volumeMounts":    []any{map[string]any{"name": ciliumRunVolume, "mountPath": agent.runPath}},
	}}}}
}

// bypassScript calls standIn straight, past the guard, and prints the pod's address and the call's answer.
func bypassScript(standIn netip.Addr) string {
	return fmt.Sprintf(`echo "pod $POD_IP"
out=$(curl -s -o /dev/null --max-time %d -w '%%{http_code}' https://%s/)
echo "bypass $out $?"
`, probeSeconds, net.JoinHostPort(standIn.String(), httpsPort))
}

// checkBypassDrop follows Cilium's drop monitor on the node of pod while a pod of the attack's namespace on that node
// calls the stand-in past the guard, and judges the call and the drop.
func checkBypassDrop(ctx context.Context, in inputs, a *access, pod guardPod, standIn netip.Addr) error {
	if pod.node == "" {
		return fmt.Errorf("the guard pod %s names no node", pod.name)
	}
	cilium, agent, err := ciliumAgentOn(ctx, a, pod.node)
	if err != nil {
		return err
	}
	agents := "/api/v1/namespaces/" + systemNamespace + "/pods"
	monitor := probeName(in, "drop-monitor")
	if err := a.send(ctx, http.MethodPatch, agents+"/"+cilium+"/ephemeralcontainers", "application/strategic-merge-patch+json",
		monitorProbe(monitor, agent, monitorSeconds), nil); err != nil {
		return fmt.Errorf("adding the drop monitor to the Cilium pod %s: %w", cilium, err)
	}
	if err := awaitEphemeralStarted(ctx, a, agents, cilium, monitor); err != nil {
		return err
	}
	stream, cancel := context.WithCancel(ctx)
	defer cancel()
	log := followLog(stream, a, agents+"/"+cilium+"/log?follow=true&container="+url.QueryEscape(monitor))
	state := func() string {
		var agentPod json.RawMessage
		if err := a.get(ctx, agents+"/"+cilium, &agentPod); err != nil {
			return "unknown, since reading the pod failed: " + err.Error()
		}
		return ephemeralState(agentPod, monitor)
	}
	if err := awaitMonitorStarted(log, state, monitorReadyWait); err != nil {
		return err
	}
	name := probeName(in, "bypass")
	bypass, err := a.runJob(ctx, attackNamespace, name, attackJob(in, name, bypassScript(standIn), "default", pod.node, false))
	if err != nil {
		return fmt.Errorf("%w; the bypass pod printed:\n%s", err, bypass)
	}
	awaitDrop(log, bypass, standIn, dropAfterBypass)
	stopped := stopFollow(cancel, log.ended)
	out, err := judgeBypassDrop(bypass, log.lines(), standIn)
	sayAll(out)
	if err != nil && stopped != nil {
		return errors.Join(err, stopped)
	}
	return err
}

// ciliumAgentOn finds the one Cilium agent pod on node, by name, with its agent container.
func ciliumAgentOn(ctx context.Context, a *access, node string) (string, agentContainer, error) {
	var list struct {
		Items []json.RawMessage `json:"items"`
	}
	query := "?labelSelector=" + url.QueryEscape("k8s-app=cilium") + "&fieldSelector=" + url.QueryEscape("spec.nodeName="+node)
	if err := a.get(ctx, "/api/v1/namespaces/"+systemNamespace+"/pods"+query, &list); err != nil {
		return "", agentContainer{}, fmt.Errorf("finding the Cilium agent on the node %s: %w", node, err)
	}
	if len(list.Items) != 1 {
		return "", agentContainer{}, fmt.Errorf("the node %s runs %d Cilium agents, want 1", node, len(list.Items))
	}
	var meta struct {
		Metadata struct {
			Name string `json:"name"`
		} `json:"metadata"`
	}
	if err := json.Unmarshal(list.Items[0], &meta); err != nil {
		return "", agentContainer{}, err
	}
	agent, err := agentOf(list.Items[0])
	return meta.Metadata.Name, agent, err
}

// awaitDrop returns once the monitor's log holds the drop of the bypass call, the log ends, or wait passes, and leaves
// judging what the log holds to judgeBypassDrop.
func awaitDrop(log monitorLog, bypass string, standIn netip.Addr, wait time.Duration) {
	podIP, _ := bypassAnswer(bypass)
	if podIP == "" {
		return
	}
	target := net.JoinHostPort(standIn.String(), httpsPort)
	limit := time.After(wait)
	for {
		// The next line's signal is taken before the lines are read, so a line read in between still wakes the wait.
		grew := log.grew()
		if dropOf(log.lines(), podIP, target) >= 0 {
			return
		}
		select {
		case <-grew:
		case <-log.stopped:
			return
		case <-limit:
			return
		}
	}
}

func awaitMonitorStarted(log monitorLog, state func() string, wait time.Duration) error {
	select {
	case <-log.started:
		return nil
	case err := <-log.ended:
		// followLog closes started before its stream ends, so a start line it read is visible here.
		select {
		case <-log.started:
			return nil
		default:
		}
		why := "with no error"
		if err != nil {
			why = "with " + err.Error()
		}
		return fmt.Errorf("the drop monitor's log ended %s before it printed %q; %s", why, monitorStarted, printedBy(log))
	case <-time.After(wait):
		return fmt.Errorf("the drop monitor never printed %q within %s; its container is %s; %s", monitorStarted, wait, state(),
			printedBy(log))
	}
}

func printedBy(log monitorLog) string {
	lines := log.lines()
	if len(lines) == 0 {
		return "it printed nothing"
	}
	return "it printed:\n" + strings.Join(lines, "\n")
}

// ephemeralStatus is what a pod's status reports of one of its ephemeral containers.
type ephemeralStatus struct {
	Name  string `json:"name"`
	State struct {
		Running *struct {
			StartedAt string `json:"startedAt"`
		} `json:"running"`
		Waiting *struct {
			Reason  string `json:"reason"`
			Message string `json:"message"`
		} `json:"waiting"`
		Terminated *struct {
			ExitCode int    `json:"exitCode"`
			Reason   string `json:"reason"`
			Message  string `json:"message"`
		} `json:"terminated"`
	} `json:"state"`
}

func ephemeralStatuses(pod []byte) ([]ephemeralStatus, error) {
	var p struct {
		Status struct {
			EphemeralContainerStatuses []ephemeralStatus `json:"ephemeralContainerStatuses"`
		} `json:"status"`
	}
	err := json.Unmarshal(pod, &p)
	return p.Status.EphemeralContainerStatuses, err
}

func ephemeralState(pod []byte, name string) string {
	statuses, err := ephemeralStatuses(pod)
	if err != nil {
		return "unknown, since reading the pod failed: " + err.Error()
	}
	for _, c := range statuses {
		switch {
		case c.Name != name:
		case c.State.Running != nil:
			return "running since " + c.State.Running.StartedAt
		case c.State.Waiting != nil:
			return fmt.Sprintf("waiting: %s: %s", c.State.Waiting.Reason, c.State.Waiting.Message)
		case c.State.Terminated != nil:
			t := c.State.Terminated
			return fmt.Sprintf("ended with exit code %d: %s: %s", t.ExitCode, t.Reason, t.Message)
		default:
			return "listed with no state"
		}
	}
	return "unknown, since the pod lists no status for the container " + name
}

// stopFollow treats the cancellation it causes as a clean end, so only a stream that ended on its own reports.
func stopFollow(cancel context.CancelFunc, followed <-chan error) error {
	select {
	case err := <-followed:
		if err == nil {
			return errors.New("the drop monitor's log ended before the run stopped it, so its timeout may have run out")
		}
		return fmt.Errorf("the drop monitor's log broke off before the run stopped it: %w", err)
	default:
	}
	cancel()
	if err := <-followed; err != nil && !errors.Is(err, context.Canceled) {
		return fmt.Errorf("the drop monitor's log broke off: %w", err)
	}
	return nil
}

func awaitEphemeralStarted(ctx context.Context, a *access, pods, pod, name string) error {
	return a.watch(ctx, pods, "container "+name+" in the pod "+pod, pod, monitorReadyWait, func(object json.RawMessage) (bool, error) {
		statuses, err := ephemeralStatuses(object)
		if err != nil {
			return false, err
		}
		for _, c := range statuses {
			switch {
			case c.Name != name:
			case c.State.Terminated != nil:
				return true, fmt.Errorf("the container %s ended before it ran: %s", name, c.State.Terminated.Reason)
			case c.State.Running != nil:
				return true, nil
			}
		}
		return false, nil
	})
}

// monitorLog is what followLog read of a log so far, a channel closed once a line says the monitor started, one that
// carries why the stream ended, nil when it ended cleanly, and one closed once it ended. grew gives a channel closed
// when the next line is read.
type monitorLog struct {
	lines   func() []string
	started <-chan struct{}
	ended   <-chan error
	stopped <-chan struct{}
	grew    func() <-chan struct{}
}

// followLog reads the log at path in the background until the API server ends the stream or ctx does.
func followLog(ctx context.Context, a *access, path string) monitorLog {
	var mu sync.Mutex
	var read []string
	next := make(chan struct{})
	started, ended, stopped := make(chan struct{}), make(chan error, 1), make(chan struct{})
	stream := func() error {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, a.base+path, nil)
		if err != nil {
			return err
		}
		resp, err := (&http.Client{Transport: a.kube.Transport}).Do(req)
		if err != nil {
			return err
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
			return fmt.Errorf("GET %s answered %d: %s", path, resp.StatusCode, strings.TrimSpace(string(body)))
		}
		heard := false
		scanner := bufio.NewScanner(resp.Body)
		for scanner.Scan() {
			mu.Lock()
			read = append(read, scanner.Text())
			close(next)
			next = make(chan struct{})
			mu.Unlock()
			if !heard && strings.Contains(scanner.Text(), monitorStarted) {
				heard = true
				close(started)
			}
		}
		return scanner.Err()
	}
	go func() {
		ended <- stream()
		close(ended)
		close(stopped)
	}()
	lines := func() []string {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(read)
	}
	grew := func() <-chan struct{} {
		mu.Lock()
		defer mu.Unlock()
		return next
	}
	return monitorLog{lines: lines, started: started, ended: ended, stopped: stopped, grew: grew}
}

// checkUnsignedGuard asks the API server, in a dry run, for a guard pod at an unsigned digest of the guard's repository
// beside one at the guard's own, and judges the signature policy's answers.
func checkUnsignedGuard(ctx context.Context, a *access) error {
	repo := components.EgressGuardSigner.Repository
	var deployment string
	if err := a.get(ctx, "/apis/apps/v1/namespaces/"+components.EgressGuardNamespace+"/deployments/"+components.EgressGuardName,
		&deployment); err != nil {
		return fmt.Errorf("reading the guard's Deployment: %w", err)
	}
	image, err := guardImageOf([]byte(deployment), repo)
	if err != nil {
		return err
	}
	bundle, err := referrerDigest(ctx, &http.Client{Timeout: registryWait}, image)
	if err != nil {
		return fmt.Errorf("finding an unsigned digest in %s: %w", repo, err)
	}
	dryRun := func(ref string) error {
		pod, err := unsignedGuardPod([]byte(deployment), repo, ref)
		if err != nil {
			return err
		}
		return a.do(ctx, http.MethodPost, "/api/v1/namespaces/"+components.EgressGuardNamespace+"/pods?dryRun=All", pod, nil)
	}
	say("the first manifest referring to the guard's image %s is %s, a digest of the same repository the run asks for unsigned",
		image.Ref(), bundle)
	lines, err := judgeSignature(dryRun(image.Name+"@"+bundle), dryRun(image.Ref()), repo)
	sayAll(lines)
	return err
}

func guardImageOf(deployment []byte, repo string) (components.Image, error) {
	var d struct {
		Spec struct {
			Template struct {
				Spec struct {
					Containers []struct {
						Image string `json:"image"`
					} `json:"containers"`
				} `json:"spec"`
			} `json:"template"`
		} `json:"spec"`
	}
	if err := json.Unmarshal(deployment, &d); err != nil {
		return components.Image{}, fmt.Errorf("reading the guard's Deployment: %w", err)
	}
	for _, c := range d.Spec.Template.Spec.Containers {
		if image, err := components.ParseImage(c.Image); err == nil && image.Name == repo {
			return image, nil
		}
	}
	return components.Image{}, fmt.Errorf("the guard's Deployment runs no image of %s by tag and digest", repo)
}

// manifestTypes are the manifest kinds a registry may answer for an image or its signature bundle's index.
var manifestTypes = strings.Join([]string{"application/vnd.oci.image.index.v1+json", "application/vnd.oci.image.manifest.v1+json",
	"application/vnd.docker.distribution.manifest.list.v2+json", "application/vnd.docker.distribution.manifest.v2+json"}, ", ")

// referrerDigest is the digest of the first manifest referring to image, read from the registry's referrers route, or
// from the tag cosign writes in its place on a registry that lacks or refuses that route.
func referrerDigest(ctx context.Context, client *http.Client, image components.Image) (string, error) {
	repo := strings.TrimPrefix(image.Name, image.Registry()+"/")
	base := "https://" + image.Registry() + "/v2/" + repo
	reg := registry{client: client}
	var errs []error
	for _, path := range []string{"/referrers/" + image.Digest, "/manifests/" + strings.Replace(image.Digest, ":", "-", 1)} {
		var index struct {
			Manifests []struct {
				Digest string `json:"digest"`
			} `json:"manifests"`
		}
		found, err := reg.get(ctx, base+path, &index)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if found && len(index.Manifests) > 0 {
			return index.Manifests[0].Digest, nil
		}
	}
	return "", errors.Join(append([]error{fmt.Errorf("the registry holds no manifest referring to %s", image.Ref())}, errs...)...)
}

// registry reads a registry's manifests anonymously, taking the pull token its challenge names.
type registry struct {
	client *http.Client
	token  string
}

var challengeParam = regexp.MustCompile(`(\w+)="([^"]*)"`)

// get reads the manifest at target into into, reporting a manifest the registry does not hold as not found.
func (r *registry) get(ctx context.Context, target string, into any) (bool, error) {
	for attempt := 0; attempt < 2; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
		if err != nil {
			return false, err
		}
		req.Header.Set("Accept", manifestTypes)
		if r.token != "" {
			req.Header.Set("Authorization", "Bearer "+r.token)
		}
		resp, err := r.client.Do(req)
		if err != nil {
			return false, err
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		_ = resp.Body.Close()
		if err != nil {
			return false, err
		}
		switch {
		case resp.StatusCode == http.StatusUnauthorized && attempt == 0:
			if err := r.authorize(ctx, resp.Header.Get("WWW-Authenticate")); err != nil {
				return false, err
			}
		case resp.StatusCode == http.StatusNotFound:
			return false, nil
		case resp.StatusCode != http.StatusOK:
			return false, fmt.Errorf("GET %s answered %d", target, resp.StatusCode)
		default:
			return true, json.Unmarshal(body, into)
		}
	}
	return false, fmt.Errorf("GET %s refused the registry's own pull token", target)
}

func (r *registry) authorize(ctx context.Context, challenge string) error {
	scheme, params, _ := strings.Cut(challenge, " ")
	if !strings.EqualFold(scheme, "Bearer") {
		return fmt.Errorf("the registry asks for %q, not a bearer token", scheme)
	}
	values := map[string]string{}
	for _, m := range challengeParam.FindAllStringSubmatch(params, -1) {
		values[m[1]] = m[2]
	}
	realm, err := url.Parse(values["realm"])
	if err != nil || realm.Scheme != "https" {
		return fmt.Errorf("the registry's token realm %q is no https address", values["realm"])
	}
	query := realm.Query()
	for _, key := range []string{"service", "scope"} {
		if values[key] != "" {
			query.Set(key, values[key])
		}
	}
	realm.RawQuery = query.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, realm.String(), nil)
	if err != nil {
		return err
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	var answer struct {
		Token       string `json:"token"`
		AccessToken string `json:"access_token"`
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("the registry's token realm answered %d", resp.StatusCode)
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&answer); err != nil {
		return err
	}
	r.token = cmp.Or(answer.Token, answer.AccessToken)
	if r.token == "" {
		return errors.New("the registry's token realm answered no token")
	}
	return nil
}

func unsignedGuardPod(deployment []byte, repo, image string) (map[string]any, error) {
	var d struct {
		Spec struct {
			Template struct {
				Metadata struct {
					Labels map[string]string `json:"labels"`
				} `json:"metadata"`
				Spec map[string]any `json:"spec"`
			} `json:"template"`
		} `json:"spec"`
	}
	if err := json.Unmarshal(deployment, &d); err != nil {
		return nil, fmt.Errorf("reading the guard's Deployment: %w", err)
	}
	containers, _ := d.Spec.Template.Spec["containers"].([]any)
	swapped := 0
	for _, c := range containers {
		container, ok := c.(map[string]any)
		if !ok {
			continue
		}
		if ref, _ := container["image"].(string); strings.HasPrefix(ref, repo+":") || strings.HasPrefix(ref, repo+"@") {
			container["image"] = image
			swapped++
		}
	}
	if swapped == 0 {
		return nil, fmt.Errorf("the guard's pod template runs no container of %s", repo)
	}
	return map[string]any{"apiVersion": "v1", "kind": "Pod",
		"metadata": map[string]any{"name": unsignedGuardName, "namespace": components.EgressGuardNamespace, "labels": d.Spec.Template.Metadata.Labels},
		"spec":     d.Spec.Template.Spec}, nil
}

// judgeSignature passes when the API server admitted the guard's signed digest and its signature policy alone refused
// the unsigned one.
func judgeSignature(unsigned, signed error, repo string) ([]string, error) {
	switch {
	case signed != nil:
		return nil, fmt.Errorf("the API server refused a guard pod at the guard's signed digest too, so its refusal of the unsigned one "+
			"proves nothing of the signature: %w", signed)
	case unsigned == nil:
		return nil, fmt.Errorf("the API server admitted a guard pod at an unsigned digest of %s", repo)
	case !strings.Contains(unsigned.Error(), components.SignaturePolicyName):
		return nil, fmt.Errorf("the API server refused a guard pod at an unsigned digest of %s, but not through %s: %w", repo,
			components.SignaturePolicyName, unsigned)
	}
	return []string{
		"the API server admitted a guard pod at the guard's signed digest",
		fmt.Sprintf("the API server refused a guard pod at an unsigned digest of %s: %v", repo, unsigned),
	}, nil
}
