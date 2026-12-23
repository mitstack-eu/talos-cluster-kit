package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mitstack-eu/block-kit/helpers/egressnames"
	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/report"
)

const (
	// holdSlack is how far an answer may fall from the stand-in's hold and still read as the hold's end.
	holdSlack = 5 * time.Second
	// wokenFetchWithin bounds a woken fetch's answer, since a pod's own re-fetch can land anywhere in the hold after.
	wokenFetchWithin = 5 * time.Second
	// guardFetchesWait bounds the follow for the guard's and the policy writer's fetches: a guard pod backs off at most
	// 30 seconds between failed fetches, and its second answer comes a hold after its first.
	guardFetchesWait = 5 * time.Minute
	// grownSetWait bounds waiting for each guard pod to take a changed set, which a held fetch takes at once.
	grownSetWait = 2 * time.Minute
	// reachProbeCaller is the name the run's own fetches give the stand-in, which no guard pod carries.
	reachProbeCaller = "scratch-cluster"
	// refusalProbeTunnels is how many tunnels with no token the probe opens through a guard pod.
	refusalProbeTunnels = 25
	noTokenReason       = "no_token"
	// probeSeconds is how long each probe call waits for an answer.
	probeSeconds = 10
	// curlTimedOut is curl's exit code for a call that got no answer in time.
	curlTimedOut = "28"
	httpsPort    = "443"
	// guardReachPolicyName names the run's own policy letting the guard pods fetch from the stand-in.
	guardReachPolicyName = "scratch-guard-reaches-stand-in"
	writerComponent      = "egress-policy"
	logTailLines         = 15
	tokenLifetimeSeconds = 600
	// probeJobTTLSeconds leaves each probe Job long enough for the run to read its log, then lets the cluster delete it.
	probeJobTTLSeconds = 600
)

var (
	guardSelector  = "app.kubernetes.io/name=" + components.EgressGuardName
	writerSelector = "app.kubernetes.io/name=" + report.ReportAccount + ",app.kubernetes.io/component=" + writerComponent
	servedPattern  = regexp.MustCompile(`^served the reach set (\S+), \d+ blocks and (\d+) hosts, to (\S+) as (\S+)$`)
)

func accountSubject(namespace, account string) string {
	return "system:serviceaccount:" + namespace + ":" + account
}

// checkEgressGuard gathers each proof of the egress guard a scratch cluster gives, saying each as a line a reader can
// quote, and fails naming every proof it could not read.
func checkEgressGuard(ctx context.Context, in inputs, a *access) error {
	if in.reachHosts == "" {
		say("the run names no -reach-hosts file, so it gathers no proof of the egress guard")
		return nil
	}
	return withGuardAdmitted(ctx, in, a, func() error { return gatherGuardProofs(ctx, in, a) })
}

// withGuardAdmitted runs proofs while the run's policy admits the guard to the stand-in, then deletes it pass or fail.
func withGuardAdmitted(ctx context.Context, in inputs, a *access, proofs func() error) (result error) {
	if err := admitGuardToStandIn(ctx, in, a); err != nil {
		return err
	}
	defer func() { result = errors.Join(result, withdrawGuardFromStandIn(ctx, a)) }()
	return proofs()
}

func gatherGuardProofs(ctx context.Context, in inputs, a *access) error {
	defer sayEgressLogs(ctx, a)
	hold := egressnames.ReachHoldLimit
	errs := []error{checkGuardReplicas(ctx, a)}
	pods, err := guardPods(ctx, a)
	if err != nil {
		return errors.Join(append(errs, err)...)
	}
	var prep attackPrep
	prepared := error(nil)
	if in.attack {
		prep, prepared = prepareAttack(ctx, in, a, pods)
		errs = append(errs, prepared)
	}
	route := reachRoute{client: &http.Client{Timeout: hold + 2*holdSlack},
		url: in.platform + "/v1/reach/" + url.PathEscape(in.label.subscription())}
	lines, err := checkReachTokens(ctx, a, route)
	sayAll(lines)
	errs = append(errs, err)
	line, err := checkHeldFetch(ctx, a, route, hold)
	sayAll([]string{line})
	errs = append(errs, err)
	journal, err := openStandInJournal(in)
	if err != nil {
		return errors.Join(append(errs, err)...)
	}
	names := podNames(pods)
	held := followAndJudge(ctx, journal, guardFetchesWait, func(lines []standInLine) ([]string, error) {
		return judgeReachFetches(lines, names, hold)
	})
	errs = append(errs, held, checkMetricsReach(ctx, in, a, pods[0]))
	if errors.Is(held, errGuardPodUnset) {
		return errors.Join(append(errs, errors.New("so the run reads no guard pod's refusal counts, no take of the grown set and no attack"))...)
	}
	errs = append(errs, checkRefusalCounts(ctx, in, a, pods[0]))
	if in.reachHostsNext != "" {
		errs = append(errs, checkGrownSet(ctx, in, journal, names, hold))
	}
	if in.attack && prepared == nil {
		errs = append(errs, runAttack(ctx, in, a, route, journal, prep))
	}
	return errors.Join(errs...)
}

func sayAll(lines []string) {
	for _, line := range lines {
		if line != "" {
			say("%s", line)
		}
	}
}

// admitGuardToStandIn applies the run's policy letting the guard pods fetch from the stand-in, standing in for the
// policy writer's, which admits the platform by name and so refuses the stand-in's bare address.
func admitGuardToStandIn(ctx context.Context, in inputs, a *access) error {
	policy, err := guardReachPolicy(in)
	if err != nil {
		return err
	}
	path := "/apis/cilium.io/v2/namespaces/" + components.EgressGuardNamespace + "/ciliumnetworkpolicies/" + guardReachPolicyName
	if err := a.apply(ctx, path, policy); err != nil {
		return fmt.Errorf("admitting the guard pods to the stand-in: %w", err)
	}
	say("admitted the guard pods to the stand-in at %s on port %s, in place of the policy writer's policy, which names the "+
		"platform's host", in.platform, httpsPort)
	return nil
}

// withdrawGuardFromStandIn deletes the run's policy admitting the guard pods to the stand-in, so a cluster the run
// leaves standing keeps the guard's own egress alone.
func withdrawGuardFromStandIn(ctx context.Context, a *access) error {
	path := "/apis/cilium.io/v2/namespaces/" + components.EgressGuardNamespace + "/ciliumnetworkpolicies/" + guardReachPolicyName
	if err := a.do(ctx, http.MethodDelete, path, nil, nil); err != nil {
		return fmt.Errorf("deleting the run's policy %s: %w", guardReachPolicyName, err)
	}
	say("deleted the run's policy %s, which admitted the guard pods to the stand-in", guardReachPolicyName)
	return nil
}

// guardReachPolicy lets the guard pods call the stand-in's address on HTTPS, and refuses a stand-in serving under a
// host name, since the policy writer admits that itself.
func guardReachPolicy(in inputs) (map[string]any, error) {
	origin, err := url.Parse(in.platform)
	if err != nil {
		return nil, fmt.Errorf("reading the stand-in's origin %s: %w", in.platform, err)
	}
	addr, err := netip.ParseAddr(origin.Hostname())
	if err != nil {
		return nil, fmt.Errorf("the stand-in serves at %s, a host name the policy writer admits itself, so the run adds no policy for it",
			origin.Hostname())
	}
	return map[string]any{
		"apiVersion": "cilium.io/v2", "kind": "CiliumNetworkPolicy",
		"metadata": map[string]any{"name": guardReachPolicyName, "namespace": components.EgressGuardNamespace,
			"labels": map[string]string{loopLabel: string(in.label)}},
		"spec": map[string]any{
			"endpointSelector": map[string]any{"matchLabels": map[string]string{"app.kubernetes.io/name": components.EgressGuardName}},
			"egress": []any{map[string]any{
				"toCIDR":  []string{netip.PrefixFrom(addr, addr.BitLen()).String()},
				"toPorts": []any{map[string]any{"ports": []any{map[string]string{"port": httpsPort, "protocol": "TCP"}}}},
			}},
		},
	}, nil
}

type guardDeployment struct {
	Spec struct {
		Replicas int `json:"replicas"`
	} `json:"spec"`
	Status struct {
		ReadyReplicas int `json:"readyReplicas"`
	} `json:"status"`
}

func checkGuardReplicas(ctx context.Context, a *access) error {
	var d guardDeployment
	path := "/apis/apps/v1/namespaces/" + components.EgressGuardNamespace + "/deployments/" + components.EgressGuardName
	if err := a.get(ctx, path, &d); err != nil {
		return fmt.Errorf("reading the egress guard's Deployment: %w", err)
	}
	line, err := judgeGuardReplicas(d)
	sayAll([]string{line})
	return err
}

// judgeGuardReplicas passes a Deployment whose every replica is ready, refusing one that asks for none.
func judgeGuardReplicas(d guardDeployment) (string, error) {
	reading := fmt.Sprintf("the egress guard's Deployment reads %d of %d replicas ready", d.Status.ReadyReplicas, d.Spec.Replicas)
	if d.Spec.Replicas == 0 || d.Status.ReadyReplicas != d.Spec.Replicas {
		return "", errors.New(reading)
	}
	return reading, nil
}

type guardPod struct {
	name, ip, node string
	restarts       int
}

// guardPods are the guard's running pods, each with its address.
func guardPods(ctx context.Context, a *access) ([]guardPod, error) {
	var list string
	path := "/api/v1/namespaces/" + components.EgressGuardNamespace + "/pods?labelSelector=" + url.QueryEscape(guardSelector)
	if err := a.get(ctx, path, &list); err != nil {
		return nil, fmt.Errorf("listing the guard's pods: %w", err)
	}
	return runningGuardPods([]byte(list))
}

// runningGuardPods leaves out a pod being deleted, which keeps its phase Running through its grace period.
func runningGuardPods(raw []byte) ([]guardPod, error) {
	var list struct {
		Items []struct {
			Metadata struct {
				Name              string     `json:"name"`
				DeletionTimestamp *time.Time `json:"deletionTimestamp"`
			} `json:"metadata"`
			Spec struct {
				NodeName string `json:"nodeName"`
			} `json:"spec"`
			Status struct {
				Phase             string `json:"phase"`
				PodIP             string `json:"podIP"`
				ContainerStatuses []struct {
					RestartCount int `json:"restartCount"`
				} `json:"containerStatuses"`
			} `json:"status"`
		} `json:"items"`
	}
	if err := json.Unmarshal(raw, &list); err != nil {
		return nil, fmt.Errorf("reading the guard's pods: %w", err)
	}
	var pods []guardPod
	for _, p := range list.Items {
		if p.Status.Phase == "Running" && p.Status.PodIP != "" && p.Metadata.DeletionTimestamp == nil {
			restarts := 0
			for _, c := range p.Status.ContainerStatuses {
				restarts += c.RestartCount
			}
			pods = append(pods, guardPod{name: p.Metadata.Name, ip: p.Status.PodIP, node: p.Spec.NodeName, restarts: restarts})
		}
	}
	if len(pods) == 0 {
		return nil, fmt.Errorf("the guard runs no pod with an address: %d listed", len(list.Items))
	}
	return pods, nil
}

func podNames(pods []guardPod) []string {
	names := make([]string, 0, len(pods))
	for _, p := range pods {
		names = append(names, p.name)
	}
	return names
}

// requestAccountToken asks the API server for a token of account, never shown, for audiences.
func requestAccountToken(ctx context.Context, a *access, namespace, account string, audiences []string) (string, error) {
	var answer struct {
		Status struct {
			Token string `json:"token"`
		} `json:"status"`
	}
	request := map[string]any{"apiVersion": "authentication.k8s.io/v1", "kind": "TokenRequest",
		"spec": map[string]any{"audiences": audiences, "expirationSeconds": tokenLifetimeSeconds}}
	path := "/api/v1/namespaces/" + namespace + "/serviceaccounts/" + account + "/token"
	if err := a.do(ctx, http.MethodPost, path, request, &answer); err != nil {
		return "", fmt.Errorf("minting a token of %s/%s: %w", namespace, account, err)
	}
	if answer.Status.Token == "" {
		return "", fmt.Errorf("the API server minted %s/%s an empty token", namespace, account)
	}
	return answer.Status.Token, nil
}

// reachRoute is the stand-in's reach route for the run's subscription, which the run calls as the guard would.
type reachRoute struct {
	client *http.Client
	url    string
}

func (r reachRoute) fetch(ctx context.Context, token, after string) (int, report.ReachJob, error) {
	query := url.Values{"caller": {reachProbeCaller}}
	if after != "" {
		query.Set("after", after)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.url+"?"+query.Encode(), nil)
	if err != nil {
		return 0, report.ReachJob{}, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := r.client.Do(req)
	if err != nil {
		return 0, report.ReachJob{}, fmt.Errorf("fetching the reach set: %w", err)
	}
	defer resp.Body.Close()
	var job report.ReachJob
	if resp.StatusCode == http.StatusOK {
		if err := json.NewDecoder(resp.Body).Decode(&job); err != nil {
			return resp.StatusCode, job, fmt.Errorf("reading the reach set: %w", err)
		}
	}
	return resp.StatusCode, job, nil
}

// checkReachTokens fetches the reach set under the guard's token, the guard's token for the audience copies present,
// and a token of an account that is neither the guard's nor the policy writer's, since no block copy runs on a scratch
// cluster.
func checkReachTokens(ctx context.Context, a *access, route reachRoute) ([]string, error) {
	ns, guard := components.EgressGuardNamespace, components.EgressGuardName
	cases := []struct {
		what, account string
		audiences     []string
		want          int
	}{
		{"the guard's token for the reach route", guard, []string{report.ReachAudience}, http.StatusOK},
		{"the guard's token for the audience " + egressnames.GuardAudience, guard, []string{egressnames.GuardAudience}, http.StatusUnauthorized},
		{"a token of " + ns + "/default, an account that is neither the guard's nor the policy writer's", "default",
			[]string{report.ReachAudience}, http.StatusUnauthorized},
	}
	var lines []string
	var errs []error
	for _, c := range cases {
		token, err := requestAccountToken(ctx, a, ns, c.account, c.audiences)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		code, _, err := route.fetch(ctx, token, "")
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", c.what, err))
			continue
		}
		lines = append(lines, fmt.Sprintf("the stand-in's reach route, called with %s, answered %d", c.what, code))
		if code != c.want {
			errs = append(errs, fmt.Errorf("the reach route, called with %s, answered %d, want %d", c.what, code, c.want))
		}
	}
	return lines, errors.Join(errs...)
}

// checkHeldFetch fetches the set under the guard's token, then fetches again naming it, and judges how long that waited.
func checkHeldFetch(ctx context.Context, a *access, route reachRoute, hold time.Duration) (string, error) {
	token, err := requestAccountToken(ctx, a, components.EgressGuardNamespace, components.EgressGuardName, []string{report.ReachAudience})
	if err != nil {
		return "", err
	}
	code, first, err := route.fetch(ctx, token, "")
	if err != nil || code != http.StatusOK {
		return "", fmt.Errorf("the first fetch of the held set answered %d: %v", code, err)
	}
	started := time.Now()
	code, held, err := route.fetch(ctx, token, first.Version)
	if err != nil || code != http.StatusOK {
		return "", fmt.Errorf("the fetch naming the set it holds answered %d: %v", code, err)
	}
	return judgeHeldFetch(first.Version, held.Version, time.Since(started), hold)
}

// judgeHeldFetch passes a fetch naming the current set that was answered that set when the hold ended.
func judgeHeldFetch(first, answered string, waited, hold time.Duration) (string, error) {
	if answered != first {
		return "", fmt.Errorf("a fetch naming the set %s was answered the set %s, though nothing changed it", first, answered)
	}
	if waited < hold-holdSlack || waited > hold+holdSlack {
		return "", fmt.Errorf("a fetch naming the set it holds was answered after %s, where the stand-in holds it %s", waited, hold)
	}
	return fmt.Sprintf("a fetch naming the set it holds waited %.1fs, the stand-in's hold of %s, and was answered the same set",
		waited.Seconds(), hold), nil
}

// standInLine is one line of the stand-in's log with the time the journal took it.
type standInLine struct {
	at   time.Time
	text string
}

// parseStandInJournal reads one line of journalctl's JSON output, skipping any that is no entry.
func parseStandInJournal(raw string) (standInLine, bool) {
	var entry struct {
		Realtime string `json:"__REALTIME_TIMESTAMP"`
		Message  string `json:"MESSAGE"`
	}
	if err := json.Unmarshal([]byte(raw), &entry); err != nil || entry.Realtime == "" {
		return standInLine{}, false
	}
	micros, err := strconv.ParseInt(entry.Realtime, 10, 64)
	if err != nil {
		return standInLine{}, false
	}
	return standInLine{at: time.UnixMicro(micros).UTC(), text: entry.Message}, true
}

// followedJournal is where the run follows the stand-in's log: its ssh options, its server, and the cursor its latest
// start began after.
type followedJournal struct {
	ssh            []string
	remote, cursor string
}

func openStandInJournal(in inputs) (followedJournal, error) {
	dir := stateDir(in.label)
	cursor, err := os.ReadFile(filepath.Join(dir, standInCursorFile))
	if err != nil {
		return followedJournal{}, fmt.Errorf("reading where the stand-in's start began in its log: %w", err)
	}
	return followedJournal{ssh: sshOptions(filepath.Join(dir, "access_ed25519"), filepath.Join(dir, "known_hosts")),
		remote: "root@" + strings.TrimPrefix(in.platform, "https://"), cursor: string(cursor)}, nil
}

// followAndJudge follows the stand-in's log until judge passes or within ends, says judge's lines, and returns its
// error joined with how the follow ended.
func followAndJudge(ctx context.Context, j followedJournal, within time.Duration, judge func([]standInLine) ([]string, error)) error {
	lines, followed := followStandIn(ctx, j.ssh, j.remote, j.cursor, within, func(read []standInLine) bool {
		_, err := judge(read)
		return err == nil
	})
	out, err := judge(lines)
	sayAll(out)
	if err != nil {
		return errors.Join(err, followed)
	}
	return nil
}

// followStandIn follows the stand-in's log from cursor, returning what it read once enough says it holds what the run
// needs, or with how the follow ended when it ends first.
func followStandIn(ctx context.Context, ssh []string, remote, cursor string, within time.Duration,
	enough func([]standInLine) bool) ([]standInLine, error) {
	waitCtx, cancel := context.WithTimeout(ctx, within)
	defer cancel()
	follow := exec.CommandContext(waitCtx, "ssh", append(slices.Clone(ssh), remote,
		"journalctl -u "+standInUnit+" --after-cursor='"+cursor+"' -o json --no-pager -f")...)
	var stderr bytes.Buffer
	follow.Stderr = &stderr
	stdout, err := follow.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := follow.Start(); err != nil {
		return nil, err
	}
	var lines []standInLine
	scanner := bufio.NewScanner(stdout)
	scanner.Buffer(make([]byte, 0, 64<<10), 1<<20)
	for scanner.Scan() {
		line, ok := parseStandInJournal(scanner.Text())
		if !ok {
			continue
		}
		lines = append(lines, line)
		if enough(lines) {
			_ = follow.Process.Kill()
			_ = follow.Wait()
			return lines, nil
		}
	}
	_ = follow.Process.Kill()
	ended := follow.Wait()
	if errors.Is(waitCtx.Err(), context.DeadlineExceeded) {
		return lines, fmt.Errorf("the stand-in's log, followed for %s, never held what the run reads", within)
	}
	return lines, fmt.Errorf("following the stand-in's log ended, ssh exiting with %v: %s", ended, bytes.TrimSpace(stderr.Bytes()))
}

type servedFetch struct {
	at                       time.Time
	version, subject, caller string
	hosts                    int
}

func servedFetches(lines []standInLine) []servedFetch {
	var fetches []servedFetch
	for _, line := range lines {
		m := servedPattern.FindStringSubmatch(line.text)
		if m == nil {
			continue
		}
		hosts, _ := strconv.Atoi(m[2])
		fetches = append(fetches, servedFetch{at: line.at, version: m[1], hosts: hosts, subject: m[3], caller: m[4]})
	}
	return fetches
}

func fetchesOf(fetches []servedFetch, subject, caller string) []servedFetch {
	var own []servedFetch
	for _, f := range fetches {
		if f.subject == subject && (caller == "" || f.caller == caller) {
			own = append(own, f)
		}
	}
	return own
}

func clock(at time.Time) string { return at.Format("15:04:05.000") }

// errGuardPodUnset marks a follow in which some guard pod was served no set, so it has none to judge a tunnel or a
// grown set by.
var errGuardPodUnset = errors.New("a guard pod holds no reach set")

// judgeReachFetches passes once the stand-in served the policy writer and each guard pod, and one guard pod's fetch of
// the set it holds was answered a hold after its last; its error wraps errGuardPodUnset when a guard pod was served none.
func judgeReachFetches(lines []standInLine, guardPods []string, hold time.Duration) ([]string, error) {
	fetches := servedFetches(lines)
	guard := accountSubject(components.EgressGuardNamespace, components.EgressGuardName)
	var out, missing []string
	if writer := fetchesOf(fetches, accountSubject(components.SnapshotNamespace, report.ReportAccount), ""); len(writer) == 0 {
		missing = append(missing, "the stand-in served the policy writer no reach set")
	} else {
		out = append(out, fmt.Sprintf("the stand-in served the reach set %s with %d hosts to the policy writer at %s",
			writer[0].version, writer[0].hosts, clock(writer[0].at)))
	}
	repeated, unset := false, false
	for _, pod := range guardPods {
		own := fetchesOf(fetches, guard, pod)
		if len(own) == 0 {
			unset = true
			missing = append(missing, "the stand-in served the guard pod "+pod+" no reach set")
			continue
		}
		out = append(out, fmt.Sprintf("the stand-in served the reach set %s with %d hosts to the guard pod %s at %s",
			own[0].version, own[0].hosts, pod, clock(own[0].at)))
		for i := 1; i < len(own); i++ {
			gap := own[i].at.Sub(own[i-1].at)
			if own[i].version != own[i-1].version || gap < hold-holdSlack || gap > hold+holdSlack {
				continue
			}
			repeated = true
			out = append(out, fmt.Sprintf("the guard pod %s fetched the set it holds again, answered %.1fs after its last answer at %s, "+
				"the stand-in's hold of %s", pod, gap.Seconds(), clock(own[i].at), hold))
			break
		}
	}
	if !repeated {
		missing = append(missing, fmt.Sprintf("no guard pod fetched the set it holds again and was answered a hold of %s after its last answer", hold))
	}
	switch {
	case unset:
		return out, fmt.Errorf("%w: %s", errGuardPodUnset, strings.Join(missing, "; "))
	case len(missing) > 0:
		return out, errors.New(strings.Join(missing, "; "))
	}
	return out, nil
}

// checkGrownSet hands the stand-in the grown hosts file and reads each guard pod take the grown set.
func checkGrownSet(ctx context.Context, in inputs, j followedJournal, guardPods []string, hold time.Duration) error {
	grown, err := readReachHostsFile(in.reachHostsNext)
	if err != nil {
		return fmt.Errorf("-reach-hosts-next %s: %w", in.reachHostsNext, err)
	}
	want := 0
	for _, listed := range grown {
		want += len(listed)
	}
	if err := handReachHosts(ctx, j, in.reachHostsNext); err != nil {
		return err
	}
	say("handed the stand-in %s, %d hosts", in.reachHostsNext, want)
	return followAndJudge(ctx, j, grownSetWait, func(lines []standInLine) ([]string, error) {
		return judgeGrownSet(lines, guardPods, want, hold)
	})
}

// judgeGrownSet passes once each guard pod was served, within seconds of the stand-in taking the grown file, the version
// and want hosts that line names.
func judgeGrownSet(lines []standInLine, guardPods []string, want int, hold time.Duration) ([]string, error) {
	var taken *standInLine
	for i := range lines {
		if strings.HasPrefix(lines[i].text, reachHostsTaken) {
			taken = &lines[i]
		}
	}
	if taken == nil {
		return nil, fmt.Errorf("the stand-in never logged %s, so it never served the grown hosts", reachHostsTaken)
	}
	_, grown, found := strings.Cut(taken.text, ", serving ")
	if !found || grown == "-" {
		return nil, fmt.Errorf("the stand-in's line %q names no set it serves", taken.text)
	}
	out := []string{fmt.Sprintf("the stand-in %s at %s", taken.text, clock(taken.at))}
	guard := accountSubject(components.EgressGuardNamespace, components.EgressGuardName)
	var problems []string
	for _, pod := range guardPods {
		var after *servedFetch
		own := fetchesOf(servedFetches(lines), guard, pod)
		for i := range own {
			if own[i].version == grown {
				after = &own[i]
				break
			}
		}
		if after == nil {
			last := "no set"
			if len(own) > 0 {
				last = "the set " + own[len(own)-1].version
			}
			problems = append(problems, fmt.Sprintf("the guard pod %s was never served the grown set %s; its last answer was %s", pod, grown, last))
			continue
		}
		gap := after.at.Sub(taken.at).Abs()
		switch {
		case after.hosts != want:
			problems = append(problems, fmt.Sprintf("the guard pod %s took a set of %d hosts, want %d", pod, after.hosts, want))
		case gap > wokenFetchWithin:
			problems = append(problems, fmt.Sprintf("the guard pod %s took the grown set %.1fs after the stand-in took the file, "+
				"later than a woken fetch answers, as a pod's own fetch does when its hold of %s ends", pod, gap.Seconds(), hold))
		default:
			out = append(out, fmt.Sprintf("the guard pod %s took the grown set %s with %d hosts %.1fs after the stand-in took the file",
				pod, after.version, after.hosts, gap.Seconds()))
		}
	}
	if len(problems) > 0 {
		return out, errors.New(strings.Join(problems, "; "))
	}
	return out, nil
}

// restrictedContext meets the restricted Pod Security Standard the guard's namespace enforces.
func restrictedContext() map[string]any {
	return map[string]any{"runAsNonRoot": true, "allowPrivilegeEscalation": false, "readOnlyRootFilesystem": true,
		"capabilities": map[string]any{"drop": []string{"ALL"}}, "seccompProfile": map[string]string{"type": "RuntimeDefault"}}
}

// ephemeralProbe is the patch that adds a container running script to a pod, sharing the pod's network.
func ephemeralProbe(name, image, script string) map[string]any {
	return map[string]any{"spec": map[string]any{"ephemeralContainers": []any{map[string]any{
		"name": name, "image": image, "command": []string{"bash", "-c", script}, "securityContext": restrictedContext(),
	}}}}
}

type podState struct {
	Status struct {
		EphemeralContainerStatuses []struct {
			Name  string `json:"name"`
			State struct {
				Terminated *struct {
					ExitCode int `json:"exitCode"`
				} `json:"terminated"`
			} `json:"state"`
		} `json:"ephemeralContainerStatuses"`
	} `json:"status"`
}

func ephemeralEnded(pod podState, name string) bool {
	for _, c := range pod.Status.EphemeralContainerStatuses {
		if c.Name == name {
			return c.State.Terminated != nil
		}
	}
	return false
}

// runEphemeralProbe runs script in a container added to pod, and returns its log once it ends.
func runEphemeralProbe(ctx context.Context, a *access, pod, name, image, script string) (string, error) {
	pods := "/api/v1/namespaces/" + components.EgressGuardNamespace + "/pods"
	if err := a.send(ctx, http.MethodPatch, pods+"/"+pod+"/ephemeralcontainers", "application/strategic-merge-patch+json",
		ephemeralProbe(name, image, script), nil); err != nil {
		return "", fmt.Errorf("adding the probe %s to the guard pod %s: %w", name, pod, err)
	}
	say("added the probe %s to the guard pod %s", name, pod)
	watched := a.watch(ctx, pods, "probe "+name+" in the pod "+pod, pod, checkJobWait, func(object json.RawMessage) (bool, error) {
		var state podState
		if err := json.Unmarshal(object, &state); err != nil {
			return false, err
		}
		return ephemeralEnded(state, name), nil
	})
	var log string
	read := a.get(ctx, pods+"/"+pod+"/log?container="+url.QueryEscape(name), &log)
	return log, errors.Join(watched, read)
}

func probeName(in inputs, what string) string {
	return what + "-" + string(in.label) + "-" + strconv.FormatInt(time.Now().Unix(), 36)
}

// checkRefusalCounts reads a guard pod's refusal counters from inside the pod, opens tunnels with no token through
// it, and reads the counters again.
func checkRefusalCounts(ctx context.Context, in inputs, a *access, pod guardPod) error {
	hosts, err := readReachHostsFile(in.reachHosts)
	if err != nil {
		return err
	}
	target := ""
	for _, block := range slices.Sorted(maps.Keys(hosts)) {
		target = net.JoinHostPort(hosts[block][0].Host, strconv.Itoa(hosts[block][0].Port))
		break
	}
	if target == "" {
		return errors.New("the -reach-hosts file names no host for the tunnels with no token to ask for")
	}
	log, err := runEphemeralProbe(ctx, a, pod.name, probeName(in, "refusal-probe"), in.toolsImage, refusalProbeScript(target))
	if err != nil {
		return fmt.Errorf("%w; the probe printed:\n%s", err, log)
	}
	lines, err := judgeRefusalCounts(log)
	for _, line := range lines {
		say("guard pod %s: %s", pod.name, line)
	}
	return err
}

// refusalProbeScript prints the guard's refusal counters, the answer to each tunnel to target asked with no token,
// then the counters again.
func refusalProbeScript(target string) string {
	return fmt.Sprintf(`set -u
counters() { curl -sS --max-time %[1]d http://127.0.0.1:%[2]d/metrics | grep '^%[3]s{' | sed "s/^/$1 /"; }
counters before
for _ in $(seq %[4]d); do
  echo "tunnel $(curl -s -o /dev/null --max-time %[1]d --proxytunnel --proxy http://127.0.0.1:%[5]d -w '%%{http_connect}' https://%[6]s/)"
done
counters after
`, probeSeconds, components.EgressGuardMetricsPort, egressnames.RefusedTunnelsMetric, refusalProbeTunnels,
		components.EgressGuardPort, target)
}

// judgeRefusalCounts passes when each tunnel was refused 407, no_token rose by one a tunnel, and every other reason
// stayed, whatever the guard pod counted before the probe.
func judgeRefusalCounts(log string) ([]string, error) {
	var beforeText, afterText strings.Builder
	var answers []string
	for _, line := range strings.Split(log, "\n") {
		if answer, ok := strings.CutPrefix(line, "tunnel "); ok {
			answers = append(answers, answer)
		} else if counter, ok := strings.CutPrefix(line, "before "); ok {
			beforeText.WriteString(counter + "\n")
		} else if counter, ok := strings.CutPrefix(line, "after "); ok {
			afterText.WriteString(counter + "\n")
		}
	}
	before, beforeErr := readCounters(beforeText.String())
	after, afterErr := readCounters(afterText.String())
	if err := errors.Join(beforeErr, afterErr); err != nil {
		return nil, fmt.Errorf("reading the guard pod's refusal counts around the probe: %w", err)
	}
	if len(before) == 0 {
		return nil, fmt.Errorf("the probe read no %s counter from the guard pod: %s", egressnames.RefusedTunnelsMetric, log)
	}
	var problems []string
	refused := 0
	for _, answer := range answers {
		if answer == strconv.Itoa(http.StatusProxyAuthRequired) {
			refused++
		} else {
			problems = append(problems, "a tunnel with no token answered "+answer)
		}
	}
	if len(answers) != refusalProbeTunnels {
		problems = append(problems, fmt.Sprintf("the probe opened %d tunnels, want %d", len(answers), refusalProbeTunnels))
	}
	rises, countProblems := judgeCountRises(before, after, map[string]float64{noTokenReason: refusalProbeTunnels}, "the probe")
	problems = append(problems, countProblems...)
	if len(problems) > 0 {
		return nil, errors.New(strings.Join(problems, "; "))
	}
	return []string{
		fmt.Sprintf("before the probe it reads %s for %d reasons, %s at %s", egressnames.RefusedTunnelsMetric, len(before),
			noTokenReason, number(before[noTokenReason])),
		fmt.Sprintf("the %d tunnels with no token each answered %d", refused, http.StatusProxyAuthRequired),
		"the guard pod's refusal counts rose by exactly the probe's tunnels, " + strings.Join(rises, ", ") +
			", and every other reason stayed",
	}, nil
}

func number(v float64) string { return strconv.FormatFloat(v, 'f', -1, 64) }

// checkMetricsReach runs a Job in the node namespace that calls the API server and a guard pod's metrics port, so a
// pod other than the telemetry Collector reads whether the port answers it.
func checkMetricsReach(ctx context.Context, in inputs, a *access, pod guardPod) error {
	log, err := runProbeJob(ctx, a, components.SnapshotNamespace, probeName(in, "guard-metrics-probe"),
		metricsProbeJob(in, metricsReachScript(pod.ip)))
	if err != nil {
		return err
	}
	lines, err := judgeMetricsReach(log)
	for _, line := range lines {
		say("guard pod %s: %s", pod.name, line)
	}
	return err
}

// runProbeJob runs job under name and returns its log, or an error quoting that log when the Job did not complete.
func runProbeJob(ctx context.Context, a *access, namespace, name string, job map[string]any) (string, error) {
	job["metadata"].(map[string]any)["name"] = name
	log, err := a.runJob(ctx, namespace, name, job)
	if err != nil {
		return "", fmt.Errorf("%w; the probe printed:\n%s", err, log)
	}
	return log, nil
}

// metricsReachScript prints the probe's answer from the API server, which shows its own network answers, then curl's
// exit calling the guard pod's metrics port.
func metricsReachScript(podIP string) string {
	return fmt.Sprintf(`code=$(curl -sS -o /dev/null --max-time %[1]d -w '%%{http_code}' --cacert /var/run/secrets/kubernetes.io/serviceaccount/ca.crt https://kubernetes.default.svc/livez)
echo "control $code $?"
curl -sS -o /dev/null --max-time %[1]d http://%[2]s/metrics
echo "guard $?"
`, probeSeconds, net.JoinHostPort(podIP, strconv.Itoa(components.EgressGuardMetricsPort)))
}

// judgeMetricsReach passes when the API server answered the probe and the guard's metrics port left it unanswered.
func judgeMetricsReach(log string) ([]string, error) {
	var control []string
	guard := ""
	for _, line := range strings.Split(log, "\n") {
		fields := strings.Fields(line)
		switch {
		case len(fields) == 3 && fields[0] == "control":
			control = fields[1:]
		case len(fields) == 2 && fields[0] == "guard":
			guard = fields[1]
		}
	}
	switch {
	case control == nil || guard == "":
		return nil, fmt.Errorf("the probe printed no control or guard line: %s", log)
	case control[0] == "000":
		return nil, fmt.Errorf("the probe's own call to the API server got no answer (curl exit %s), so the guard's silence proves nothing", control[1])
	case guard == "0":
		return nil, errors.New("the guard pod's metrics port answered a pod that is not the telemetry Collector")
	case guard != curlTimedOut:
		return nil, fmt.Errorf("the guard pod's metrics port ended the probe's call with curl exit %s rather than leaving it unanswered", guard)
	}
	return []string{fmt.Sprintf("a pod in %s reached the API server (HTTP %s) and got no answer from the guard pod's metrics port "+
		"within %ds (curl exit %s)", components.SnapshotNamespace, control[0], probeSeconds, guard)}, nil
}

// metricsProbeJob mounts its account's token, whose CA certificate the script checks the API server by.
func metricsProbeJob(in inputs, script string) map[string]any {
	return probeJobOf(in, probePod{script: script, mountsToken: true})
}

// probePod is what one probe Job's pod differs in from another's.
type probePod struct {
	script string
	// app is the app label's value, which the kit's app-label policy asks of a pod outside the system namespaces.
	app         string
	mountsToken bool
}

// probeJobOf runs a pod's script once from the tools image, under the run's label.
func probeJobOf(in inputs, pod probePod) map[string]any {
	labels := map[string]string{loopLabel: string(in.label)}
	if pod.app != "" {
		labels[appLabel] = pod.app
	}
	return map[string]any{"apiVersion": "batch/v1", "kind": "Job",
		"metadata": map[string]any{"labels": labels},
		"spec": map[string]any{"backoffLimit": 0, "ttlSecondsAfterFinished": probeJobTTLSeconds, "template": map[string]any{
			"metadata": map[string]any{"labels": labels},
			"spec": map[string]any{"restartPolicy": "Never", "automountServiceAccountToken": pod.mountsToken,
				"containers": []any{map[string]any{"name": "probe", "image": in.toolsImage, "command": []string{"bash", "-c", pod.script},
					"securityContext": restrictedContext(),
					"resources": map[string]any{"limits": map[string]string{"cpu": "100m", "memory": "64Mi"},
						"requests": map[string]string{"cpu": "10m", "memory": "32Mi"}}}},
			}}}}
}

// sayEgressLogs prints the last lines of each guard pod's and the policy writer's log, which say why a fetch the run
// waited for never came.
func sayEgressLogs(ctx context.Context, a *access) {
	for _, source := range []struct{ namespace, selector, what string }{
		{components.EgressGuardNamespace, guardSelector, "guard pod"},
		{components.SnapshotNamespace, writerSelector, "policy writer pod"},
	} {
		var list struct {
			Items []struct {
				Metadata struct {
					Name string `json:"name"`
				} `json:"metadata"`
			} `json:"items"`
		}
		pods := "/api/v1/namespaces/" + source.namespace + "/pods"
		if err := a.get(ctx, pods+"?labelSelector="+url.QueryEscape(source.selector), &list); err != nil {
			say("listing the %ss: %v", source.what, err)
			continue
		}
		for _, p := range list.Items {
			var log string
			if err := a.get(ctx, fmt.Sprintf("%s/%s/log?tailLines=%d", pods, p.Metadata.Name, logTailLines), &log); err != nil {
				say("reading the %s %s's log: %v", source.what, p.Metadata.Name, err)
				continue
			}
			say("the %s %s's last lines:\n%s", source.what, p.Metadata.Name, strings.TrimSpace(log))
		}
	}
}
