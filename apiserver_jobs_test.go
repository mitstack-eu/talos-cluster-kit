//go:build apiserver

// Each run's account sets the one-day TTL on its own CronJob's Jobs alone and changes nothing else on a Job, the TTL
// controller then removes a Job with its pod a day after it finished, and a run stuck on a lost node holds back no later run.
package talosclusterkit

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const (
	dayLongTTL    = `{"spec":{"ttlSecondsAfterFinished":86400}}`
	oneHourTTL    = `{"spec":{"ttlSecondsAfterFinished":3600}}`
	reportAccount = "mitstack-node-report"
	leaseAccount  = "mitstack-telemetry-lease"
)

// finishedJobPolicy is the refusal of the admission policy that judges each account's Job patches.
var finishedJobPolicy = map[string]string{
	reportAccount: "ValidatingAdmissionPolicy 'mitstack-report-finished-job-ttl'",
	leaseAccount:  "ValidatingAdmissionPolicy 'mitstack-lease-finished-job-ttl'",
}

// jobsRelease is the release of a plane that runs both the node report and the lease job.
func jobsRelease(t *testing.T) []components.Manifest {
	t.Helper()
	release, err := tokenAndLeasePlane(t, time.Now()).Release(controlplane.State{})
	require.NoError(t, err)
	return release.Components
}

// renderedOf joins the named manifests of release into one stream.
func renderedOf(t *testing.T, release []components.Manifest, names ...string) []byte {
	t.Helper()
	var rendered []byte
	for _, name := range names {
		rendered = append(append(rendered, "\n---\n"...), testutil.Manifest(t, name, release).Bytes...)
	}
	return rendered
}

// jobsServer is an API server holding the rendered node report, cluster tokens and both rights over finished Jobs.
func jobsServer(t *testing.T) *apiServer {
	t.Helper()
	server := startAPIServer(t)
	server.admin(t, builtInObjects(t, renderedOf(t, jobsRelease(t), "mitstack-node-report", "mitstack-cluster-tokens",
		"mitstack-report-finished-jobs", "mitstack-lease-finished-jobs")), "apply", "-f", "-")
	return server
}

// createJob creates a Job in mitstack-node owned by the rendered CronJob owner, with spec's fields over a minimal
// template, and returns its UID.
func (s *apiServer) createJob(t *testing.T, name, owner string, spec map[string]any) string {
	t.Helper()
	uid := func(kind, name string) string {
		return strings.TrimSpace(string(s.admin(t, nil, "get", kind, name, "-n", "mitstack-node", "-o", "jsonpath={.metadata.uid}")))
	}
	job := map[string]any{"apiVersion": "batch/v1", "kind": "Job", "metadata": map[string]any{"name": name, "namespace": "mitstack-node",
		"ownerReferences": []any{map[string]any{"apiVersion": "batch/v1", "kind": "CronJob", "name": owner,
			"uid": uid("cronjob", owner), "controller": true}}},
		"spec": map[string]any{"template": map[string]any{"spec": map[string]any{"restartPolicy": "Never",
			"containers": []any{map[string]any{"name": "run", "image": "registry.k8s.io/pause:3.10"}}}}}}
	for k, v := range spec {
		job["spec"].(map[string]any)[k] = v
	}
	s.admin(t, jsonOf(t, job), "create", "-f", "-")
	return uid("job", name)
}

// patchJob is the merge patch of a Job as account's run sends it: the report through kubectl, which reads the Job
// first, and the lease job straight to the API, as cluster-tokens.sh does.
func patchJob(account, name, namespace, body string) []string {
	if account == leaseAccount {
		return []string{"bash", "-c", `curl -sS --fail-with-body --cacert "$1/ca.crt" -H "Authorization: Bearer $(cat "$1/token")" -X PATCH ` +
			`-H 'Content-Type: application/merge-patch+json' --data-binary "$2" "https://127.0.0.1:` + apiServerPort + `$3"`,
			"patch", serviceAccountDir, body, "/apis/batch/v1/namespaces/" + namespace + "/jobs/" + name}
	}
	return []string{"kubectl", "patch", "job", name, "-n", namespace, "--type", "merge", "-p", body}
}

func TestAPIServer_EachRunsAccountSetsTheDayLongTTLOnItsOwnCronJobsJobAloneAndChangesNothingElse(t *testing.T) {
	server := jobsServer(t)
	for _, account := range []string{reportAccount, leaseAccount} {
		server.createJob(t, account+"-own", account, nil)

		out, err := server.asIn(t, "mitstack-node", account, nil, patchJob(account, account+"-own", "mitstack-node", dayLongTTL)...)

		require.NoError(t, err, "%s setting the one-day TTL on its own Job printed:\n%s", account, out)
	}
	out, err := server.asIn(t, "mitstack-node", leaseAccount, nil, "kubectl", "get", "jobs", "-n", "mitstack-node")
	require.NoError(t, err, "the lease job listing mitstack-node's Jobs printed:\n%s", out)
	server.admin(t, nil, "create", "cronjob", "mitstack-other", "-n", "mitstack-node", "--image=registry.k8s.io/pause:3.10", "--schedule=0 0 1 1 *")

	for i, tc := range []struct {
		name, account, owner, body string
		spec                       map[string]any
	}{
		{"the report sets the TTL on the lease's Job", reportAccount, leaseAccount, dayLongTTL, nil},
		{"the lease sets the TTL on the report's Job", leaseAccount, reportAccount, dayLongTTL, nil},
		{"the report sets the TTL on another CronJob's Job", reportAccount, "mitstack-other", dayLongTTL, nil},
		{"the report sets a TTL other than a day", reportAccount, reportAccount, oneHourTTL, nil},
		{"the report changes a Job's TTL it already holds", reportAccount, reportAccount, dayLongTTL, map[string]any{"ttlSecondsAfterFinished": 3600}},
		{"the report also changes another field", reportAccount, reportAccount, `{"spec":{"ttlSecondsAfterFinished":86400,"activeDeadlineSeconds":60}}`, nil},
		{"the lease also changes a label", leaseAccount, leaseAccount, `{"metadata":{"labels":{"kept":"no"}},"spec":{"ttlSecondsAfterFinished":86400}}`, nil},
		{"the lease also adds an annotation", leaseAccount, leaseAccount, `{"metadata":{"annotations":{"kept":"no"}},"spec":{"ttlSecondsAfterFinished":86400}}`, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			name := fmt.Sprintf("refused-%d", i)
			server.createJob(t, name, tc.owner, tc.spec)

			out, err := server.asIn(t, "mitstack-node", tc.account, nil, patchJob(tc.account, name, "mitstack-node", tc.body)...)

			require.Error(t, err, "%s printed:\n%s", tc.name, out)
			assert.Contains(t, out, finishedJobPolicy[tc.account], "the admission policy's refusal")
		})
	}
	for _, tc := range []struct {
		name, account string
		request       []string
	}{
		{"the report deletes its own Job", reportAccount, []string{"kubectl", "delete", "job", reportAccount + "-own", "-n", "mitstack-node"}},
		{"the report patches a Job in another namespace", reportAccount, patchJob(reportAccount, "any", "kube-system", dayLongTTL)},
		{"the lease lists another namespace's Jobs", leaseAccount, []string{"kubectl", "get", "jobs", "-n", "kube-system"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, err := server.asIn(t, "mitstack-node", tc.account, nil, tc.request...)

			require.Error(t, err, "%s printed:\n%s", tc.name, out)
			assert.Contains(t, out, "is forbidden", "the rendered RBAC's refusal")
		})
	}
}

// selfCheck asks the API server, as account and the way its script asks, whether it may make each call its TTL step
// needs: the report through kubectl auth can-i, and the lease job by posting a SelfSubjectAccessReview per verb, each
// printed as the answer's HTTP status and its allowed field.
func (s *apiServer) selfCheck(t *testing.T, account string) (string, error) {
	t.Helper()
	if account == reportAccount {
		return s.asIn(t, "mitstack-node", account, nil, "kubectl", "auth", "can-i", "patch", "jobs.batch", "--namespace", "mitstack-node")
	}
	return s.asIn(t, "mitstack-node", account, nil, "bash", "-c", `answer=$(mktemp)
	for verb in list patch; do
		jq -n --arg verb "$verb" '{apiVersion: "authorization.k8s.io/v1", kind: "SelfSubjectAccessReview",
			spec: {resourceAttributes: {group: "batch", resource: "jobs", namespace: "mitstack-node", verb: $verb}}}' |
		curl -sS --cacert "$1/ca.crt" -H "Authorization: Bearer $(cat "$1/token")" -X POST -H 'Content-Type: application/json' \
			--data-binary @- -o "$answer" -w '%{http_code} ' "https://127.0.0.1:`+apiServerPort+`/apis/authorization.k8s.io/v1/selfsubjectaccessreviews"
		jq -r '.status.allowed' "$answer"
	done`, "check", serviceAccountDir)
}

func TestAPIServer_EachRunsSelfCheckAnswersNoWithoutItsRightAndYesOnceItsManifestLanded(t *testing.T) {
	release := jobsRelease(t)
	server := startAPIServer(t)
	server.admin(t, builtInObjects(t, renderedOf(t, release, "mitstack-node-report", "mitstack-cluster-tokens")), "apply", "-f", "-")
	for _, tc := range []struct{ manifest, account, no, yes string }{
		{"mitstack-report-finished-jobs", reportAccount, "no\n", "yes\n"},
		{"mitstack-lease-finished-jobs", leaseAccount, "201 false\n201 false\n", "201 true\n201 true\n"},
	} {
		t.Run(tc.manifest, func(t *testing.T) {
			out, _ := server.selfCheck(t, tc.account)
			assert.Equal(t, tc.no, out, "the self-check before the right's manifest landed")

			server.admin(t, testutil.Manifest(t, tc.manifest, release).Bytes, "apply", "-f", "-")

			assert.EventuallyWithT(t, func(c *assert.CollectT) {
				out, err := server.selfCheck(t, tc.account)
				assert.NoError(c, err, out)
				assert.Equal(c, tc.yes, out)
			}, 30*time.Second, time.Second, "the self-check once the right's manifest landed")
		})
	}
}

func TestAPIServer_EachRightOverFinishedJobsAppliedObjectByObjectInFileOrderLetsNoWrongPatchThroughOnceItsRoleLands(t *testing.T) {
	release := jobsRelease(t)
	server := startAPIServer(t)
	server.admin(t, builtInObjects(t, renderedOf(t, release, "mitstack-node-report", "mitstack-cluster-tokens")), "apply", "-f", "-")
	for _, tc := range []struct{ manifest, account string }{
		{"mitstack-report-finished-jobs", reportAccount},
		{"mitstack-lease-finished-jobs", leaseAccount},
	} {
		t.Run(tc.manifest, func(t *testing.T) {
			own := tc.account + "-in-file-order"
			server.createJob(t, own, tc.account, nil)
			landed := false

			for _, doc := range testutil.Documents(t, testutil.Manifest(t, tc.manifest, release).Bytes) {
				server.admin(t, jsonOf(t, doc), "apply", "-f", "-")
				landed = landed || doc["kind"] == "Role"
				if !landed {
					continue
				}
				out, err := server.asIn(t, "mitstack-node", tc.account, nil, patchJob(tc.account, own, "mitstack-node", oneHourTTL)...)
				require.Error(t, err, "a one-hour TTL once the %v %v landed printed:\n%s", doc["kind"], testutil.Field(t, doc, "metadata", "name"), out)
			}

			require.True(t, landed, "%s grants its right in a Role", tc.manifest)
			assert.EventuallyWithT(t, func(c *assert.CollectT) {
				out, err := server.asIn(t, "mitstack-node", tc.account, nil, patchJob(tc.account, own, "mitstack-node", dayLongTTL)...)
				assert.NoError(c, err, "the one-day TTL once the whole manifest landed printed:\n%s", out)
			}, 30*time.Second, time.Second)
			out, err := server.asIn(t, "mitstack-node", tc.account, nil, patchJob(tc.account, own, "mitstack-node", oneHourTTL)...)
			require.Error(t, err, "a one-hour TTL once the right was granted printed:\n%s", out)
			assert.Contains(t, out, finishedJobPolicy[tc.account], "the admission policy's refusal, once RBAC lets the patch through")
		})
	}
}

func TestAPIServer_TheTTLControllerRemovesAJobAndItsPodADayAfterItFailedAndKeepsOneThatFailedAnHourAgo(t *testing.T) {
	server := jobsServer(t)
	controllers := &meshNodes{apiServer: server}
	controllers.run(t, "kube-controller-manager", talosImage(t, "registry.k8s.io/kube-controller-manager"), "--entrypoint", "/usr/local/bin/kube-controller-manager", "--",
		"--kubeconfig=/keys/admin.kubeconfig", "--leader-elect=false", "--controllers=ttl-after-finished-controller,garbage-collector-controller")
	server.admin(t, nil, "create", "serviceaccount", "default", "-n", "mitstack-node")
	now := time.Now().UTC()
	for name, failedAgo := range map[string]time.Duration{"failed-a-day-ago": 25 * time.Hour, "failed-an-hour-ago": time.Hour} {
		uid := server.createJob(t, name, reportAccount, nil)
		at := now.Add(-failedAgo).Format(time.RFC3339)
		status, err := json.Marshal(map[string]any{"status": map[string]any{"startTime": at, "failed": 1, "conditions": []any{
			map[string]any{"type": "FailureTarget", "status": "True", "reason": "BackoffLimitExceeded", "lastTransitionTime": at, "lastProbeTime": at},
			map[string]any{"type": "Failed", "status": "True", "reason": "BackoffLimitExceeded", "lastTransitionTime": at, "lastProbeTime": at}}}})
		require.NoError(t, err)
		server.admin(t, nil, "patch", "job", name, "-n", "mitstack-node", "--subresource=status", "--type", "merge", "-p", string(status))
		server.admin(t, jsonOf(t, map[string]any{"apiVersion": "v1", "kind": "Pod", "metadata": map[string]any{"name": name + "-pod", "namespace": "mitstack-node",
			"ownerReferences": []any{map[string]any{"apiVersion": "batch/v1", "kind": "Job", "name": name, "uid": uid, "controller": true, "blockOwnerDeletion": true}}},
			"spec": map[string]any{"restartPolicy": "Never", "automountServiceAccountToken": false,
				"containers": []any{map[string]any{"name": "run", "image": "registry.k8s.io/pause:3.10"}}}}), "create", "-f", "-")

		out, err := server.asIn(t, "mitstack-node", reportAccount, nil, patchJob(reportAccount, name, "mitstack-node", dayLongTTL)...)
		require.NoError(t, err, "the report setting the one-day TTL on %s printed:\n%s", name, out)
	}
	gone := func(kind, name string) bool {
		return server.adminCommand(nil, "get", kind, name, "-n", "mitstack-node").Run() != nil
	}

	assert.Eventually(t, func() bool { return gone("job", "failed-a-day-ago") && gone("pod", "failed-a-day-ago-pod") }, 2*time.Minute, 2*time.Second,
		"the Job that failed a day ago and its pod, removed once it carries the TTL")
	assert.Never(t, func() bool { return gone("job", "failed-an-hour-ago") || gone("pod", "failed-an-hour-ago-pod") }, 15*time.Second, 3*time.Second,
		"the Job that failed an hour ago keeps its pod for the rest of its day")
}

// probeJobs are the Jobs of the outside probe in kube-system, each by its name with the types of its True conditions.
func (s *apiServer) probeJobs(t *testing.T) map[string][]string {
	t.Helper()
	var jobs struct {
		Items []struct {
			Metadata struct{ Name string }
			Status   struct {
				Conditions []struct{ Type, Status string }
			}
		}
	}
	require.NoError(t, json.Unmarshal(s.admin(t, nil, "get", "jobs", "-n", "kube-system", "-o", "json"), &jobs))
	named := map[string][]string{}
	for _, job := range jobs.Items {
		if !strings.HasPrefix(job.Metadata.Name, "mitstack-mesh-probe-") {
			continue
		}
		named[job.Metadata.Name] = []string{}
		for _, c := range job.Status.Conditions {
			if c.Status == "True" {
				named[job.Metadata.Name] = append(named[job.Metadata.Name], c.Type)
			}
		}
	}
	return named
}

func TestAPIServer_ARunOfTheOutsideProbeStuckOnANodeWithNoKubeletHoldsBackNoLaterRun(t *testing.T) {
	rendered, err := report.Manifests(report.Inputs{URL: "https://api.mitstack.dev/v1/cluster-reports", SubscriptionID: "sub_0123456789ab",
		ToolsImage: testutil.ToolsImage, ProofScript: "echo report-proof\n"})
	require.NoError(t, err)
	server := startAPIServer(t)
	server.admin(t, builtInObjects(t, rendered), "apply", "-f", "-")
	probe := testutil.Named(t, testutil.Documents(t, rendered), "CronJob", "mitstack-mesh-probe")
	// Stand-ins keep the check short: a run each minute with a 20-second deadline, in place of every five minutes with two.
	probe["spec"].(map[string]any)["schedule"] = "* * * * *"
	testutil.Field(t, probe, "spec", "jobTemplate", "spec").(map[string]any)["activeDeadlineSeconds"] = 20
	server.admin(t, jsonOf(t, probe), "apply", "-f", "-")
	lost := &meshNodes{apiServer: server}
	server.admin(t, jsonOf(t, meshNode("lost-1", nil, nil)), "create", "-f", "-")
	lost.setReady(t, "lost-1", "Unknown")
	lost.run(t, "kube-controller-manager", talosImage(t, "registry.k8s.io/kube-controller-manager"), "--entrypoint", "/usr/local/bin/kube-controller-manager", "--",
		"--kubeconfig=/keys/admin.kubeconfig", "--leader-elect=false", "--controllers=cronjob-controller,job-controller,pod-garbage-collector-controller")
	var first, pod string
	require.Eventually(t, func() bool {
		for name := range server.probeJobs(t) {
			first = name
		}
		if first != "" {
			pod = strings.TrimSpace(string(server.admin(t, nil, "get", "pods", "-n", "kube-system", "-l", "batch.kubernetes.io/job-name="+first,
				"-o", "jsonpath={.items[*].metadata.name}")))
		}
		return pod != ""
	}, 2*time.Minute, time.Second, "the probe's first run and its pod")
	server.admin(t, jsonOf(t, map[string]any{"apiVersion": "v1", "kind": "Binding", "metadata": map[string]any{"name": pod},
		"target": map[string]any{"apiVersion": "v1", "kind": "Node", "name": "lost-1"}}),
		"create", "--raw", "/api/v1/namespaces/kube-system/pods/"+pod+"/binding", "-f", "-")
	require.Eventually(t, func() bool { return slices.Contains(server.probeJobs(t)[first], "FailureTarget") }, time.Minute, time.Second,
		"the first run past its deadline")
	assert.Never(t, func() bool { return slices.Contains(server.probeJobs(t)[first], "Failed") }, 15*time.Second, 3*time.Second,
		"the first run never fails while its pod waits on a kubelet that is gone, though its deadline passed")

	assert.Eventually(t, func() bool {
		return slices.ContainsFunc(slices.Collect(maps.Keys(server.probeJobs(t))), func(name string) bool { return name != first })
	}, 2*time.Minute, 2*time.Second, "a later run starts on schedule while the first run's pod waits on the lost node")
}
