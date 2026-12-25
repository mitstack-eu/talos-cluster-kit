package etcd_test

import (
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/etcd"
	"github.com/mitstack-eu/talos-cluster-kit/internal/redundanttest"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

// fakeTalosctl answers etcd members from testdata/members.txt and fails remove-member with FAKE_REMOVE_EXIT.
const fakeTalosctl = `
case "$*" in
  *"etcd members"*) cat "$FAKE_MEMBERS" ;;
  *"etcd remove-member"*) exit "${FAKE_REMOVE_EXIT:-0}" ;;
  *kubeconfig*) : ;;
esac
`

// fakeKubectl lists the Node objects a restored etcd still holds, answers the read of one Node object with FAKE_NODE,
// and prints what a raw deletion sends.
const fakeKubectl = `
case "$*" in
  *"get nodes"*) cat "$FAKE_NODES" ;;
  "get node "*) printf '%s' "${FAKE_NODE:-}" ;;
  "delete --raw"*) cat ;;
esac
`

func newTools(t *testing.T) *testutil.Tools {
	t.Helper()
	return testutil.NewTools(t, map[string]string{"talosctl": fakeTalosctl, "kubectl": fakeKubectl})
}

// removeMemberRun is the Job's container: its script and the environment the kubelet gives it.
type removeMemberRun struct {
	script string
	env    map[string]any
}

// replacementBegan is when the lost node's replacement began, a minute before the node report it is judged by.
var replacementBegan = time.Date(2026, 11, 8, 9, 0, 0, 0, time.UTC)

// lostMember is the etcd member id testdata/members.txt gives poc-talos4-cp3.
const lostMember = "9341865dff9e2b03"

// etcdReport is a node report read a minute after the replacement began, naming three nodes' members and the lost
// one's, which holds lostMember, each healthy but the lost one and those unhealthy names.
func etcdReport(lost string, unhealthy ...string) report.Read {
	var members []string
	for i, hostname := range slices.Compact(slices.Sorted(slices.Values([]string{"poc-talos4-cp1", "poc-talos4-cp2", "poc-talos4-cp3", lost}))) {
		healthy, id := hostname != lost && !slices.Contains(unhealthy, hostname), fmt.Sprintf("%016x", i+1)
		if hostname == lost {
			id = lostMember
		}
		members = append(members, fmt.Sprintf(`{"id":%q,"hostname":%q,"healthy":%t}`, id, hostname, healthy))
	}
	return report.Read{Body: []byte(`{"etcd":{"members":[` + strings.Join(members, ",") + `]}}`), At: replacementBegan.Add(time.Minute)}
}

// renderRemoveMember renders the removal of hostname's member while every other member reads healthy.
func renderRemoveMember(t *testing.T, hostname string) ([]map[string]any, removeMemberRun) {
	t.Helper()
	return renderRemoveMemberOn(t, hostname, etcdReport(hostname))
}

func renderRemoveMemberOn(t *testing.T, hostname string, read report.Read) ([]map[string]any, removeMemberRun) {
	t.Helper()
	rendered, err := etcd.RemoveMemberJob(etcd.RemoveMember{Hostname: hostname, ToolsImage: testutil.ToolsImage,
		Report: read, StepStart: replacementBegan, Guard: redundanttest.Guard})
	require.NoError(t, err)
	docs := testutil.Documents(t, rendered)
	jobs := testutil.Kind(docs, "Job")
	require.Len(t, jobs, 1)
	container := testutil.Field(t, jobs[0], "spec", "template", "spec", "containers", "0")
	run := removeMemberRun{script: testutil.Field(t, container, "command", "2").(string), env: map[string]any{}}
	for _, e := range testutil.Field(t, container, "env").([]any) {
		entry := e.(map[string]any)
		run.env[entry["name"].(string)] = entry["value"]
	}
	return docs, run
}

func TestRemoveMemberJob_RemovesTheReportedMemberThenTheNodeObjectItReadAndLeavesBothOfASuccessorAlone(t *testing.T) {
	listing := func(ids ...string) report.Read {
		read := etcdReport("poc-talos4-cp3")
		for _, id := range ids {
			read.Body = []byte(strings.ReplaceAll(string(read.Body), lostMember, id))
		}
		return read
	}
	unlisted := report.Read{At: replacementBegan.Add(time.Minute), Body: []byte(`{"etcd":{"members":[{"id":"1","hostname":"poc-talos4-cp1","healthy":true},{"id":"2","hostname":"poc-talos4-cp2","healthy":true}]}}`)}
	const removeMember, deleteNode = "talosctl -n 10.0.0.6 etcd remove-member " + lostMember, "kubectl delete --raw /api/v1/nodes/poc-talos4-cp3 -f -"
	both, leftAlone := []string{removeMember, deleteNode}, []string{}
	const oldNode = "uid-1 2026-11-01T08:00:00Z 2026-11-08T08:59:00Z"
	// Each node is its uid, its creation and its kubelet's last heartbeat, as the Job reads them. The report is of 09:01.
	for name, tc := range map[string]struct {
		read    report.Read
		node    string
		members string
		exit    string
		calls   []string
	}{
		"the lost node's own member and Node object":                                 {listing(), oldNode, "members.txt", "0", both},
		"a kubelet last heard from in the second of the report":                      {listing(), "uid-1 2026-11-01T08:00:00Z 2026-11-08T09:01:00Z", "members.txt", "0", both},
		"a Node object with no heartbeat":                                            {listing(), "uid-1 2026-11-01T08:00:00Z ", "members.txt", "0", both},
		"a Node object that is gone already":                                         {listing(), "", "members.txt", "0", []string{removeMember}},
		"a member that is gone already":                                              {listing(), oldNode, "", "0", []string{deleteNode}},
		"a report that no longer lists the member, which is gone":                    {unlisted, oldNode, "", "0", []string{deleteNode}},
		"a member removal that fails, so the Node object stays":                      {listing(), oldNode, "members.txt", "1", []string{removeMember}},
		"a successor that joined etcd and whose kubelet has not registered":          {listing("0f0f0f0f0f0f0f0f"), "", "members.txt", "0", leftAlone},
		"a successor that joined etcd beside a Node object of the lost node":         {listing("0f0f0f0f0f0f0f0f"), oldNode, "members.txt", "0", leftAlone},
		"a successor that joined etcd since a report that no longer listed it":       {unlisted, oldNode, "members.txt", "0", leftAlone},
		"a successor whose kubelet registered and which has not joined etcd":         {listing(), "uid-2 2026-11-08T09:01:01Z ", "", "0", leftAlone},
		"a successor whose kubelet took over the Node object of the lost node":       {listing(), "uid-1 2026-11-01T08:00:00Z 2026-11-08T09:01:01Z", "", "0", leftAlone},
		"a successor that joined etcd and whose kubelet registered after the report": {listing("0f0f0f0f0f0f0f0f"), "uid-2 2026-11-08T09:05:00Z 2026-11-08T09:09:00Z", "members.txt", "0", leftAlone},
	} {
		t.Run(name, func(t *testing.T) {
			_, run := renderRemoveMemberOn(t, "poc-talos4-cp3", tc.read)
			tools := newTools(t)
			members := filepath.Join(t.TempDir(), "none.txt")
			require.NoError(t, os.WriteFile(members, []byte("NODE ID HOSTNAME\n"), 0o600))
			if tc.members != "" {
				members = filepath.Join("testdata", tc.members)
			}
			env := []string{"HOST_IP=10.0.0.6", "NODE_NAME=poc-talos4-cp2", "FAKE_MEMBERS=" + members, "FAKE_REMOVE_EXIT=" + tc.exit, "FAKE_NODE=" + tc.node}
			for name, value := range run.env {
				if value != nil {
					env = append(env, name+"="+fmt.Sprint(value))
				}
			}

			out, err := testutil.RunBash(t, run.script, tools.Env(env...))

			assert.Equal(t, tc.exit != "0", err != nil, "the Job failed: %v\n%s", err, out)
			calls := slices.DeleteFunc(tools.Calls(t), func(call string) bool {
				return strings.HasSuffix(call, " etcd members") || strings.HasPrefix(call, "kubectl get node ")
			})
			assert.Equal(t, tc.calls, calls, "what the Job changed:\n%s", out)
			if slices.Contains(calls, deleteNode) {
				assert.Contains(t, out, `"preconditions":{"uid":"uid-1"}`, "what the deletion of the Node object holds to")
			}
		})
	}
}

func TestRemoveMemberJob_RendersNoRemovalOfAMemberTheReportListsWithoutItsID(t *testing.T) {
	read := etcdReport("poc-talos4-cp3")
	read.Body = []byte(strings.Replace(string(read.Body), `"id":"`+lostMember+`",`, "", 1))

	rendered, err := etcd.RemoveMemberJob(etcd.RemoveMember{Hostname: "poc-talos4-cp3", ToolsImage: testutil.ToolsImage, Report: read, StepStart: replacementBegan, Guard: redundanttest.Guard})

	require.Error(t, err)
	assert.Empty(t, rendered, "the removal Job rendered")
	assert.Contains(t, err.Error(), "poc-talos4-cp3", "the member the error names")
}

func TestRemoveMemberJob_RendersNoRemovalWhileASecondEtcdMemberReadsUnhealthy(t *testing.T) {
	read := etcdReport("poc-talos4-cp3", "poc-talos4-cp2")

	rendered, err := etcd.RemoveMemberJob(etcd.RemoveMember{Hostname: "poc-talos4-cp3", ToolsImage: testutil.ToolsImage, Report: read, StepStart: replacementBegan, Guard: redundanttest.Guard})

	require.Error(t, err)
	assert.Empty(t, rendered, "the removal Job rendered")
	assert.Contains(t, err.Error(), "refused:redundancy-below-minimum")
	assert.Contains(t, err.Error(), `"poc-talos4-cp2" read not serving at 2026-11-08T09:01:00Z`, "the refusal names the second unhealthy member")
}

func TestRemoveMemberJob_RendersTheRemovalOfANodeWhoseMemberIsGoneOnlyWhileEveryOtherMemberServes(t *testing.T) {
	for name, tc := range map[string]struct {
		secondHealthy bool
		refusal       string
	}{
		"both other members read healthy":  {true, ""},
		"one other member reads unhealthy": {false, `"poc-talos4-cp2" read not serving at 2026-11-08T09:01:00Z`},
	} {
		t.Run(name, func(t *testing.T) {
			body := fmt.Sprintf(`{"etcd":{"members":[{"hostname":"poc-talos4-cp1","healthy":true},{"hostname":"poc-talos4-cp2","healthy":%t}]}}`, tc.secondHealthy)
			read := report.Read{Body: []byte(body), At: replacementBegan.Add(time.Minute)}

			rendered, err := etcd.RemoveMemberJob(etcd.RemoveMember{Hostname: "poc-talos4-cp3", ToolsImage: testutil.ToolsImage, Report: read, StepStart: replacementBegan, Guard: redundanttest.Guard})

			if tc.refusal == "" {
				require.NoError(t, err, "rendering the removal of a node whose etcd member the report no longer lists")
				assert.Len(t, testutil.Kind(testutil.Documents(t, rendered), "Job"), 1, "the Jobs rendered, which have the Node object left to delete")
				return
			}
			require.Error(t, err)
			assert.Empty(t, rendered, "the removal Job rendered")
			assert.Contains(t, err.Error(), "refused:redundancy-below-minimum")
			assert.Contains(t, err.Error(), tc.refusal, "the member the refusal names")
		})
	}
}

func TestRemoveMemberJob_RendersNoRemovalOnAReportReadBeforeTheReplacementBegan(t *testing.T) {
	read := etcdReport("poc-talos4-cp3")
	read.At = replacementBegan.Add(-time.Minute)

	rendered, err := etcd.RemoveMemberJob(etcd.RemoveMember{Hostname: "poc-talos4-cp3", ToolsImage: testutil.ToolsImage, Report: read, StepStart: replacementBegan, Guard: redundanttest.Guard})

	require.Error(t, err)
	assert.Empty(t, rendered, "the removal Job rendered")
	assert.Contains(t, err.Error(), "before the step began")
}

func TestRemoveMemberJob_RefusesToRemoveTheNodeItRunsOn(t *testing.T) {
	_, run := renderRemoveMember(t, "poc-talos4-cp2")
	tools := newTools(t)

	out, err := testutil.RunBash(t, run.script, tools.Env(
		"MEMBER_HOSTNAME=poc-talos4-cp2", "HOST_IP=10.0.0.6", "NODE_NAME=poc-talos4-cp2",
		"FAKE_MEMBERS="+filepath.Join("testdata", "members.txt")))

	require.Error(t, err)
	assert.Contains(t, out, "the node this Job runs on")
	assert.Empty(t, tools.Calls(t))
}

func TestRemoveMemberJob_CountsNoRetryForAPodTheRebootOfADrainedControlPlaneNodeEnds(t *testing.T) {
	docs, _ := renderRemoveMember(t, "poc-talos4-cp3")

	assert.Contains(t, testutil.Field(t, testutil.Kind(docs, "Job")[0], "spec", "podFailurePolicy", "rules"),
		map[string]any{"action": "Ignore", "onPodConditions": []any{map[string]any{"type": "DisruptionTarget"}}},
		"the Job's pod failure rules, since its pod may land on a control-plane node a rollout drained and reboots")
}

func TestRemoveMemberJob_GrantsTheAdminRoleAloneAndOnlyThatNodesDeletion(t *testing.T) {
	docs, _ := renderRemoveMember(t, "poc-talos4-cp3")

	talosAccounts := testutil.Kind(docs, "ServiceAccount")
	roles := testutil.Kind(docs, "ClusterRole")

	var talosRoles []any
	for _, account := range talosAccounts {
		if account["apiVersion"] == "talos.dev/v1alpha1" {
			talosRoles = append(talosRoles, testutil.Field(t, account, "spec", "roles").([]any)...)
		}
	}
	assert.Equal(t, []any{"os:admin"}, talosRoles, "Talos accepts a member removal from os:admin alone, and the Job needs no other role")
	require.Len(t, roles, 1)
	assert.Equal(t, []any{map[string]any{
		"apiGroups": []any{""}, "resources": []any{"nodes"}, "resourceNames": []any{"poc-talos4-cp3"}, "verbs": []any{"get", "delete"},
	}}, roles[0]["rules"])
}

func TestRemoveMemberJob_KeepsAHostnameAStringAndRefusesOneNoJobNameHolds(t *testing.T) {
	_, run := renderRemoveMember(t, "true")
	long := strings.Repeat("a", 43)

	_, err := etcd.RemoveMemberJob(etcd.RemoveMember{Hostname: long, ToolsImage: testutil.ToolsImage})

	assert.Equal(t, "true", run.env["MEMBER_HOSTNAME"])
	require.Error(t, err)
	assert.Contains(t, err.Error(), long)
}

func TestBootstrapScript_RestoresFromTheSnapshotThenDeletesTheOldNodes(t *testing.T) {
	tools := newTools(t)
	dir := t.TempDir()
	talosconfig := filepath.Join(dir, "talosconfig")
	snapshot := filepath.Join(dir, "db.snap")
	require.NoError(t, os.WriteFile(talosconfig, []byte("context: admin"), 0o600))
	require.NoError(t, os.WriteFile(snapshot, []byte("snapshot"), 0o600))
	args := etcd.Bootstrap{
		Node: netip.MustParseAddr("10.0.0.5"), Talosconfig: talosconfig, Snapshot: snapshot,
		Keep: []string{"poc-talos4-restore", "poc-talos4-restore2"},
	}.Args()

	out, err := testutil.RunBash(t, string(etcd.BootstrapScript()), tools.Env("FAKE_NODES="+filepath.Join("testdata", "nodes-after-restore.txt")), args...)

	require.NoError(t, err, out)
	calls := tools.Calls(t)
	require.Len(t, calls, 6, "calls: %v", calls)
	assert.Equal(t, "talosctl --talosconfig "+talosconfig+" -e 10.0.0.5 -n 10.0.0.5 bootstrap --recover-from="+snapshot, calls[0])
	assert.Regexp(t, `^talosctl --talosconfig \S+ -e 10.0.0.5 -n 10.0.0.5 kubeconfig \S+/kubeconfig --force$`, calls[1])
	assert.Regexp(t, `^kubectl --kubeconfig \S+/kubeconfig get nodes -o name$`, calls[2])
	for i, node := range []string{"poc-talos4-cp1", "poc-talos4-cp2", "poc-talos4-cp4"} {
		assert.Regexp(t, `^kubectl --kubeconfig \S+/kubeconfig delete node `+node+`$`, calls[3+i])
	}
	assert.NoFileExists(t, talosconfig, "the admin talosconfig outlives the restore")
}

func TestBootstrapScript_StartsANewClusterAndDeletesTheTalosconfig(t *testing.T) {
	tools := newTools(t)
	talosconfig := filepath.Join(t.TempDir(), "talosconfig")
	require.NoError(t, os.WriteFile(talosconfig, []byte("context: admin"), 0o600))
	args := etcd.Bootstrap{Node: netip.MustParseAddr("10.0.0.5"), Talosconfig: talosconfig}.Args()

	out, err := testutil.RunBash(t, string(etcd.BootstrapScript()), tools.Env(), args...)

	require.NoError(t, err, out)
	assert.Equal(t, []string{"talosctl --talosconfig " + talosconfig + " -e 10.0.0.5 -n 10.0.0.5 bootstrap"}, tools.Calls(t))
	assert.NoFileExists(t, talosconfig, "the admin talosconfig outlives the bootstrap")
}

func TestRemovalPath_NamesAFileTheClustersOwnApplicationSyncsAndNoOtherFileIsARemoval(t *testing.T) {
	path := etcd.RemovalPath("shop-node-fsn1")

	assert.Equal(t, "cluster/mitstack-etcd-remove-shop-node-fsn1.yaml", path, `RemovalPath("shop-node-fsn1")`)
	assert.Equal(t, "mitstack-etcd-remove-shop-node-fsn1", etcd.JobName("shop-node-fsn1"), `JobName("shop-node-fsn1")`)
	for file, want := range map[string]bool{
		path: true, "cluster/README.md": false, "cluster/component-cilium.yaml": false,
		"components/mitstack-etcd-remove-shop-node-fsn1.yaml": false, "cluster/mitstack-etcd-remove-shop-node-fsn1.yaml.bak": false,
	} {
		assert.Equal(t, want, etcd.IsRemovalPath(file), "IsRemovalPath(%q)", file)
	}
}
