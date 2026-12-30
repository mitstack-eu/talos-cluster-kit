package etcd_test

import (
	"bytes"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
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

// fakeKubectl lists the Node objects a restored etcd still holds, answers the read of one Node object with FAKE_NODE or
// fails it when that says unreadable, and prints what a raw deletion sends.
const fakeKubectl = `
case "$*" in
  *"get nodes"*) cat "$FAKE_NODES" ;;
  "get node "*) [ "$FAKE_NODE" != unreadable ] && printf '%s' "$FAKE_NODE" ;;
  "delete --raw"*) cat ;;
esac
`

func newTools(t *testing.T) *testutil.Tools {
	t.Helper()
	return testutil.NewTools(t, map[string]string{"talosctl": fakeTalosctl, "kubectl": fakeKubectl})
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

// unlisted is that report once the member of poc-talos4-cp3 is gone, with the member of poc-talos4-cp2 healthy or not.
func unlisted(healthy bool) report.Read {
	return report.Read{At: replacementBegan.Add(time.Minute), Body: fmt.Appendf(nil, `{"etcd":{"members":[{"id":"1","hostname":"poc-talos4-cp1","healthy":true},{"id":"2","hostname":"poc-talos4-cp2","healthy":%t}]}}`, healthy)}
}

// renderRemoveMember is the removal's documents, with its Job's script and the environment the Job names.
func renderRemoveMember(t *testing.T, hostname string, read report.Read) (docs []map[string]any, script string, env map[string]any) {
	t.Helper()
	rendered, err := etcd.RemoveMemberJob(etcd.RemoveMember{Hostname: hostname, ToolsImage: testutil.ToolsImage, Report: read, StepStart: replacementBegan, Guard: redundanttest.Guard})
	require.NoError(t, err)
	docs, env = testutil.Documents(t, rendered), map[string]any{}
	jobs := testutil.Kind(docs, "Job")
	require.Len(t, jobs, 1)
	container := testutil.Field(t, jobs[0], "spec", "template", "spec", "containers", "0")
	for _, e := range testutil.Field(t, container, "env").([]any) {
		entry := e.(map[string]any)
		env[entry["name"].(string)] = entry["value"]
	}
	return docs, testutil.Field(t, container, "command", "2").(string), env
}

func TestRemoveMemberJob_RemovesTheReportedMemberThenTheNodeObjectItReadAndLeavesBothOfASuccessorAlone(t *testing.T) {
	listed, unlisted := etcdReport("poc-talos4-cp3"), unlisted(true)
	other := report.Read{At: listed.At, Body: bytes.ReplaceAll(listed.Body, []byte(lostMember), []byte("0f0f0f0f0f0f0f0f"))}
	const removeMember, deleteNode = "talosctl -n 10.0.0.6 etcd remove-member " + lostMember, "kubectl delete --raw /api/v1/nodes/poc-talos4-cp3 -f -"
	both, none := []string{removeMember, deleteNode}, []string{}
	// Each node is its uid, its creation and its kubelet's last heartbeat, as the Job reads them. The report is of 09:01.
	const oldNode = "uid-1 2026-11-01T08:00:00Z 2026-11-08T08:59:00Z"
	for name, tc := range map[string]struct {
		read          report.Read
		node, members string
		fails         bool
		calls         []string
	}{
		"the lost node's own member and Node object":                                 {listed, oldNode, "members.txt", false, both},
		"a kubelet last heard from in the second of the report":                      {listed, "uid-1 2026-11-01T08:00:00Z 2026-11-08T09:01:00Z", "members.txt", false, both},
		"a Node object with no heartbeat":                                            {listed, "uid-1 2026-11-01T08:00:00Z ", "members.txt", false, both},
		"a Node object that is gone already":                                         {listed, "", "members.txt", false, []string{removeMember}},
		"a member that is gone already":                                              {listed, oldNode, "no-members.txt", false, []string{deleteNode}},
		"a report that no longer lists the member, which is gone":                    {unlisted, oldNode, "no-members.txt", false, []string{deleteNode}},
		"a member removal that fails, so the Node object stays":                      {listed, oldNode, "members.txt", true, []string{removeMember}},
		"a member list that cannot be read":                                          {listed, oldNode, "unreadable.txt", true, none},
		"a Node object that cannot be read":                                          {listed, "unreadable", "members.txt", true, none},
		"a successor that joined etcd and whose kubelet has not registered":          {other, "", "members.txt", false, none},
		"a successor that joined etcd beside a Node object of the lost node":         {other, oldNode, "members.txt", false, none},
		"a successor that joined etcd since a report that no longer listed it":       {unlisted, oldNode, "members.txt", false, none},
		"a successor whose kubelet registered and which has not joined etcd":         {listed, "uid-2 2026-11-08T09:01:01Z ", "no-members.txt", false, none},
		"a successor whose kubelet took over the Node object of the lost node":       {listed, "uid-1 2026-11-01T08:00:00Z 2026-11-08T09:01:01Z", "no-members.txt", false, none},
		"a successor that joined etcd and whose kubelet registered after the report": {other, "uid-2 2026-11-08T09:05:00Z 2026-11-08T09:09:00Z", "members.txt", false, none},
	} {
		t.Run(name, func(t *testing.T) {
			_, script, named := renderRemoveMember(t, "poc-talos4-cp3", tc.read)
			tools, exit := newTools(t), map[bool]string{false: "0", true: "1"}[tc.fails]
			env := []string{"HOST_IP=10.0.0.6", "NODE_NAME=poc-talos4-cp2", "FAKE_MEMBERS=" + filepath.Join("testdata", tc.members), "FAKE_REMOVE_EXIT=" + exit, "FAKE_NODE=" + tc.node}
			for _, name := range []string{"MEMBER_HOSTNAME", "MEMBER_ID", "REPORTED_AT"} {
				env = append(env, name+"="+fmt.Sprint(named[name]))
			}

			out, err := testutil.RunBash(t, script, tools.Env(env...))

			assert.Equal(t, tc.fails, err != nil, "the Job failed: %v\n%s", err, out)
			calls := slices.DeleteFunc(tools.Calls(t), func(call string) bool {
				return strings.HasSuffix(call, " etcd members") || strings.HasPrefix(call, "kubectl get node ")
			})
			assert.Equal(t, tc.calls, calls, "what the Job changed:\n%s", out)
			assert.Equal(t, slices.Contains(calls, deleteNode), strings.Contains(out, `"preconditions":{"uid":"uid-1"}`), "the deletion of the Node object holds to the one read:\n%s", out)
		})
	}
}

func TestRemoveMemberJob_RendersNoRemovalTheReportDoesNotProveSafeAndSaysWhy(t *testing.T) {
	const second = `refused:redundancy-below-minimum(.|\n)*"poc-talos4-cp2" read not serving at 2026-11-08T09:01:00Z`
	listed := etcdReport("poc-talos4-cp3")
	for name, tc := range map[string]struct {
		read report.Read
		want string
	}{
		"a report read before the replacement began":           {report.Read{At: replacementBegan.Add(-time.Minute), Body: listed.Body}, "before the step began"},
		"a member the report lists without its id":             {report.Read{At: listed.At, Body: bytes.Replace(listed.Body, []byte(`"id":"`+lostMember+`",`), nil, 1)}, "poc-talos4-cp3.* without its id"},
		"a second member that reads unhealthy":                 {etcdReport("poc-talos4-cp3", "poc-talos4-cp2"), second},
		"another unhealthy member once the lost one's is gone": {unlisted(false), second},
	} {
		t.Run(name, func(t *testing.T) {
			rendered, err := etcd.RemoveMemberJob(etcd.RemoveMember{Hostname: "poc-talos4-cp3", ToolsImage: testutil.ToolsImage, Report: tc.read, StepStart: replacementBegan, Guard: redundanttest.Guard})

			require.Error(t, err)
			assert.Empty(t, rendered, "the removal Job rendered")
			assert.Regexp(t, tc.want, err.Error())
		})
	}
}

func TestRemoveMemberJob_RefusesToRemoveTheNodeItRunsOn(t *testing.T) {
	_, script, _ := renderRemoveMember(t, "poc-talos4-cp2", etcdReport("poc-talos4-cp2"))
	tools := newTools(t)

	out, err := testutil.RunBash(t, script, tools.Env(
		"MEMBER_HOSTNAME=poc-talos4-cp2", "HOST_IP=10.0.0.6", "NODE_NAME=poc-talos4-cp2",
		"FAKE_MEMBERS="+filepath.Join("testdata", "members.txt")))

	require.Error(t, err)
	assert.Contains(t, out, "the node this Job runs on")
	assert.Empty(t, tools.Calls(t))
}

func TestRemoveMemberJob_CountsNoRetryForAPodTheRebootOfADrainedControlPlaneNodeEnds(t *testing.T) {
	docs, _, _ := renderRemoveMember(t, "poc-talos4-cp3", etcdReport("poc-talos4-cp3"))

	assert.Contains(t, testutil.Field(t, testutil.Kind(docs, "Job")[0], "spec", "podFailurePolicy", "rules"),
		map[string]any{"action": "Ignore", "onPodConditions": []any{map[string]any{"type": "DisruptionTarget"}}},
		"the Job's pod failure rules, since its pod may land on a control-plane node a rollout drained and reboots")
}

func TestRemoveMemberJob_GrantsTheAdminRoleAloneAndOnlyThatNodesDeletion(t *testing.T) {
	docs, _, _ := renderRemoveMember(t, "poc-talos4-cp3", etcdReport("poc-talos4-cp3"))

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
	_, _, env := renderRemoveMember(t, "true", etcdReport("true"))
	long := strings.Repeat("a", 43)

	_, err := etcd.RemoveMemberJob(etcd.RemoveMember{Hostname: long, ToolsImage: testutil.ToolsImage})

	assert.Equal(t, "true", env["MEMBER_HOSTNAME"])
	require.Error(t, err)
	assert.Contains(t, err.Error(), long)
}

func TestBootstrapScript_RestoresFromTheSnapshotThenDeletesTheOldNodes(t *testing.T) {
	for _, handed := range []bool{false, true} {
		tools, dir, key := newTools(t), t.TempDir(), "MADE"
		talosconfig, snapshot, kubeconfig := filepath.Join(dir, "talosconfig"), filepath.Join(dir, "db.snap"), filepath.Join(dir, "handed")
		for _, path := range []string{talosconfig, snapshot, kubeconfig} {
			require.NoError(t, os.WriteFile(path, []byte("content"), 0o600))
		}
		args := etcd.Bootstrap{Node: netip.MustParseAddr("10.0.0.5"), Talosconfig: talosconfig, Snapshot: snapshot, Keep: []string{"poc-talos4-restore", "poc-talos4-restore2"}}.Args()
		talos := "talosctl --talosconfig " + talosconfig + " -e 10.0.0.5 -n 10.0.0.5 "
		want := []string{talos + "bootstrap --recover-from=" + snapshot, talos + "kubeconfig MADE --force"}
		if handed {
			key, args, want = kubeconfig, append(args, "--kubeconfig", kubeconfig), want[:1]
		}
		kubectl := "kubectl --kubeconfig " + key + " "
		want = append(want, kubectl+"get nodes -o name", kubectl+"delete node poc-talos4-cp1", kubectl+"delete node poc-talos4-cp2", kubectl+"delete node poc-talos4-cp4")

		out, err := testutil.RunBash(t, string(etcd.BootstrapScript()), tools.Env("FAKE_NODES="+filepath.Join("testdata", "nodes-after-restore.txt")), args...)

		require.NoError(t, err, out)
		assert.Equal(t, strings.Join(want, "\n"), regexp.MustCompile(`/\S+/kubeconfig`).ReplaceAllString(strings.Join(tools.Calls(t), "\n"), "MADE"), "handed a kubeconfig: %t", handed)
		assert.NoFileExists(t, talosconfig, "the admin talosconfig outlives the restore")
		assert.FileExists(t, kubeconfig, "the caller's own kubeconfig")
	}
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
