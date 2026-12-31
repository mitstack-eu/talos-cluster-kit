package robotclustertest

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"strings"

	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot"
	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/stretchr/testify/require"
)

// InstallCall is one write of the dedicated server: the arguments its helper ran the rescue script with, and the address
// of the image server it wrote from.
type InstallCall struct {
	Args        []string
	ImageServer string
}

// ImageServerRun is one run of the image server Job: the cluster it rendered the worker from, and whether the gateway
// held its address when the Job ordered the server.
type ImageServerRun struct {
	Cluster     nodeconfig.Cluster
	GatewayHeld bool
}

// AppState is the health and sync Argo CD reads of an Application, and how its last sync ended, empty for as it did.
type AppState struct{ Health, Sync, LastSync string }

// ZonesRun is each zone whose rollout Job ran, in the order they ran.
func (e *Env) ZonesRun() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.zonesRun)
}

// Installs is each install of the dedicated server, oldest first.
func (e *Env) Installs() []InstallCall {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.installs)
}

// ImageServerRuns is each run of the image server Job, oldest first.
func (e *Env) ImageServerRuns() []ImageServerRun {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.runs)
}

// RenderedWorker is the cluster the one image server Job run rendered the worker from.
func (e *Env) RenderedWorker() nodeconfig.Cluster {
	e.T.Helper()
	runs := e.ImageServerRuns()
	require.Len(e.T, runs, 1, "image server Job runs")
	return runs[0].Cluster
}

func (e *Env) recordImageServerRun(render map[string]string) {
	var profile nodeconfig.WorkerProfile
	require.NoError(e.T, json.Unmarshal([]byte(render["PROFILE"]), &profile), "the image server Job's profile")
	cluster, err := nodeconfig.WorkerCluster(e.controlPlaneConfiguration(), profile, render["RELEASE"])
	require.NoError(e.T, err, "the worker's cluster the image server Job renders")
	run := ImageServerRun{Cluster: cluster, GatewayHeld: e.gatewayHolds()}
	with(&e.mu, func() { e.runs = append(e.runs, run) })
}

// Network is the subscription's one network.
func (e *Env) Network() controlplane.Network {
	return e.Cloud.OnlyNetwork(e.T, e.Plane().Selector())
}

// VSwitches is each vSwitch Robot holds under the subscription's name and has not cancelled.
func (e *Env) VSwitches() []robot.VSwitch {
	return slices.DeleteFunc(e.Robot.VSwitches(), func(v robot.VSwitch) bool { return v.Name != robotcluster.RobotName(e.Sub) || v.Cancelled })
}

// Count is the Hetzner resources the subscription holds: its Cloud resources, its vSwitches and each of servers, Robot
// servers the test added, that carries the subscription's name.
func (e *Env) Count(servers ...int64) int {
	n := e.Cloud.Count() + len(e.VSwitches())
	for _, number := range servers {
		if e.Robot.State(number).Name == robotcluster.RobotName(e.Sub) {
			n++
		}
	}
	return n
}

// RobotReadings is the observe of each Robot resource, by its name.
func (e *Env) RobotReadings() map[string]contract.Observation {
	e.T.Helper()
	out := map[string]contract.Observation{}
	for _, name := range []string{robotcluster.ResourceDedicatedServer, robotcluster.ResourceVSwitch, robotcluster.ResourceRobotFirewall} {
		obs, err := e.Cluster.Observers()[name].ObserveResource(context.Background(), contract.ResourceRef{Name: name, Desired: e.Desired()})
		require.NoError(e.T, err, name)
		out[name] = obs
	}
	return out
}

// Changes counts the writes the cluster has sent to Cloud, Robot and GitHub.
func (e *Env) Changes() int {
	return e.Cloud.Writes() + len(e.Robot.Writes()) + e.GitHub.Writes()
}

// Converge subscribes until a subscribe changes nothing or fails, and fails the test after 50 that each change something;
// a subscribe that changed nothing and waits on a helper's answer ends it with no error, and one that changed something
// and waits, such as on Robot applying its change, is followed by another.
func (e *Env) Converge() error {
	e.T.Helper()
	for range 50 {
		before := e.Changes()
		err := e.Ensure()
		if e.Changes() == before && Waiting(err) {
			return nil
		}
		if err != nil && !Waiting(err) || e.Changes() == before {
			return err
		}
	}
	e.T.Fatal("the subscribe still changed the cluster after 50 calls")
	return nil
}

// Writes counts the GitHub calls that are no read.
func (gh *GitHub) Writes() int {
	gh.mu.Lock()
	defer gh.mu.Unlock()
	return gh.writes
}

// Topics is the topics repository repo carries.
func (gh *GitHub) Topics(repo string) []string {
	gh.mu.Lock()
	defer gh.mu.Unlock()
	return slices.Clone(gh.repos[repo])
}

// Mark makes repository repo with topics, as a repository the cluster did not make.
func (gh *GitHub) Mark(repo string, topics ...string) {
	with(&gh.mu, func() { gh.repos[repo] = topics })
}

// Remove deletes repository repo with its files and deploy keys, as its owner deleting it does.
func (gh *GitHub) Remove(repo string) {
	with(&gh.mu, func() {
		delete(gh.repos, repo)
		delete(gh.keys, repo)
		for path := range gh.files {
			if len(path) > len(repo) && path[:len(repo)+1] == repo+"/" {
				delete(gh.files, path)
			}
		}
	})
}

// RemoveFile deletes path from main of repository repo outside any commit, as a cluster an earlier release built lacks it.
func (gh *GitHub) RemoveFile(repo, path string) {
	with(&gh.mu, func() { delete(gh.files, repo+"/contents/"+path) })
}

// DeployKeys is each deploy key repository repo holds, oldest first.
func (gh *GitHub) DeployKeys(repo string) []robotcluster.DeployKey {
	gh.mu.Lock()
	defer gh.mu.Unlock()
	return slices.Clone(gh.keys[repo])
}

// MeanwhileFile is what the commit RefuseRefUpdates lands first writes, MeanwhileContent its content.
const (
	MeanwhileFile    = "apps/meanwhile.yaml"
	MeanwhileContent = "kind: ConfigMap\n"
)

// Commit is one write that moved a main: its message, the paths it wrote or changed with their content, the ones it
// took out, what OnCommit noted as it landed, and its SHA when it moved the ref through the git routes.
type Commit struct {
	Message, SHA      string
	Written, TakenOut []string
	Content           map[string]string
	Noted             []string
	// Asks is whether it wrote report.AskFile, which Written leaves out, since a step may ask for a report beside any change.
	Asks bool
}

func commitOf(message string, before, after map[string]string) Commit {
	c := Commit{Message: message, Content: map[string]string{}}
	for _, path := range slices.Sorted(maps.Keys(after)) {
		was, held := before[path]
		switch {
		case held && was == after[path]:
		case path == report.AskFile:
			c.Asks = true
		default:
			c.Written = append(c.Written, path)
			c.Content[path] = after[path]
		}
	}
	for _, path := range slices.Sorted(maps.Keys(before)) {
		if _, kept := after[path]; !kept {
			c.TakenOut = append(c.TakenOut, path)
		}
	}
	return c
}

// Commits is each write the cluster made to repository repo's main, oldest first.
func (gh *GitHub) Commits(repo string) []Commit {
	gh.mu.Lock()
	defer gh.mu.Unlock()
	return slices.Clone(gh.commits[repo])
}

// Titled is each commit of repo whose message opens with subject, as one that writes and takes out what they do.
func (gh *GitHub) Titled(repo, subject string) Commit {
	all := Commit{Message: subject}
	for _, c := range gh.Commits(repo) {
		if title, _, _ := strings.Cut(c.Message, "\n"); title == subject {
			all.Written, all.TakenOut = append(all.Written, c.Written...), append(all.TakenOut, c.TakenOut...)
		}
	}
	return all
}

// AddDeployKey adds k to repository repo under the next id, as a key someone else added.
func (gh *GitHub) AddDeployKey(repo string, k robotcluster.DeployKey) {
	with(&gh.mu, func() {
		gh.nextKey++
		k.ID = gh.nextKey
		gh.keys[repo] = append(gh.keys[repo], k)
	})
}
