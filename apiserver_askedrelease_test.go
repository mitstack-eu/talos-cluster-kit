//go:build apiserver

// A release's report Job reads Argo CD's Applications as the real kubectl prints them, under the rights it brings.
package talosclusterkit

import (
	"fmt"
	"os/exec"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

func TestAPIServer_AReleasesJobReportsOnceTheRealWatchShowsEachApplicationAppliedUnderTheRenderedRBAC(t *testing.T) {
	const before, during, mark, ran = "component-cilium", "component-istiod", "-0123456789ab", "the node report ran"
	component, now := testutil.Manifest(t, "mitstack-node-report", jobsRelease(t)).Bytes, time.Now()
	asked, err := report.Ask{Release: &report.ReleaseWait{Window: report.Window{From: now, Until: now.Add(report.ReleaseLimit)},
		Markers: map[string]string{before: before + mark, during: during + mark}}}.Manifests(component)
	require.NoError(t, err)
	jobs := testutil.Kind(testutil.Documents(t, asked), "Job")
	require.Len(t, jobs, 1, "the Jobs of a request that holds a release alone")
	server := argoServer(t, slices.Concat(component, []byte("\n---\n"), asked), before, during)
	setHealth := func(name, health string) {
		server.admin(t, nil, "patch", "applications.argoproj.io", name, "-n", "argocd", "--type", "merge", "-p", fmt.Sprintf(
			`{"status":{"sync":{"status":"Synced"},"health":{"status":%q},"operationState":{"phase":"Succeeded","startedAt":%q,"operation":{}},`+
				`"resources":[{"kind":"ConfigMap","name":%q,"status":"Synced"}]}}`, health, now.UTC().Format(time.RFC3339), name+mark))
	}
	setHealth(before, "Healthy")
	setHealth(during, "Progressing")
	pod := testutil.Field(t, jobs[0], "spec", "template", "spec")
	container, name := testutil.Field(t, pod, "containers", "0"), server.etcd+"-asked-release"
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", name).Run() })
	job := server.asInCommand(t, "mitstack-node", testutil.Field(t, pod, "serviceAccountName").(string),
		append(containerArgs(t, jobs[0], pod, container, nil), "--name", name), append(command(t, container)[:4], "echo", ran)...)
	apiServer := followLogs(t, server.etcd+"-apiserver")

	printed := followOutput(t, job)
	apiServer.await(t, time.Minute, `"stage":"ResponseStarted"`, `"requestURI":"/apis/argoproj.io/v1alpha1/namespaces/argocd/applications?`, `"code":200`)
	early := printed.printedLines([]string{ran})
	setHealth(during, "Healthy")
	printed.await(t, time.Minute, ran)
	<-printed.stopped

	assert.Zero(t, early, "the reports while %s read Progressing", during)
	assert.True(t, job.ProcessState.Success(), "the Job's container ended with %s and printed:\n%s", job.ProcessState, printed.log())
}
