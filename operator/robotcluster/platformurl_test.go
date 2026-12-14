package robotcluster_test

// The platform address the operator's Config names is the one the cluster's node report, enrolment, token Jobs and
// Harbor's key Job call, and a Config naming none keeps mitstack's own.

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const standInPlatform = "https://203.0.113.80"

func platformAt(address string) robotclustertest.Option {
	return func(e *robotclustertest.Env) { e.Config.PlatformURL = address }
}

func TestPlatformURL_TheClusterCallsThePlatformItsConfigNamesInTheReportTheEnrolmentTheTokenJobsAndHarborsKeyJob(t *testing.T) {
	t.Parallel()
	e := standingCluster(t, hostsPlatform(t), harborOn, bindHarborBucket, platformAt(standInPlatform))

	assert.Equal(t, standInPlatform, e.Plane().PlatformURL)
	files := e.GitHub.RepoFiles(e.Repo())
	var manifests [][]byte
	for path, content := range files {
		assert.NotContains(t, content, robotcluster.PlatformURL, "%s names mitstack's own platform", path)
		if strings.HasSuffix(path, ".yaml") {
			manifests = append(manifests, []byte(content))
		}
	}
	for _, built := range e.BuiltManifests() {
		assert.NotContains(t, string(built), robotcluster.PlatformURL, "the build applies mitstack's own platform")
		manifests = append(manifests, built)
	}
	reportURLs, listsURLs, platformURLs := map[string]bool{}, map[string]bool{}, map[string]bool{}
	enrolled := false
	for _, manifest := range manifests {
		docs := testutil.Documents(t, manifest)
		for _, kind := range []string{"CronJob", "Job"} {
			for _, job := range testutil.Kind(docs, kind) {
				for _, env := range jobEnv(t, kind, job) {
					if url, ok := env["REPORT_URL"]; ok {
						reportURLs[url] = true
					}
					if url, ok := env["LISTS_URL"]; ok {
						listsURLs[url] = true
					}
					if url, ok := env["PLATFORM_URL"]; ok {
						platformURLs[url] = true
						enrolled = enrolled || testutil.Field(t, job, "metadata", "name") == components.EnrolmentJob
					}
				}
			}
		}
	}
	assert.Equal(t, map[string]bool{standInPlatform + "/v1/cluster-reports": true}, reportURLs, "the node report posts to the Config's platform")
	assert.Equal(t, map[string]bool{standInPlatform + "/v1/cluster-report-lists": true}, listsURLs, "the node report sends its lists to the Config's platform")
	assert.Equal(t, map[string]bool{standInPlatform: true}, platformURLs, "each Job that calls the platform calls the Config's")
	assert.True(t, enrolled, "the enrolment Job, which also gives Argo CD's webhook its platform, is among them")
	keyJob := harborJobPod(t, files[harborFile], components.HarborBucketKeyJob)
	assert.Equal(t, standInPlatform, testutil.ContainerEnv(t, testutil.Field(t, keyJob, "initContainers", "0"))["PLATFORM_URL"],
		"Harbor's key Job leases its key from the Config's platform")
}

func TestPlatformURL_AConfigNamingNoPlatformKeepsMitstacksOwn(t *testing.T) {
	t.Parallel()
	named := newCluster(t, platformAt(standInPlatform))
	unnamed := newCluster(t)

	assert.Equal(t, standInPlatform, named.Plane().PlatformURL)
	assert.Equal(t, robotcluster.PlatformURL, unnamed.Plane().PlatformURL)
}

// jobEnv is the environment of each container and init container of a Job or a CronJob's Job.
func jobEnv(t *testing.T, kind string, job map[string]any) []map[string]string {
	t.Helper()
	path := []string{"spec", "template", "spec"}
	if kind == "CronJob" {
		path = append([]string{"spec", "jobTemplate"}, path...)
	}
	pod, _ := testutil.Field(t, job, path...).(map[string]any)
	var envs []map[string]string
	for _, field := range []string{"initContainers", "containers"} {
		containers, _ := pod[field].([]any)
		for _, c := range containers {
			envs = append(envs, testutil.ContainerEnv(t, c))
		}
	}
	return envs
}
