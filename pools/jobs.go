package pools

import (
	"bytes"
	_ "embed"
	"fmt"
	"strings"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/etcd"
	"github.com/mitstack-eu/talos-cluster-kit/internal/check"
	"github.com/mitstack-eu/talos-cluster-kit/internal/tmpl"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
)

var (
	//go:embed worker-job.yaml
	workerJobTemplate string
	//go:embed scripts/worker-job.sh
	workerJobScript string
)

var workerJob = tmpl.Must("a Cloud worker's replacement Job", workerJobTemplate)

const (
	drainStep      = "drain"
	removeNodeStep = "remove-node"
	// drainAttempts gives a disruption budget about an hour: six drains of drainTimeout, and the backoff between them.
	drainAttempts   = 6
	removalAttempts = 4
	drainTimeout    = "600s"
	jobNamePrefix   = "mitstack-"
)

func jobName(step, key string) string { return jobNamePrefix + step + "-" + key }

func jobPath(step, key string) string { return etcd.RemovalDir + jobName(step, key) + ".yaml" }

// IsRemovalPath reports whether path is a file a Cloud worker's replacement writes to the cluster repository.
func IsRemovalPath(path string) bool {
	for _, step := range []string{drainStep, removeNodeStep} {
		name, inDir := strings.CutPrefix(path, etcd.RemovalDir+jobNamePrefix+step+"-")
		key, isYAML := strings.CutSuffix(name, ".yaml")
		if inDir && isYAML && check.DNS1123Label(key) == nil {
			return true
		}
	}
	return false
}

// RemovalJobs renders, as one manifest, the Jobs a replacement drains the Cloud worker of key and removes its node with,
// as for a worker listed off now.
func RemovalJobs(key, hostname string) ([]byte, error) {
	var jobs [][]byte
	for _, step := range []string{drainStep, removeNodeStep} {
		job, err := workerJobSpec{step: step, key: key, hostname: hostname, listedAt: time.Now()}.render()
		if err != nil {
			return nil, err
		}
		jobs = append(jobs, job)
	}
	return bytes.Join(jobs, []byte("\n---\n")), nil
}

// workerJobSpec is one step's Job for the Cloud worker of key, whose node is hostname.
type workerJobSpec struct {
	step, key, hostname string
	// idleOnly drains only a node that runs no pod but the cluster's own, and gives a busy one back to the scheduler.
	idleOnly bool
	// listedAt is when the worker's server was listed off or gone, so a kubelet heard from since is its successor's.
	listedAt time.Time
}

func (s workerJobSpec) render() ([]byte, error) {
	if err := check.DNS1123Label(s.hostname); err != nil {
		return nil, fmt.Errorf("the Cloud worker: %w", err)
	}
	attempts := removalAttempts
	if s.step == drainStep {
		attempts = drainAttempts
	}
	return tmpl.Execute(workerJob, map[string]any{
		"Name": jobName(s.step, s.key), "Namespace": nodeconfig.TalosAPINamespace, "Hostname": s.hostname, "Step": s.step,
		"Image": tools.Image, "Script": workerJobScript, "BackoffLimit": attempts - 1, "Attempts": attempts, "DrainTimeout": drainTimeout,
		"IdleOnly": s.idleOnly, "ListedAt": stamp(s.listedAt),
	})
}
