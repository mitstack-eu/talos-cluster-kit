package robotcluster

// A release that renders the autoscaled pool's workers differently builds their image again through a Job main holds,
// since only the control-plane nodes hold the keys a worker joins with, and the platform never dials into a cluster.

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"time"

	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/block-kit/observe"
	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/noderollout"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
	"github.com/mitstack-eu/talos-cluster-kit/workerimage"
)

const workerImageFailed = "worker-image-build-failed"

type workerImageBuild struct {
	head string
	// changes are the Job paths main takes in or out, a nil content taking one out.
	changes map[string]*string
	message string
	// wait names what the build waits on, which no subscribe changes.
	wait string
}

// buildWorkerImage commits the Job that builds the worker image the release renders once rolled reads every node on
// the release, or takes out one whose image is built.
func (c convergence) buildWorkerImage(ctx context.Context, due carriage, rolled bool) error {
	b, err := c.workerImageDue(ctx, due, rolled)
	if err != nil || len(b.changes) == 0 {
		return err
	}
	gh := c.req.gh
	if _, err := gh.Client.CommitChanges(ctx, gh.Repo.FullName(), b.head, b.message+"\n\n"+observe.GitHubSubscriptionTrailer(gh.SubscriptionID()), b.changes); err != nil {
		return fmt.Errorf("committing the worker image Job to %s: %w", gh.Repo.FullName(), err)
	}
	return nil
}

// workerImageLeft names the commit the next subscribe makes for the worker image, and returns as wait what the build
// waits on or the refusal a failed Job gives, which a subscribe answers the same until main changes.
func (c convergence) workerImageLeft(ctx context.Context, due carriage, rolled bool) (left string, refuses bool, wait string, err error) {
	b, err := c.workerImageDue(ctx, due, rolled)
	var refused *handler.Refused
	if err = refusal(err); errors.As(err, &refused) {
		return "", false, refusalLeft(refused), nil
	} else if err != nil {
		return "", false, "", err
	}
	if len(b.changes) > 0 {
		return "the next subscribe commits to " + c.req.gh.Repo.FullName() + ": " + b.message, false, "", nil
	}
	return "", false, b.wait, nil
}

// workerImageDue is what an autoscaled pool's worker image needs once the release's component set stands: the Job
// that builds the image of the configuration the release renders while the pool boots another, held until that image
// is built and taken out after, and nothing while a node rollout is held, since the Job runs on a control-plane node.
func (c convergence) workerImageDue(ctx context.Context, due carriage, rolled bool) (workerImageBuild, error) {
	p := c.plane
	if p.Autoscaler == nil || p.GatewayCA == nil || len(due.changes) > 0 || due.release.ToolsImage == "" {
		return workerImageBuild{}, nil
	}
	current, ok := c.state.WorkerSnapshot()
	if !ok || current.Status != controlplane.SnapshotAvailable {
		return workerImageBuild{}, nil
	}
	fingerprint, err := p.WorkerFingerprint()
	if err != nil {
		return workerImageBuild{}, err
	}
	gh := c.req.gh
	head, err := gh.Client.HeadCommit(ctx, gh.Repo.FullName())
	if err != nil || head == "" {
		return workerImageBuild{}, err
	}
	held, err := gh.heldBlobs(ctx, head)
	if err != nil {
		return workerImageBuild{}, err
	}
	path := workerimage.Path(fingerprint)
	b := workerImageBuild{head: head, changes: map[string]*string{}}
	for other := range held {
		if workerimage.IsPath(other) && other != path {
			b.changes[other] = nil
		}
	}
	_, holds := held[path]
	switch {
	case current.Labels[controlplane.KeyWorkerConfig] == fingerprint:
		if holds {
			b.changes[path] = nil
		}
		b.message = "Take out the worker image Job whose image the pool boots"
		return b, nil
	case slices.ContainsFunc(slices.Collect(maps.Keys(held)), noderollout.IsPath):
		return workerImageBuild{}, nil
	case holds:
		return c.workerImageRuns(ctx, b, current, fingerprint)
	}
	b.message = "Take out a worker image Job no image waits on"
	return c.workerImageStarts(ctx, due, b, current, fingerprint, rolled)
}

// workerImageStarts adds to b the Job that builds the release's worker image once every node runs the release, no
// earlier image of that configuration stands and Argo CD holds no Job of it that ran.
func (c convergence) workerImageStarts(ctx context.Context, due carriage, b workerImageBuild, current controlplane.Snapshot, fingerprint string, rolled bool) (workerImageBuild, error) {
	behind := fmt.Sprintf("the pool boots worker image %d, built with a worker configuration other than the release's", current.ID)
	if !rolled {
		b.wait = behind + ", and the release's is built once every node runs the release's machine configuration"
		return b, nil
	}
	if same, ok := earlierImageOf(c.state.WorkerSnapshots, fingerprint, current); ok {
		b.wait = fmt.Sprintf("%s, and worker image %d of the release's configuration stands beside it, so the release's is built again once no worker boots %d and the plane deletes it",
			behind, same.ID, same.ID)
		return b, nil
	}
	name := workerimage.JobName(fingerprint)
	_, applied, _, err := c.workerImageJob(ctx, name)
	if err != nil {
		return workerImageBuild{}, err
	}
	if applied {
		b.wait = fmt.Sprintf("%s, and Job %s, which builds the release's, is committed again once Argo CD prunes the one that ran", behind, name)
		return b, nil
	}
	p := c.plane
	order, err := p.WorkerBuilderOrder(ctx, c.state, fingerprint)
	if err != nil {
		return workerImageBuild{}, err
	}
	job, err := workerimage.Job(workerimage.Build{ToolsImage: due.release.ToolsImage, Fingerprint: fingerprint, Profile: p.WorkerBuild().Profile, Order: order})
	if err != nil {
		return workerImageBuild{}, err
	}
	content := string(job)
	b.changes[workerimage.Path(fingerprint)] = &content
	b.message = fmt.Sprintf("Build the worker image of the release's worker configuration, since the pool boots worker image %d, built with another", current.ID)
	return b, nil
}

// earlierImageOf is an available worker image of configuration fingerprint other than current, which a rollback leaves
// standing while a worker still boots it.
func earlierImageOf(images []controlplane.Snapshot, fingerprint string, current controlplane.Snapshot) (controlplane.Snapshot, bool) {
	i := slices.IndexFunc(images, func(s controlplane.Snapshot) bool {
		return s.ID != current.ID && s.Status == controlplane.SnapshotAvailable && s.Labels[controlplane.KeyWorkerConfig] == fingerprint
	})
	if i < 0 {
		return controlplane.Snapshot{}, false
	}
	return images[i], true
}

// workerImageRuns judges the Job main holds: a failure refuses, and a Job that completed while its builder is gone
// without the image is taken out, so it runs again once Argo CD prunes it.
func (c convergence) workerImageRuns(ctx context.Context, b workerImageBuild, current controlplane.Snapshot, fingerprint string) (workerImageBuild, error) {
	name := workerimage.JobName(fingerprint)
	b.message = "Take out a worker image Job no image waits on"
	b.wait = fmt.Sprintf("the pool boots worker image %d, built with a worker configuration other than the release's, and Job %s builds the release's", current.ID, name)
	ran, applied, failure, err := c.workerImageJob(ctx, name)
	switch {
	case err != nil:
		return workerImageBuild{}, err
	case applied && ran.Health == report.JobFailed:
		gh := c.req.gh
		return workerImageBuild{}, &controlplane.Refusal{Class: workerImageFailed, Message: fmt.Sprintf(
			"Job %s, which builds the worker image of the release's worker configuration, failed: %s; the pool keeps booting worker image %d, and the Job stays in %s so its failure stays readable",
			name, cmp.Or(failure, ran.Message, "the node report gives no message of it"), current.ID, gh.Repo.FullName())}
	case applied && ran.Health == report.JobCompleted && len(c.state.Servers[controlplane.RoleWorkerBuilder]) == 0:
		b.changes[workerimage.Path(fingerprint)] = nil
		b.message = "Take out the worker image Job whose builder is gone without its image, so it runs again"
		b.wait = ""
	}
	return b, nil
}

// workerImageJob reads the Job's health from the newest node report, and the message its failed pod left.
func (c convergence) workerImageJob(ctx context.Context, name string) (report.AppliedJob, bool, string, error) {
	if c.plane.ReadReport == nil {
		return report.AppliedJob{}, false, "", nil
	}
	read, err := c.plane.ReadReport(ctx, time.Time{})
	if err != nil || read == nil {
		return report.AppliedJob{}, false, "", err
	}
	jobs, readable, err := read.AppliedJobs(controlplane.RemovalApplication)
	if err != nil || !readable {
		return report.AppliedJob{}, false, "", err
	}
	ran, applied := jobs[name]
	if !applied || ran.Health != report.JobFailed {
		return ran, applied, "", nil
	}
	failure, err := read.JobFailure(nodeconfig.TalosAPINamespace, name)
	return ran, applied, failure, err
}

// workerImageApplied answers whether the cluster runs its autoscaler on the worker image the pool boots: main's
// autoscaler names that image, and the newest node report reads the autoscaler's Application synced at main's head.
// Only then may the plane delete an earlier image, which the autoscaler may otherwise still order.
func (c convergence) workerImageApplied(ctx context.Context) (bool, error) {
	p := c.plane
	current, ok := c.state.WorkerSnapshot()
	if p.Autoscaler == nil || p.ReadReport == nil || !ok || len(c.state.WorkerSnapshots) < 2 {
		return false, nil
	}
	gh := c.req.gh
	head, err := gh.Client.HeadCommit(ctx, gh.Repo.FullName())
	if err != nil || head == "" {
		return false, err
	}
	manifest, found, err := gh.readFileAt(ctx, rollout.ComponentFile(components.AutoscalerName), head)
	if err != nil || !found {
		return false, err
	}
	image, err := components.AutoscalerWorkerImage([]byte(manifest))
	if err != nil || image != strconv.FormatInt(current.ID, 10) {
		return false, err
	}
	read, err := p.ReadReport(ctx, time.Time{})
	if err != nil || read == nil {
		return false, err
	}
	apps, err := read.Applications()
	if err != nil {
		// A report whose Applications cannot be read tells nothing of the autoscaler, so the earlier image stays.
		return false, nil
	}
	name := rollout.ApplicationPrefix + components.AutoscalerName
	i := slices.IndexFunc(apps, func(a report.Application) bool { return a.Name == name })
	return i >= 0 && apps[i].Revision == head && apps[i].Sync == "Synced", nil
}
