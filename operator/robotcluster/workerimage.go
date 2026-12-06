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
	"time"

	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/block-kit/observe"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/noderollout"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/workerimage"
)

const workerImageFailed = "worker-image-build-failed"

type workerImageBuild struct {
	head string
	// changes are the Job paths main takes in or out, a nil content taking one out.
	changes map[string]*string
	message string
	// wait names what the build waits on while main holds its Job, which no subscribe changes.
	wait string
}

// buildWorkerImage commits the Job that builds the worker image the release renders, or takes out one whose image is
// built, and answers whether the node rollout waits on it.
func (c convergence) buildWorkerImage(ctx context.Context, due carriage) (bool, error) {
	b, err := c.workerImageDue(ctx, due)
	if err != nil {
		return true, err
	}
	if len(b.changes) == 0 {
		return b.wait != "", nil
	}
	gh := c.req.gh
	if _, err := gh.Client.CommitChanges(ctx, gh.Repo.FullName(), b.head, b.message+"\n\n"+observe.GitHubSubscriptionTrailer(gh.SubscriptionID()), b.changes); err != nil {
		return true, fmt.Errorf("committing the worker image Job to %s: %w", gh.Repo.FullName(), err)
	}
	return true, nil
}

// workerImageLeft names the commit the next subscribe makes for the worker image, and returns as wait what the build
// waits on or the refusal a failed Job gives, which a subscribe answers the same until main changes.
func (c convergence) workerImageLeft(ctx context.Context, due carriage) (left string, refuses bool, wait string, err error) {
	b, err := c.workerImageDue(ctx, due)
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
func (c convergence) workerImageDue(ctx context.Context, due carriage) (workerImageBuild, error) {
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
	path, name := workerimage.Path(fingerprint), workerimage.JobName(fingerprint)
	b := workerImageBuild{head: head, changes: map[string]*string{}}
	for other := range held {
		if workerimage.IsPath(other) && other != path {
			b.changes[other] = nil
		}
	}
	_, holds := held[path]
	if current.Labels[controlplane.KeyWorkerConfig] == fingerprint {
		if holds {
			b.changes[path] = nil
		}
		b.message = "Take out the worker image Job whose image the pool boots"
		return b, nil
	}
	if slices.ContainsFunc(slices.Collect(maps.Keys(held)), noderollout.IsPath) {
		return workerImageBuild{}, nil
	}
	if !holds {
		order, err := p.WorkerBuilderOrder(ctx, c.state, fingerprint)
		if err != nil {
			return workerImageBuild{}, err
		}
		job, err := workerimage.Job(workerimage.Build{ToolsImage: due.release.ToolsImage, Fingerprint: fingerprint, Profile: p.WorkerBuild().Profile, Order: order})
		if err != nil {
			return workerImageBuild{}, err
		}
		content := string(job)
		b.changes[path] = &content
		b.message = fmt.Sprintf("Build the worker image of the release's worker configuration, since the pool boots worker image %d, built with another", current.ID)
		return b, nil
	}
	b.message = "Take out a worker image Job no image waits on"
	b.wait = fmt.Sprintf("the pool boots worker image %d, built with a worker configuration other than the release's, and Job %s builds the release's", current.ID, name)
	ran, applied, failure, err := c.workerImageJob(ctx, name)
	switch {
	case err != nil:
		return workerImageBuild{}, err
	case applied && ran.Health == report.JobFailed:
		return workerImageBuild{}, &controlplane.Refusal{Class: workerImageFailed, Message: fmt.Sprintf(
			"Job %s, which builds the worker image of the release's worker configuration, failed: %s; the pool keeps booting worker image %d, and the Job stays in %s so its failure stays readable",
			name, cmp.Or(failure, ran.Message, "the node report gives no message of it"), current.ID, gh.Repo.FullName())}
	case applied && ran.Health == report.JobCompleted && len(c.state.Servers[controlplane.RoleWorkerBuilder]) == 0:
		// The builder the Job ordered is gone without an image, so the Job is taken out to run again.
		b.changes[path] = nil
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
