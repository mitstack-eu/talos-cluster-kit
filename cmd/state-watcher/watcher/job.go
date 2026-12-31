package watcher

import (
	"slices"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// run is how a Job ended, and at is zero while it goes on.
type run struct {
	at     time.Time
	failed bool
	reason string
}

func runOf(job *batchv1.Job) run {
	for _, condition := range job.Status.Conditions {
		if condition.Status == corev1.ConditionTrue && (condition.Type == batchv1.JobComplete || condition.Type == batchv1.JobFailed) {
			return run{at: condition.LastTransitionTime.Time, failed: condition.Type == batchv1.JobFailed, reason: condition.Reason}
		}
	}
	return run{}
}

// healthIgnored is Argo CD's annotation on an object whose health says nothing of what it belongs to.
const healthIgnored = "argocd.argoproj.io/ignore-healthcheck"

// judgeJobs judges each schedule by its last finished run, and each Job of no schedule by itself.
func judgeJobs(seen Objects, judge func(map[string]string, verdict)) {
	last := map[controller]run{}
	for _, job := range seen.Jobs {
		ended := runOf(job)
		schedule := slices.IndexFunc(job.OwnerReferences, func(owner metav1.OwnerReference) bool { return owner.Kind == "CronJob" })
		if schedule < 0 {
			if job.Annotations[healthIgnored] != "true" {
				judge(job.Labels, judgeJob(job.Name, ended))
			}
			continue
		}
		by := controller{"CronJob", job.Namespace, job.OwnerReferences[schedule].Name}
		if ended.at.After(last[by].at) {
			last[by] = ended
		}
	}
	for _, schedule := range seen.CronJobs {
		v := verdict{state: contract.StateOK}
		if ended := last[controller{"CronJob", schedule.Namespace, schedule.Name}]; ended.failed {
			v = verdict{state: contract.StateDegraded, reason: "The last run of " + schedule.Name + " failed" + inBrackets(ended.reason)}
		}
		judge(schedule.Labels, v)
	}
}

func judgeJob(name string, ended run) verdict {
	switch {
	case ended.at.IsZero():
		return verdict{state: contract.StateChanging, reason: "The job " + name + " is running"}
	case ended.failed:
		return verdict{state: contract.StateDegraded, reason: "The job " + name + " failed" + inBrackets(ended.reason)}
	}
	return verdict{state: contract.StateOK}
}
