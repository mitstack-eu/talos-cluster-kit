package components

import "slices"

const (
	// reportFinishedJobsName is the served manifest that lets the node report give its own finished Jobs the one-day
	// TTL, behind the policy that limits it.
	reportFinishedJobsName = "mitstack-report-finished-jobs"
	// leaseFinishedJobsName is the same for the telemetry lease job, which only a plane that leases its push token runs.
	leaseFinishedJobsName = "mitstack-lease-finished-jobs"
)

// WithLeaseFinishedJobs adds the telemetry lease job's right to give its own CronJob's finished Jobs the one-day TTL,
// with the policy that limits it, to the served manifests of a plane that runs the lease job.
func (s Set) WithLeaseFinishedJobs() Set {
	if slices.ContainsFunc(s.Served, func(m Manifest) bool { return m.Name == leaseFinishedJobsName }) {
		return s
	}
	s.Served = append(slices.Clone(s.Served), defaultManifest(leaseFinishedJobsName, "finished-jobs/lease.yaml"))
	return s
}
