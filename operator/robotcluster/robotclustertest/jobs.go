package robotclustertest

import (
	"context"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/stretchr/testify/require"
)

// RunJobs runs each queued read and install of the dedicated server, whether or not the gateway holds its address.
func (e *Env) RunJobs() {
	for _, run := range e.takeJobs() {
		run()
	}
}

// ReleaseJobs starts each queued read and install on its own, so an unsubscribe that stops it finds it running, and
// stops what runs when the test ends.
func (e *Env) ReleaseJobs() {
	if !e.released {
		e.released = true
		e.T.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			require.NoError(e.T, e.Cluster.StopJob(ctx, e.Sub), "a read or install the test left")
		})
	}
	for _, run := range e.takeJobs() {
		e.running.Add(1)
		go func() {
			defer e.running.Add(-1)
			run()
		}()
	}
}

// QueuedJobs counts the reads and installs queued and not yet run.
func (e *Env) QueuedJobs() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.queued)
}

func (e *Env) takeJobs() (queued []func()) {
	with(&e.mu, func() { queued, e.queued = e.queued, nil })
	return queued
}

// Restart drops the queued reads and installs and builds the cluster again from its Config, as the operator's process
// restarting does.
func (e *Env) Restart() {
	e.takeJobs()
	e.Cluster, e.hooks = robotcluster.New(e.Config), nil
}
