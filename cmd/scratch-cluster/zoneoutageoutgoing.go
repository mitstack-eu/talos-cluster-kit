package main

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
)

var (
	readerPods = "/api/v1/namespaces/" + outageNamespace + "/pods?labelSelector=" + url.QueryEscape(appLabel+"="+outageReader)
	keeperPods = "/api/v1/namespaces/" + components.AutoscalerNamespace + "/pods?labelSelector=" +
		url.QueryEscape(keeperLabel+"="+components.RouteKeeperName)
)

// podLog is what pod logged since from; options are further parts of the request's query.
func (z *zoneOutage) podLog(ctx context.Context, pod kubeObject, from time.Time, options ...string) (string, error) {
	query := append([]string{"sinceTime=" + url.QueryEscape(from.UTC().Format(time.RFC3339))}, options...)
	var log string
	err := z.a.get(ctx, "/api/v1/namespaces/"+pod.Metadata.Namespace+"/pods/"+pod.Metadata.Name+"/log?"+strings.Join(query, "&"), &log)
	return log, err
}

// patientLog is podLog with time for the log of a whole Update, and with further tries.
func (z *zoneOutage) patientLog(ctx context.Context, pod kubeObject, from time.Time, options ...string) (log string, err error) {
	ctx, cancel := context.WithTimeout(ctx, 3*z.times.readLimit)
	defer cancel()
	err = z.until(ctx, func(ctx context.Context) error {
		log, err = z.podLog(ctx, pod, from, options...)
		return err
	})
	return log, err
}

type stampedLine struct {
	at   time.Time
	said string
}

// stampedSince are the lines at from or later of a log that was read with timestamps.
func stampedSince(log string, from time.Time) []stampedLine {
	var lines []stampedLine
	for _, line := range strings.Split(log, "\n") {
		stamp, said, _ := strings.Cut(line, " ")
		if at, err := time.Parse(time.RFC3339Nano, stamp); err == nil && !at.Before(from) {
			lines = append(lines, stampedLine{at, said})
		}
	}
	return lines
}

// readersIn are the reader pods in each location.
func (z *zoneOutage) readersIn(ctx context.Context) (map[string][]kubeObject, error) {
	nodes, err := z.list(ctx, "/api/v1/nodes")
	if err != nil {
		return nil, err
	}
	pods, err := z.list(ctx, readerPods)
	if err != nil {
		return nil, err
	}
	zones, readers := zonesOf(nodes), map[string][]kubeObject{}
	for _, pod := range pods {
		zone := zones[pod.Spec.NodeName]
		readers[zone] = append(readers[zone], pod)
	}
	return readers, nil
}

// awaitOutgoingCalls waits until a call of a pod in each location to the outside was answered, and says what was missing
// when that took too long.
func (z *zoneOutage) awaitOutgoingCalls(ctx context.Context) string {
	ctx, cancel := context.WithTimeout(ctx, z.times.firstAnswer)
	defer cancel()
	var why error
	if z.until(ctx, func(ctx context.Context) error {
		err := z.outgoingCallsAnswered(ctx)
		// The limit cuts the last try short, which says nothing of the readers.
		if why == nil || ctx.Err() == nil {
			why = err
		}
		return err
	}) == nil {
		return ""
	}
	return why.Error()
}

func (z *zoneOutage) outgoingCallsAnswered(ctx context.Context) error {
	// Kubernetes replaces an earlier run's readers one after another, and the log of a replaced one is gone.
	var set kubeObject
	if err := z.a.get(ctx, "/apis/apps/v1/namespaces/"+outageNamespace+"/daemonsets/"+outageReader, &set); err != nil {
		return err
	}
	fresh := set.Status.UpdatedNumberScheduled
	if set.Status.ObservedGeneration < set.Metadata.Generation {
		fresh = 0
	}
	if fresh < set.Status.DesiredNumberScheduled {
		return fmt.Errorf("this run's reader ran on %d of %d nodes", fresh, set.Status.DesiredNumberScheduled)
	}
	readers, err := z.readersIn(ctx)
	if err != nil {
		return err
	}
	for _, location := range controlplane.Locations {
		answered := false
		for _, pod := range readers[location] {
			log, err := z.podLog(ctx, pod, time.Now().Add(-readerLead))
			if err != nil {
				return fmt.Errorf("the log of the reader on %s: %w", pod.Spec.NodeName, err)
			}
			answered = answered || !firstAnswerAfter(readerReads(log)[fromPodOutbound], time.Time{}).IsZero()
		}
		if !answered {
			return errors.New("no outgoing call was answered from a pod in " + location)
		}
	}
	return nil
}

// readOutgoingCalls prints each gap in the outgoing calls of a pod in each location since the Update began. A gap does not
// fail the run, since the outbound route is without a gateway for a moment whenever it moves.
func (z *zoneOutage) readOutgoingCalls(ctx context.Context) {
	readers, err := z.readersIn(ctx)
	if err != nil {
		z.results.notTaken("outgoing calls during the Update", err.Error())
		return
	}
	for _, location := range controlplane.Locations {
		what := "outgoing calls from a pod in " + location
		reads, err := z.outgoingCalls(ctx, readers[location])
		if err != nil {
			z.results.notTaken(what+" during the Update", err.Error())
			continue
		}
		lines, _ := describeReads(what, reads, z.times.slow)
		for _, line := range lines {
			z.results.reading("during the Update, %s", line)
		}
	}
}

// outgoingCalls are the outgoing calls since the Update began of the first of readers that called throughout.
func (z *zoneOutage) outgoingCalls(ctx context.Context, readers []kubeObject) ([]timedRead, error) {
	why := errors.New("no reader runs there")
	for _, pod := range readers {
		log, err := z.patientLog(ctx, pod, z.updateBegan.Add(-readerLead))
		if err != nil {
			why = err
			continue
		}
		reads := readerReads(log)[fromPodOutbound]
		slices.SortStableFunc(reads, func(a, b timedRead) int { return a.at.Compare(b.at) })
		first := slices.IndexFunc(reads, func(r timedRead) bool { return !r.at.Before(z.updateBegan) })
		switch {
		case first < 0:
			why = errors.New("its reader logged no call since the Update began")
		case reads[0].at.After(z.updateBegan):
			why = fmt.Errorf("its first call began %s after the Update did", seconds(reads[0].at.Sub(z.updateBegan)))
		default:
			return reads[first:], nil
		}
	}
	return nil, why
}

// readKeepers prints what each route keeper logged since the Update began, since the Update moves the route while they
// watch it.
func (z *zoneOutage) readKeepers(ctx context.Context) {
	keepers, err := z.list(ctx, keeperPods)
	if err != nil {
		z.results.notTaken("what the route keepers did during the Update", err.Error())
		return
	}
	if len(keepers) == 0 {
		z.results.reading("no route keeper runs at the end of the Update")
	}
	for _, pod := range keepers {
		keeper := "the route keeper on " + pod.Spec.NodeName
		log, err := z.patientLog(ctx, pod, z.updateBegan, "timestamps=true")
		if err != nil {
			z.results.notTaken("what "+keeper+" did during the Update", err.Error())
			continue
		}
		lines := stampedSince(log, z.updateBegan)
		if len(lines) == 0 {
			z.results.reading("during the Update, %s logged nothing, as it does while it finds no fault", keeper)
		}
		for _, line := range lines {
			z.results.reading("%s %s said: %s", utcTenths(line.at), keeper, strings.TrimPrefix(line.said, components.RouteKeeperName+": "))
		}
	}
}
