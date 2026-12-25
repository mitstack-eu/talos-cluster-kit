package main

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/helpers/callhold"
)

// lostRoute is in the kit's words for an outbound route whose gateway does not serve, and in no other problem it names.
const lostRoute = "default route goes to"

// kitCalls are the calls the platform makes to the cluster's kit, which runs outside the cluster here.
type kitCalls struct {
	observe func(context.Context) (contract.Observation, error)
	// repair is one call that repairs the cluster, which takes the one step the cluster needs next.
	repair func(context.Context) error
	// reported is when the platform received the newest node report, and the zero time while it holds none.
	reported func(context.Context) (time.Time, error)
}

// readRepair times how the cluster gets its way out back when the outbound route's gateway went off with the location,
// and fails the run when it does not.
func (o *outage) readRepair(ctx context.Context, w *watch, kit kitCalls) {
	ctx, cancel := context.WithTimeout(ctx, o.z.times.routeOutageMost)
	defer cancel()
	reported, to := o.awaitHealthCheck(ctx, kit)
	o.sayOutgoingStopped(ctx)
	if to.IsValid() {
		o.z.results.reading("the cluster moved the outbound route from %s to %s itself, before a health check was due, and the check first read it there %s "+
			"after %s was switched off", o.route, to, o.since(time.Now()), o.location)
	} else if to = o.repairRoute(ctx, kit, reported); !to.IsValid() {
		return
	}
	o.awaitOutgoing(ctx, w, time.Now())
}

// movedTo is the gateway the outbound route leads through once that is another one than before the outage, and the zero
// address until then.
func (o *outage) movedTo(ctx context.Context) (netip.Addr, error) {
	route, err := o.z.routeGateway(ctx)
	if err != nil || route == o.route {
		return netip.Addr{}, err
	}
	return route, nil
}

// awaitHealthCheck waits until the cluster was silent for as long as the platform waits before a health check, and
// returns when its newest node report came, with the gateway of a route that moved meanwhile.
func (o *outage) awaitHealthCheck(ctx context.Context, kit kitCalls) (time.Time, netip.Addr) {
	reported := o.began
	for round := 0; ; round++ {
		at, err := kit.reported(ctx)
		if err == nil && !at.IsZero() {
			reported = at
		}
		if to, _ := o.movedTo(ctx); to.IsValid() {
			return reported, to
		}
		left := time.Until(reported.Add(o.z.times.silence))
		if left <= 0 {
			if err != nil {
				o.z.results.reading("the node reports were not read while %s was off, so a health check is due by the last answer: %v", o.location, err)
			}
			o.z.results.reading("the newest node report came at %s, %s before the health check", utc(reported), seconds(time.Since(reported)))
			return reported, netip.Addr{}
		}
		if askAgain(ctx, min(left, callhold.Grow(o.z.times.retry, longestAsk, round))) != nil {
			return reported, netip.Addr{}
		}
	}
}

// repairRoute has the kit find the lost gateway and repair the cluster until its route leads elsewhere, and asks for no
// repair after that, since the next one would switch the gateway on. It returns where the route leads then.
func (o *outage) repairRoute(ctx context.Context, kit kitCalls, reported time.Time) netip.Addr {
	limit := o.z.times.silence + o.z.times.repairMost
	inTime, cancel := context.WithDeadline(ctx, reported.Add(limit))
	defer cancel()
	allowed := fmt.Sprintf("%s after the newest node report, which is the %s until a health check and a margin of %s",
		limit, o.z.times.silence, o.z.times.repairMost)
	if err := o.z.untilSpaced(inTime, func(ctx context.Context) error {
		obs, err := kit.observe(ctx)
		if err == nil && (obs.State == contract.Present || !strings.Contains(obs.StatusDetail, lostRoute)) {
			err = fmt.Errorf("the kit read the cluster %s: %s", obs.State, obs.StatusDetail)
		}
		if err == nil {
			o.z.results.reading("a health check found the gateway of the outbound route, %s, gone %s after %s was switched off: %s",
				o.route, o.since(time.Now()), o.location, obs.StatusDetail)
		}
		return err
	}); err != nil {
		o.z.results.failed("no health check found the gateway of the outbound route, %s, gone %s: %v", o.route, allowed, err)
		return netip.Addr{}
	}
	var to netip.Addr
	if err := o.z.untilSpaced(inTime, func(limited context.Context) error {
		// The deadline cuts no repair, since the kit deletes the old route before it adds the new one.
		repaired := kit.repair(ctx)
		var err error
		if to, err = o.movedTo(limited); err == nil && !to.IsValid() {
			err = errors.New("the route did not change")
		}
		if to.IsValid() {
			return nil
		}
		return errors.Join(repaired, err)
	}); err != nil {
		o.z.results.failed("the outbound route still led through %s, a gateway that was off, %s: %v", o.route, allowed, err)
		return netip.Addr{}
	}
	o.z.results.reading("the repair moved the outbound route from %s to %s %s after %s was switched off, which is %s after the newest node report",
		o.route, to, o.since(time.Now()), o.location, seconds(time.Since(reported)))
	return to
}

// sayOutgoingStopped prints when the calls of a pod in each location that stayed on first went unanswered.
func (o *outage) sayOutgoingStopped(ctx context.Context) {
	for _, zone := range o.remaining {
		reads, err := o.podReads(ctx, zone, o.began.Add(-readerLead))
		if err != nil {
			o.z.results.notTaken("when outgoing calls from a pod in "+zone+" stopped", err.Error())
			continue
		}
		since, err := o.sinceItBegan(reads[fromPodOutbound])
		if err != nil {
			o.z.results.notTaken("when outgoing calls from a pod in "+zone+" stopped", err.Error())
			continue
		}
		if i := slices.IndexFunc(since, func(r timedRead) bool { return r.problem != "" }); i < 0 {
			o.z.results.reading("outgoing calls from a pod in %s never stopped after %s was switched off", zone, o.location)
		} else {
			o.z.results.reading("outgoing calls from a pod in %s stopped %s after %s was switched off, at %s", zone, o.since(since[i].at), o.location, utc(since[i].at))
		}
	}
}

// awaitOutgoing waits until a call from a pod in each location that stayed on is answered again, counts what visitors
// saw up to then, and keeps the location off until each of their reads can be judged after it too.
func (o *outage) awaitOutgoing(ctx context.Context, w *watch, moved time.Time) {
	answered := make([]time.Time, len(o.remaining))
	var zones sync.WaitGroup
	for i, zone := range o.remaining {
		zones.Go(func() {
			if err := o.z.until(ctx, func(ctx context.Context) error {
				reads, err := o.podReads(ctx, zone, moved)
				if err == nil {
					if answered[i] = firstAnswerAfter(reads[fromPodOutbound], moved); answered[i].IsZero() {
						err = errors.New("its reader logged no answer since")
					}
				}
				return err
			}); err != nil {
				o.z.results.failed("outgoing calls from a pod in %s were not answered again after the outbound route moved, up to %s after %s was switched off: %v",
					zone, o.since(time.Now()), o.location, err)
				return
			}
			o.z.results.reading("outgoing calls from a pod in %s were answered again %s after %s was switched off, at %s",
				zone, o.since(answered[i]), o.location, utc(answered[i]))
		})
	}
	zones.Wait()
	if slices.ContainsFunc(answered, time.Time.IsZero) {
		return
	}
	back := slices.MaxFunc(answered, time.Time.Compare)
	for _, what := range o.visited(w) {
		during := slices.DeleteFunc(w.of(what, o.began), func(r timedRead) bool { return r.at.After(back) })
		counted, _ := describeReads(what, during, o.z.times.slow)
		o.z.results.reading("for the %s from the start of the outage of %s until outgoing calls were answered again, %s", o.since(back), o.location, counted[0])
	}
	w.awaitJudgeable(ctx, o.visited(w), back)
}
