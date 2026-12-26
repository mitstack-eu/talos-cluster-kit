package controlplane

import (
	"context"
	"fmt"
	"slices"
	"time"
)

// ReportRequest asks the cluster for a node report made after since, without waiting for the next scheduled one: at
// once, or once the gateway at the address gateway serves when it names one.
type ReportRequest func(since time.Time, gateway string)

func (ask ReportRequest) send(since time.Time, gateway string) {
	if ask != nil {
		ask(since, gateway)
	}
}

// MarkRemoval records on s that its removal for plan begins now, asks for the node report made after that, which alone
// may judge the removal, and returns when it began.
func (p Plane) MarkRemoval(ctx context.Context, s Server, plan string) (time.Time, error) {
	labels := BeginRemoval(s, p.now(), plan)
	if err := p.API.SetServerLabels(ctx, s.ID, labels); err != nil {
		return time.Time{}, err
	}
	began, _ := RemovalBegan(Server{Labels: labels}, plan)
	p.AwaitReport.send(began, "")
	return began, nil
}

func (p Plane) beginRemovalStep(r removal) Step {
	old := r.gw
	return Step{"begin replacing the gateway in " + old.Location + ", so only a node report read after now judges the others", func(ctx context.Context) error {
		began, err := p.MarkRemoval(ctx, old, r.plan)
		if err != nil {
			return err
		}
		if r.served != "" {
			p.notify(ctx, "%s", r.served)
		}
		p.notify(ctx, "began replacing %s, %s, at %s; only a node report made after that can allow its deletion", gatewayName(old), r.why, began.Format(time.RFC3339))
		return nil
	}}
}

// successorCreated tells when a running cluster's gateway was created, and asks for a report once it serves at address.
func (p Plane) successorCreated(ctx context.Context, gw Server, address string) {
	p.notify(ctx, "created %s at %s", gatewayName(gw), gw.Created.UTC().Format(time.RFC3339))
	p.AwaitReport.send(gw.Created, address)
}

// lastServed names the newest gateway built from this release's list and the report that reads it serving, and is empty
// when there is none.
func (p Plane) lastServed(ctx context.Context, r replacement) (string, error) {
	if len(r.current) == 0 {
		return "", nil
	}
	newest := slices.MaxFunc(r.current, func(a, b Server) int { return a.Created.Compare(b.Created) })
	reading, err := p.reading(ctx, newest, newest.Created)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s, created at %s, serves: %s", gatewayName(newest), newest.Created.UTC().Format(time.RFC3339), reading.Detail), nil
}
