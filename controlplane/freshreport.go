package controlplane

// A gateway step that waits on a node report asks for one as it begins, and its events name the instants it waited between.

import (
	"context"
	"fmt"
	"slices"
	"time"
)

func (p Plane) awaitReport(since time.Time, gateway string) {
	if p.AwaitReport != nil {
		p.AwaitReport(since, gateway)
	}
}

// beginRemovalStep records on r's gateway when its removal began, which every reading that allows its deletion must follow.
func (p Plane) beginRemovalStep(r removal) Step {
	old := r.gw
	return Step{"begin replacing the gateway in " + old.Location + ", so only a node report read after now judges the others", func(ctx context.Context) error {
		labels := BeginRemoval(old, p.now(), r.plan)
		if err := p.API.SetServerLabels(ctx, old.ID, labels); err != nil {
			return err
		}
		began, _ := RemovalBegan(Server{Labels: labels}, r.plan)
		if r.served != "" {
			p.notify(ctx, "%s", r.served)
		}
		p.notify(ctx, "began replacing %s, %s, at %s; only a node report made after that can allow its deletion", gatewayName(old), r.why, began.Format(time.RFC3339))
		p.awaitReport(began, "")
		return nil
	}}
}

// successorCreated tells when a running cluster's gateway was created, and asks for a report once it serves at address.
func (p Plane) successorCreated(ctx context.Context, gw Server, address string) {
	p.notify(ctx, "created %s at %s", gatewayName(gw), gw.Created.UTC().Format(time.RFC3339))
	p.awaitReport(gw.Created, address)
}

// lastServed names the report that read the newest gateway built from this release's list serving, empty before the
// upgrade built one.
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
