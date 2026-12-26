# How to list a Hetzner project once per request

This page is for a block author whose block reads one Cloud control plane
several times in a request, or once per resource in a health check. Hetzner caps
the calls it answers in an hour, so the kit can keep each list for as long as
one request or one health check lasts. Back to [the README](../README.md).

Each `Plane.Read` lists five kinds of resource: servers, load balancers,
networks, firewalls and snapshots. Unless you wrap the API as below, every read
lists all five again.

## Keep the lists for one request

Wrap the plane's API and hand it a function that finds the request's
`RequestReads` in the context:

```go
type requestReadsKey struct{}

readsOf := func(ctx context.Context) *controlplane.RequestReads {
	reads, _ := ctx.Value(requestReadsKey{}).(*controlplane.RequestReads)
	return reads
}
plane.API = controlplane.ReadOncePerRequest(controlplane.NewAPI(token, "my-cluster-block", calls), readsOf)
ctx = context.WithValue(ctx, requestReadsKey{}, controlplane.NewRequestReads())
```

- `ReadOncePerRequest` must be the outermost wrapper. A plane whose API is
  another wrapper around it lists on every read.
- A read is kept only when all five lists answered. Every write drops what was
  kept, both when it starts and when it ends.
- `AvailableServerTypes` is kept per location, and a write does not drop it.
- Every other list method, such as `ListServers`, always asks Hetzner. Use one
  of those in a loop that waits for the Cloud to change, because a kept
  `Plane.Read` would never show the change.
- Run a background job that outlives its request under
  `controlplane.WithoutRequestReads(ctx)`. Its reads then always list, and its
  writes still drop what the request kept.

## Share the lists over one health check

A health check sends the block one request per resource, and each carries the
same check id, which block-kit hands over as `CheckID` in `events.Envelope`.
`controlplane.CheckReads` lets those requests share their lists.
`For(subscription, checkID)` returns the reads to use:

| The request carries | It gets |
|---|---|
| The check id seen last for this subscription | That check's reads |
| A new check id | Fresh reads, which replace the earlier check's |
| No check id, such as a subscribe | Reads of its own, and the kept check ends |

A write from any request also ends the subscription's kept check. Two requests
of one check that run at the same moment may each list.

`Plane.ReadNetworks` lists only the networks, for a check that needs no more,
such as one that reads a dedicated server's labels. A later `Plane.Read` reuses
that list, and it stays kept when another list fails.

The robot cluster module, `operator/robotcluster`, already wires both in. The
code is in `controlplane/requestreads.go`.
