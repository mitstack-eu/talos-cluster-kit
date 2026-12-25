package main

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/hetznercloud/hcloud-go/v2/hcloud"
)

// otherServer is a server of the project that is not the run's, with everything a lost or changed one would show.
type otherServer struct {
	name, reads string
}

func newOtherServer(s *hcloud.Server) otherServer {
	reads := []string{string(s.Status)}
	if s.ServerType != nil {
		reads = append(reads, s.ServerType.Name)
	}
	if s.Location != nil {
		reads = append(reads, "in "+s.Location.Name)
	}
	reads = append(reads, fmt.Sprintf("at %s and %s", s.PublicNet.IPv4.IP, s.PublicNet.IPv6.IP))
	for _, private := range s.PrivateNet {
		reads = append(reads, "at "+private.IP.String())
	}
	for _, key := range slices.Sorted(maps.Keys(s.Labels)) {
		reads = append(reads, key+"="+s.Labels[key])
	}
	return otherServer{name: fmt.Sprintf("%s (%d)", s.Name, s.ID), reads: strings.Join(reads, ", ")}
}

// otherServers lists every server of the project that is not the run's, by id.
func (z *zoneOutage) otherServers(ctx context.Context) (map[int64]otherServer, error) {
	servers, err := z.hc.Server.All(ctx)
	if err != nil {
		return nil, fmt.Errorf("listing the project's other servers: %w", err)
	}
	others := map[int64]otherServer{}
	for _, s := range servers {
		if !z.in.label.ownsHetznerResource(s.Labels) {
			others[s.ID] = newOtherServer(s)
		}
	}
	return others, nil
}

// compareOthers fails the run when a server of the project that is not the run's came, went or changed since the run
// began, though it may have been someone else who changed it.
func (z *zoneOutage) compareOthers(ctx context.Context) {
	if z.others == nil {
		return
	}
	now, err := z.otherServers(ctx)
	if err != nil {
		z.results.notTaken("whether the project's other servers are unchanged", err.Error())
		return
	}
	const other = "another server of the project "
	var names []string
	same := true
	for _, id := range slices.Sorted(maps.Keys(z.others)) {
		before := z.others[id]
		names = append(names, before.name)
		after, held := now[id]
		switch {
		case !held:
			z.results.failed(other+"went during the run: %s, which was %s", before.name, before.reads)
			same = false
		case after != before:
			z.results.failed(other+"changed during the run: %s was %s, and is %s: %s", before.name, before.reads, after.name, after.reads)
			same = false
		}
	}
	for _, id := range slices.Sorted(maps.Keys(now)) {
		if _, held := z.others[id]; !held {
			z.results.failed(other+"came during the run: %s, which is %s", now[id].name, now[id].reads)
			same = false
		}
	}
	switch {
	case same && len(names) == 0:
		z.results.reading("the project holds no other server, at %s as when the run began", utc(time.Now()))
	case same:
		z.results.reading("the project's other servers are unchanged since the run began: %s", strings.Join(names, ", "))
	}
}
