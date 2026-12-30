package controlplane

import (
	"context"
	"errors"
	"fmt"

	"github.com/mitstack-eu/talos-cluster-kit/gateway"
)

// madeByInstall is the mark of the install that minted ca and makes count servers.
func madeByInstall(ca gateway.CA, count int) string {
	return fmt.Sprintf("%s-%d", labelDigest(string(ca.Cert)), count)
}

// deleteMadeBy deletes each server that carries mark, which the call that failed with cause put on its own, and finds
// one whose create Hetzner took while its answer was lost. It leaves them all once one joined a network, since only
// another call attaches it.
func (p Plane) deleteMadeBy(ctx context.Context, mark string, cause error) error {
	servers, err := p.API.ListServers(ctx, p.Selector()+","+KeyMadeBy+"="+mark)
	if err != nil {
		return errors.Join(cause, fmt.Errorf("listing the servers of the failed create: %w", err))
	}
	for _, s := range servers {
		if len(s.PrivateIPs) > 0 {
			return errors.Join(cause, fmt.Errorf("server %d, which the failed create made, joined a network, so another call uses it and the %d servers of that create stay", s.ID, len(servers)))
		}
	}
	errs := []error{cause}
	for _, s := range servers {
		if err := p.API.DeleteServer(ctx, s.ID); err != nil {
			errs = append(errs, fmt.Errorf("deleting the %s %d of the failed create: %w", s.Labels[KeyRole], s.ID, err))
		}
	}
	return errors.Join(errs...)
}
