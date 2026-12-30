package controlplane

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/gateway"
)

// InstallWait outlasts any call that may still be making an install: twice block-kit's contract.VerbTimeout, which this
// module cannot import, and a minute between Hetzner's clock and the block's.
const InstallWait = 5 * time.Minute

// madeByInstall is the mark of the install that minted ca and makes count servers.
func madeByInstall(ca gateway.CA, count int) string {
	return fmt.Sprintf("%s-%d", labelDigest(string(ca.Cert)), count)
}

// cutOffInstallStep finds an install cut off before it made every server or before the block kept its gateway CA, which
// nothing can finish, since only the call that made it held the keys. It gives no step while that call may still run,
// then one that deletes the first gateway, so installStep clears the rest and installs anew. An install whose gateway
// joined a network is another call's, and one with no mark an earlier release's, so neither is ever cut.
func (p Plane) cutOffInstallStep(st State) (step Step, ok, cut bool) {
	gw, has := st.GatewayIn(GatewayLocation)
	mark := gw.Labels[KeyMadeBy]
	minted, count, install := strings.Cut(mark, "-")
	if !has || !install || len(gw.PrivateIPs) > 0 || len(st.Servers[RoleNode]) > 0 || len(st.Snapshots) > 0 {
		return Step{}, false, false
	}
	made := 0
	for _, servers := range st.Servers {
		for _, s := range servers {
			if s.Labels[KeyMadeBy] == mark {
				made++
			}
		}
	}
	keptCA := !p.KeepsGatewayCA || p.GatewayCA != nil && labelDigest(string(p.GatewayCA.Cert)) == minted
	if strconv.Itoa(made) == count && keptCA {
		return Step{}, false, false
	}
	if p.now().Sub(gw.Created) < InstallWait {
		return Step{}, false, true
	}
	return Step{"delete the gateway of an install that was cut off, so every server is made anew", func(ctx context.Context) error {
		now, found, err := p.API.GetServer(ctx, gw.ID)
		if err != nil || !found {
			return err
		}
		if len(now.PrivateIPs) > 0 {
			return fmt.Errorf("server %d joined a network, so another call went on with its install and nothing was deleted", gw.ID)
		}
		if err := p.API.DeleteServer(ctx, gw.ID); err != nil {
			return fmt.Errorf("deleting the gateway %d of an install that was cut off: %w", gw.ID, err)
		}
		return nil
	}}, true, true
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
