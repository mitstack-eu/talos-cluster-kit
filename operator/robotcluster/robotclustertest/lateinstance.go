package robotclustertest

import (
	"context"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
)

// AfterReadOf restarts the cluster on a Hetzner client that runs meanwhile after each answer on how server stands, the
// plane's last read before it commits a member removal. An instance that meanwhile starts has the client without it.
func (e *Env) AfterReadOf(server int64, meanwhile func()) {
	e.interpose(func(api controlplane.API, run func()) controlplane.API {
		return afterRead{API: api, server: server, run: run}
	}, meanwhile)
}

// BeforeOrderOf is AfterReadOf for the moment before Hetzner takes the order of a server of role.
func (e *Env) BeforeOrderOf(role controlplane.Role, meanwhile func()) {
	e.interpose(func(api controlplane.API, run func()) controlplane.API {
		return beforeOrder{API: api, role: role, run: run}
	}, meanwhile)
}

func (e *Env) interpose(wrap func(controlplane.API, func()) controlplane.API, meanwhile func()) {
	cloudAPI := e.Config.CloudAPI
	e.Config.CloudAPI = func(token string) controlplane.API {
		return wrap(cloudAPI(token), func() {
			e.Config.CloudAPI = cloudAPI
			meanwhile()
		})
	}
	e.Restart()
}

type afterRead struct {
	controlplane.API
	server int64
	run    func()
}

func (a afterRead) GetServer(ctx context.Context, id int64) (controlplane.Server, bool, error) {
	server, found, err := a.API.GetServer(ctx, id)
	if id == a.server {
		a.run()
	}
	return server, found, err
}

type beforeOrder struct {
	controlplane.API
	role controlplane.Role
	run  func()
}

func (b beforeOrder) CreateServers(ctx context.Context, specs ...controlplane.ServerSpec) ([]controlplane.Server, error) {
	if specs[0].Labels[controlplane.KeyRole] == string(b.role) {
		b.run()
	}
	return b.API.CreateServers(ctx, specs...)
}
