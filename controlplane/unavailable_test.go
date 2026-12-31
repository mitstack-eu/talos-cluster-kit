package controlplane_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	deleteRoute = "POST /networks/3/actions/delete_route"
	addRoute    = "POST /networks/3/actions/add_route"
	detach      = "POST /servers/7/actions/detach_from_network"
	setAliases  = "POST /servers/7/actions/change_alias_ips"
	askAction   = "GET /actions"

	unavailable = `{"error": {"code": "unavailable", "message": "service unavailable"}}`
	bodiless    = ""
	invalid     = `{"error": {"code": "invalid_input", "message": "invalid gateway"}}`
	overlaps    = `{"error": {"code": "invalid_input", "message": "route overlaps with another route"}}`
	locked      = `{"error": {"code": "locked", "message": "server is locked"}}`
	finished    = `{"action": ` + finishedAction + `}`
	started     = `{"action": {"id": 5, "command": "x", "status": "running", "progress": 0, "resources": []}}`
)

// answering gives each method and path its answers in turn, the last one for good, and records the calls sent.
func answering(t *testing.T, backoff func(int) time.Duration, answers map[string][]string) (controlplane.API, *sentThrough) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		call := r.Method + " " + r.URL.Path
		answer := answers[call][0]
		if len(answers[call]) > 1 {
			answers[call] = answers[call][1:]
		}
		w.Header().Set("Content-Type", "application/json")
		switch answer {
		case unavailable, bodiless:
			w.WriteHeader(http.StatusServiceUnavailable)
		case invalid, overlaps, locked:
			w.WriteHeader(http.StatusUnprocessableEntity)
		}
		_, _ = w.Write([]byte(answer))
	}))
	t.Cleanup(srv.Close)
	client := &sentThrough{next: srv.Client().Transport}
	return controlplane.NewAPIAt(srv.URL, "token", "mitstack-test", controlplane.Calls{HTTP: &http.Client{Transport: client}, PollBackoff: backoff}), client
}

func atOnce(int) time.Duration { return 0 }

// moveRoute moves the default route from 10.0.0.2 to 10.0.0.3, and fails when the network's route is then not via want.
func moveRoute(want string) func(context.Context, controlplane.API) error {
	return func(ctx context.Context, api controlplane.API) error {
		route, err := controlplane.RouteVia(ctx, api, 3, controlplane.Route{Destination: controlplane.DefaultRoute, Gateway: "10.0.0.2"}, "10.0.0.3")
		if err == nil && route.Gateway != want {
			return fmt.Errorf("the route goes via %s, want %s", route.Gateway, want)
		}
		return err
	}
}

func setAlias(ctx context.Context, api controlplane.API) error {
	return api.SetAliasIPs(ctx, 7, 3, []string{"10.0.0.2"})
}

func TestHetznerAdapter_RepeatsAWaitAndTheSecondHalfOfASwitchThatHetznerAnswersWithA503(t *testing.T) {
	const readNetwork, listNetworks, readServer = "GET /networks/3", "GET /networks", "GET /servers/7"
	network := func(routes string) string { return `{"id": 3, "ip_range": "10.0.0.0/16", "routes": [` + routes + `]}` }
	via := func(gateway string) string {
		return network(`{"destination": "0.0.0.0/0", "gateway": "` + gateway + `"}`)
	}
	server := func(aliases string) string {
		return `{"server": {"id": 7, "public_net": {}, "private_net": [{"network": 3, "ip": "10.0.0.240", "alias_ips": [` + aliases + `]}]}}`
	}
	success := actionOnAsk(1, 1)
	for name, tc := range map[string]struct {
		call    func(context.Context, controlplane.API) error
		answers map[string][]string
		sent    []string
		fails   string
	}{
		"the wait for the route's delete": {moveRoute("10.0.0.3"),
			map[string][]string{deleteRoute: {started}, askAction: {unavailable, success}, addRoute: {finished}},
			[]string{deleteRoute, askAction, askAction, addRoute}, ""},
		"the wait for the route's delete, for good": {moveRoute(""),
			map[string][]string{deleteRoute: {started}, askAction: {unavailable}},
			append([]string{deleteRoute}, slices.Repeat([]string{askAction}, 6)...), "deleting the default route via 10.0.0.2"},
		"the route's add": {moveRoute("10.0.0.3"),
			map[string][]string{deleteRoute: {finished}, addRoute: {unavailable, finished}, readNetwork: {`{"network": ` + network("") + `}`}},
			[]string{deleteRoute, addRoute, readNetwork, addRoute}, ""},
		"the route's add, carried out, and the first read after it": {moveRoute("10.0.0.3"),
			map[string][]string{deleteRoute: {finished}, addRoute: {unavailable}, readNetwork: {bodiless, `{"network": ` + via("10.0.0.3") + `}`}},
			[]string{deleteRoute, addRoute, readNetwork, readNetwork}, ""},
		"the route's add, which it lists only after refusing the next for it": {moveRoute("10.0.0.3"),
			map[string][]string{deleteRoute: {finished}, addRoute: {bodiless, overlaps},readNetwork: {`{"network": ` + network("") + `}`, `{"network": ` + via("10.0.0.3") + `}`}},
			[]string{deleteRoute, addRoute, readNetwork, addRoute, readNetwork}, ""},
		"the route's add, before which another caller set one": {moveRoute("10.0.0.4"),
			map[string][]string{deleteRoute: {finished}, addRoute: {unavailable}, readNetwork: {`{"network": ` + via("10.0.0.4") + `}`},
				listNetworks: {`{"networks": [` + via("10.0.0.4") + `]}`}},
			[]string{deleteRoute, addRoute, readNetwork, listNetworks}, ""},
		"the route's add, for good, or refusing the next for one it never lists": {moveRoute(""),
			map[string][]string{deleteRoute: {finished}, addRoute: {unavailable, unavailable, overlaps}, readNetwork: {`{"network": ` + network("") + `}`},
				listNetworks: {`{"networks": [` + network("") + `]}`}},
			slices.Concat([]string{deleteRoute, addRoute}, slices.Repeat([]string{readNetwork, addRoute}, 5), []string{listNetworks}),
			"the default route via 10.0.0.2 is deleted and the network has none until the next call adds it"},
		"but sends an add it refuses once": {moveRoute(""),
			map[string][]string{deleteRoute: {finished}, addRoute: {invalid}, listNetworks: {`{"networks": [` + network("") + `]}`}},
			[]string{deleteRoute, addRoute, listNetworks}, "invalid_input"},
		"the wait for the address's detach": {func(ctx context.Context, api controlplane.API) error { return api.DetachServerFromNetwork(ctx, 7, 3) },
			map[string][]string{detach: {started}, askAction: {bodiless, success}}, []string{detach, askAction, askAction}, ""},
		"the address's move": {setAlias, map[string][]string{setAliases: {unavailable, finished}, readServer: {server("")}},
			[]string{setAliases, readServer, setAliases}, ""},
		"the address's move, still under way at the next": {setAlias, map[string][]string{setAliases: {unavailable, locked}, readServer: {server(""), server(`"10.0.0.2"`)}},
			[]string{setAliases, readServer, setAliases, readServer}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			api, client := answering(t, atOnce, tc.answers)

			err := tc.call(t.Context(), api)

			if tc.fails == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.fails)
			}
			assert.Equal(t, tc.sent, client.sent, "the calls sent")
		})
	}
}

func TestHetznerAdapter_SendsNoRepeatOnceItsTimeOrItsContextHasEnded(t *testing.T) {
	for name, pause := range map[string]time.Duration{"a pause past the limit": time.Hour, "a context that ends in the pause": 8 * time.Second} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			api, client := answering(t, func(int) time.Duration {
				if pause < time.Hour {
					cancel()
				}
				return pause
			}, map[string][]string{setAliases: {unavailable}})

			err := setAlias(ctx, api)

			require.ErrorContains(t, err, "service unavailable")
			assert.Equal(t, pause < time.Hour, strings.Contains(err.Error(), context.Canceled.Error()), "%v names the context's end", err)
			assert.Equal(t, []string{setAliases}, client.sent, "the calls sent")
		})
	}
}
