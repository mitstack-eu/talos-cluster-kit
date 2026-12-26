// A fake cluster in three locations that loses what a test switches off at Hetzner and wins it back when it is switched on.
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hetznercloud/hcloud-go/v2/hcloud"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
)

type worldServer struct {
	name, location, address string
	labels                  map[string]string
	on                      bool
}

type worldEntrance struct {
	location, address, name string
	labels                  map[string]string
	on                      bool
}

// outageWorld is the Hetzner project, the Kubernetes API, the cluster repository and the web entrances of one run.
type outageWorld struct {
	mu        sync.Mutex
	servers   map[int64]*worldServer
	entrances map[int64]*worldEntrance
	route     string
	// networkLabels are where the kit records what an upgrade asked it to replace.
	networkLabels map[string]string
	// apiAddress is the API load balancer's address on the network, and empty while it is off it.
	apiAddress string
	apiTargets []object
	// around are the control-plane nodes the check reached the API at itself.
	around []string
	// calls are the changes asked of Hetzner, in order.
	calls   []string
	objects map[string]object
	version map[string]int
	latest  int
	changed chan struct{}

	sealingKey, sealingCertificate []byte
	files                          map[string]string
	// history are the repository's commits, the oldest first.
	history  []worldCommit
	registry http.Handler

	// solo is the location of the one instance of web/solo.
	solo string
	// broken names what this world does wrong.
	broken map[string]bool
	// refusals is how often Hetzner still refuses an action, named as calls names it; a negative number never ends.
	refusals map[string]int
	// goingOff are the servers and load balancers that read on until the action that switches them off ends.
	goingOff []int64
	// renamed is the reverse name an entrance comes back with, when set.
	renamed string
	lines   []string

	// reported is when the cluster last sent a node report, which it does while its outbound route leads anywhere.
	reported time.Time
	// hasty is set once a health check came before the platform would send one.
	hasty bool
	// repairs is how often the check asked the kit to repair the cluster.
	repairs int
	// kept is when the cluster's route keeper moved the outbound route.
	kept time.Time
	// keeperLogs is how often a route keeper's log was served.
	keeperLogs int
	// readerLog, when set, is what each reader logged, by its pod's name.
	readerLog func(pod string) string
	// gatewayLog, when set, is what the pod that asks the gateways logged.
	gatewayLog string
	// readerImage is the image the check gave its readers, which run it only when the gateways mirror it.
	readerImage string
}

// mirroredTools is the one tools image this world's gateways mirror: the one its node report runs.
const mirroredTools = "registry.example.org/tools@sha256:standing"

// keeperNotices is how long this world's route keeper takes to find the route's gateway gone.
const keeperNotices = 100 * time.Millisecond

// keepRoute moves the outbound route off a gateway that is off, as a route keeper does, and takes w.mu as held.
func (w *outageWorld) keepRoute() {
	lost := w.route == "10.0.0.2" && !w.servers[21].on
	if !w.broken["a route keeper runs"] || w.broken["the route keeper moves nothing"] || !lost || time.Since(w.reported) < keeperNotices {
		return
	}
	w.route, w.kept = "10.0.0.3", time.Now()
}

// worldSilence is how long this world's platform waits for a node report before it sends a health check.
const worldSilence = 200 * time.Millisecond

// outsideReached takes w.mu as held.
func (w *outageWorld) outsideReached() bool {
	for _, s := range w.servers {
		if s.address == w.route && s.on {
			return !w.broken["the outside stays gone"] || w.route == "10.0.0.2"
		}
	}
	return false
}

// kit is the cluster's kit outside the cluster, whose repair moves the outbound route off a gateway that is off.
func (w *outageWorld) kit() kitCalls {
	locked := func(do func()) {
		w.mu.Lock()
		defer w.mu.Unlock()
		do()
	}
	lost := func() bool { return w.route == "10.0.0.2" && !w.outsideReached() }
	return kitCalls{
		observe: func(context.Context) (obs contract.Observation, _ error) {
			locked(func() {
				obs = contract.Observation{State: contract.Present, StatusDetail: "every part stands"}
				if lost() && !w.broken["no health check finds the lost gateway"] {
					obs = contract.Observation{State: contract.Unknown, StatusDetail: "network 4's default route goes to gateway 21 in fsn1, which does not serve"}
				}
				w.hasty = w.hasty || lost() && time.Since(w.reported) < worldSilence
			})
			return obs, nil
		},
		repair: func(context.Context) (err error) {
			locked(func() {
				w.repairs++
				switch {
				case w.broken["the kit refuses the repair"]:
					err = errors.New("the token was refused")
				case w.broken["the first repair waits"] && w.repairs == 1:
					err = &handler.Waiting{Detail: "an action still runs"}
				case lost():
					w.route = "10.0.0.3"
					w.calls = append(w.calls, "move the outbound route to 10.0.0.3")
				}
			})
			return err
		},
		reported: func(context.Context) (at time.Time, _ error) {
			locked(func() {
				if w.outsideReached() {
					w.reported = time.Now()
				}
				at = w.reported
			})
			return at, nil
		},
	}
}

func clusterLabels(role controlplane.Role) map[string]string {
	return map[string]string{controlplane.KeyBlock: scratchBlock, controlplane.KeySubscription: label.subscription(), controlplane.KeyRole: string(role)}
}

const (
	worldAPI      = 30
	worldAPIPlace = "10.0.0.1"
	// worldAPITargets is the label of the servers the API load balancer passes a call to.
	worldAPITargets = "role=node"
)

// newOutageWorld holds one node, one gateway, one page reader and one instance of the Deployment web/front in each
// location, and in fsn1 the API load balancer and the one instance of web/solo, which also holds the Lease web/leader. The
// outbound route leads through the gateway in fsn1.
func newOutageWorld(t *testing.T, broken ...string) *outageWorld {
	t.Helper()
	w := &outageWorld{servers: map[int64]*worldServer{}, entrances: map[int64]*worldEntrance{}, route: "10.0.0.2",
		apiAddress: worldAPIPlace, apiTargets: []object{apiTarget(worldAPITargets, true)},
		objects: map[string]object{}, version: map[string]int{}, changed: make(chan struct{}), files: map[string]string{}, broken: map[string]bool{},
		refusals: map[string]int{}}
	for _, b := range broken {
		w.broken[b] = true
	}
	var err error
	w.sealingKey, w.sealingCertificate, err = components.NewSealedSecretsKeyPair(time.Now())
	require.NoError(t, err)
	w.servers[90] = &worldServer{name: "jump host", location: "fsn1", labels: map[string]string{loopLabel: string(label)}, on: true}
	foreign := clusterLabels(controlplane.RoleNode)
	foreign[controlplane.KeySubscription] = "sub_another"
	w.servers[91] = &worldServer{name: "another run's node", location: "fsn1", labels: foreign, on: true}
	for i, location := range controlplane.Locations {
		id := int64(i + 1)
		w.servers[id+20] = &worldServer{name: "gateway-" + location, location: location, address: fmt.Sprintf("10.0.0.%d", id+1),
			labels: clusterLabels(controlplane.RoleGateway), on: true}
		w.servers[id] = &worldServer{name: "node-" + location, location: location, address: fmt.Sprintf("10.0.0.%d", id+50),
			labels: clusterLabels(controlplane.RoleNode), on: true}
		w.storeHeartbeat("node-" + location)
		w.entrances[id+10] = &worldEntrance{location: location, address: fmt.Sprintf("203.0.113.%d", id+10), name: location + ".example.org",
			labels: clusterLabels(controlplane.RoleIngress), on: true}
		w.store("/api/v1/nodes/node-"+location, object{"metadata": object{"name": "node-" + location, "labels": object{components.ZoneLabel: location}},
			"status": object{"nodeInfo": object{"bootID": "boot-1"}, "conditions": readyIs(true)}})
		where := location
		if w.broken["front piled up"] && location == "hel1" {
			where = "nbg1"
		}
		w.storePod("web", "front-7d9-"+location, "node-"+where, "ReplicaSet", "front-7d9", object{"pod-template-hash": "7d9"})
		w.storePod(outageNamespace, "reader-"+location, "node-"+location, "DaemonSet", outageReader, object{appLabel: outageReader})
		if w.broken["a route keeper runs"] {
			w.storePod(components.AutoscalerNamespace, components.RouteKeeperName+"-"+location, "node-"+location, "DaemonSet", components.RouteKeeperName,
				object{"app.kubernetes.io/name": components.RouteKeeperName})
		}
	}
	w.store("/apis/apps/v1/namespaces/web/deployments/front", object{"metadata": object{"name": "front", "namespace": "web"},
		"spec": object{"replicas": 3}, "status": object{"readyReplicas": 3}})
	w.store("/apis/apps/v1/namespaces/"+components.MeshProbeNamespace+"/deployments/"+components.MeshProbeNamespace, object{
		"metadata": object{"name": components.MeshProbeNamespace, "namespace": components.MeshProbeNamespace}, "spec": object{"replicas": 1,
			"template": object{"spec": object{"containers": []any{object{"image": "registry.example.org/web@sha256:abc"}}}}}})
	w.store("/apis/batch/v1/namespaces/mitstack-node/cronjobs/mitstack-node-report", object{
		"metadata": object{"name": "mitstack-node-report", "namespace": "mitstack-node"}, "spec": object{"jobTemplate": object{"spec": object{
			"template": object{"spec": object{"containers": []any{object{"name": "report", "image": mirroredTools}}}}}}}})
	w.placeSolo("fsn1")
	if w.broken["Redis runs Sentinel"] {
		for _, location := range controlplane.Locations {
			path := "/api/v1/namespaces/cache/pods/redis-" + location
			w.storePod("cache", "redis-"+location, "node-"+location, "StatefulSet", "redis", object{})
			w.objects[path]["spec"].(object)["containers"] = []any{object{"name": "redis"}, object{"name": "sentinel"}}
		}
	}
	return w
}

func readyIs(ready bool) []any {
	status := "False"
	if ready {
		status = "True"
	}
	return []any{object{"type": "Ready", "status": status, "lastTransitionTime": time.Now().UTC().Format(time.RFC3339)}}
}

func (w *outageWorld) storePod(namespace, name, node, kind, owner string, labels object) {
	w.store("/api/v1/namespaces/"+namespace+"/pods/"+name, object{
		"metadata": object{"name": name, "namespace": namespace, "labels": labels, "ownerReferences": []any{object{"kind": kind, "name": owner, "controller": true}}},
		"spec":     object{"nodeName": node}, "status": object{"phase": "Running", "conditions": readyIs(true)}})
}

func (w *outageWorld) storeHeartbeat(node string) {
	w.store("/apis/coordination.k8s.io/v1/namespaces/kube-node-lease/leases/"+node, object{"metadata": object{"name": node, "namespace": "kube-node-lease"},
		"spec": object{"holderIdentity": node, "renewTime": time.Now().UTC().Format("2006-01-02T15:04:05.000000Z")}})
}

func (w *outageWorld) placeSolo(location string) {
	name := "solo-5c4-" + location
	w.solo = location
	w.storePod("web", name, "node-"+location, "ReplicaSet", "solo-5c4", object{"pod-template-hash": "5c4"})
	now := time.Now().UTC().Format("2006-01-02T15:04:05.000000Z")
	w.store("/apis/coordination.k8s.io/v1/namespaces/web/leases/leader", object{"metadata": object{"name": "leader", "namespace": "web"},
		"spec": object{"holderIdentity": name + "_1", "leaseDurationSeconds": 15, "acquireTime": now, "renewTime": now}})
}

// store takes w.mu as held, or w as not served yet.
func (w *outageWorld) store(path string, o object) {
	w.latest++
	w.objects[path], w.version[path] = o, w.latest
	close(w.changed)
	w.changed = make(chan struct{})
}

// location tells whether the node there is on.
func (w *outageWorld) location(at string) bool {
	for _, s := range w.servers {
		if s.name == "node-"+at {
			return s.on
		}
	}
	return false
}

func readsReady(o object) bool {
	var held kubeObject
	raw, _ := json.Marshal(o)
	_ = json.Unmarshal(raw, &held)
	return held.ready()
}

// follow brings the cluster in line with what is on at Hetzner.
func (w *outageWorld) follow() {
	for _, location := range controlplane.Locations {
		on := w.location(location)
		if w.apiAddress == "" && location == "nbg1" && w.broken["a node goes with the API load balancer"] {
			on = false
		}
		if on {
			w.storeHeartbeat("node-" + location)
		}
		for path, o := range maps.Clone(w.objects) {
			spec, _ := o["spec"].(object)
			if path != "/api/v1/nodes/node-"+location && spec["nodeName"] != "node-"+location || readsReady(o) == on {
				continue
			}
			next := maps.Clone(o)
			status := maps.Clone(o["status"].(object))
			status["conditions"] = readyIs(on)
			next["status"] = status
			w.store(path, next)
		}
	}
	if !w.location(w.solo) && !w.broken["the one instance stays"] {
		left := w.solo
		w.placeSolo(controlplane.Locations[slices.IndexFunc(controlplane.Locations, w.location)])
		delete(w.objects, "/api/v1/namespaces/web/pods/solo-5c4-"+left)
	}
}

func (w *outageWorld) log(format string, args ...any) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.lines = append(w.lines, fmt.Sprintf(format, args...))
}

func (w *outageWorld) said() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return strings.Join(w.lines, "\n")
}

func (w *outageWorld) changes() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.calls)
}

func selected(labels map[string]string, selector string) bool {
	for _, want := range strings.Split(selector, ",") {
		key, value, _ := strings.Cut(want, "=")
		if labels[key] != value {
			return false
		}
	}
	return true
}

var (
	hetznerCall = regexp.MustCompile(`^/v1/(servers|load_balancers)/(\d+)(?:/actions/(\w+))?$`)
	// underWay is the list of the actions of one server or entrance, asked for those still running.
	underWay = regexp.MustCompile(`^/v1/(?:servers|load_balancers)/(\d+)/actions$`)
)

// switchOffActions plus the id of a server or entrance is the id of the action that switches it off.
const switchOffActions = 1000

func (s *worldServer) hetzner(id int64) object {
	status := hcloud.ServerStatusOff
	if s.on {
		status = hcloud.ServerStatusRunning
	}
	return object{"id": id, "name": s.name, "labels": s.labels, "status": status, "location": object{"name": s.location},
		"private_net": []any{object{"network": 4, "ip": s.address}}}
}

func (w *outageWorld) hetznerEntrance(id int64, e *worldEntrance) object {
	address := e.address
	if !e.on && w.broken["an address goes with the public side"] {
		address = ""
	}
	return object{"id": id, "name": e.location, "labels": e.labels, "location": object{"name": e.location},
		"public_net": object{"enabled": e.on, "ipv4": object{"ip": address, "dns_ptr": e.name}, "ipv6": object{"ip": "2001:db8::" + strconv.FormatInt(id, 10)}}}
}

func (w *outageWorld) hetznerAPI() object {
	networks := []any{}
	if w.apiAddress != "" {
		networks = append(networks, object{"network": 4, "ip": w.apiAddress})
	}
	return object{"id": worldAPI, "name": "api", "labels": clusterLabels(controlplane.RoleAPI), "location": object{"name": "fsn1"},
		"private_net": networks, "public_net": object{"enabled": false, "ipv4": object{}, "ipv6": object{}}, "targets": w.apiTargets}
}

func apiTarget(selector string, private bool) object {
	return object{"type": "label_selector", "label_selector": object{"selector": selector}, "use_private_ip": private}
}

// takeAPIOff takes the API load balancer off its network, with which Hetzner drops each target it reaches there, and takes
// w.mu as held.
func (w *outageWorld) takeAPIOff() {
	w.apiAddress = ""
	w.apiTargets = slices.DeleteFunc(w.apiTargets, func(target object) bool { return target["use_private_ip"] == true })
}

// endSwitchOff ends action when it is the one that switches a part in goingOff off, and takes w.mu as held.
func (w *outageWorld) endSwitchOff(action int64) {
	id := action - switchOffActions
	if !slices.Contains(w.goingOff, id) {
		return
	}
	if s := w.servers[id]; s != nil {
		s.on = false
	}
	if e := w.entrances[id]; e != nil {
		e.on = false
	}
	if id == worldAPI {
		w.takeAPIOff()
	}
	w.goingOff = slices.DeleteFunc(w.goingOff, func(other int64) bool { return other == id })
}

func (w *outageWorld) serveHetzner(rw http.ResponseWriter, r *http.Request) {
	w.mu.Lock()
	defer w.mu.Unlock()
	rw.Header().Set("Content-Type", "application/json")
	selector := r.URL.Query().Get("label_selector")
	list := func(kind string, items []any) {
		_ = json.NewEncoder(rw).Encode(object{kind: items, "meta": object{"pagination": object{"page": 1, "last_page": 1, "total_entries": len(items)}}})
	}
	switch r.URL.Path {
	case "/v1/servers":
		if w.broken["Hetzner lists no servers"] {
			rw.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(rw, `{"error":{"code":"forbidden","message":"the token reads nothing"}}`)
			return
		}
		var items []any
		for id, s := range w.servers {
			if selected(s.labels, selector) {
				items = append(items, s.hetzner(id))
			}
		}
		list("servers", items)
		return
	case "/v1/load_balancers":
		var items []any
		for id, e := range w.entrances {
			if selected(e.labels, selector) && (e.on || !w.broken["an entrance goes with the public side"]) {
				items = append(items, w.hetznerEntrance(id, e))
			}
		}
		if selected(clusterLabels(controlplane.RoleAPI), selector) {
			items = append(items, w.hetznerAPI())
		}
		list("load_balancers", items)
		return
	case "/v1/networks":
		w.keepRoute()
		list("networks", []any{object{"id": 4, "labels": w.networkLabels, "ip_range": "10.0.0.0/8", "routes": []any{object{"destination": "0.0.0.0/0", "gateway": w.route}}}})
		return
	case "/v1/actions":
		var done []any
		for _, id := range r.URL.Query()["id"] {
			number, _ := strconv.ParseInt(id, 10, 64)
			w.endSwitchOff(number)
			done = append(done, object{"id": number, "status": "success", "progress": 100})
		}
		list("actions", done)
		return
	}
	if asked := underWay.FindStringSubmatch(r.URL.Path); asked != nil {
		running := []any{}
		if id, _ := strconv.ParseInt(asked[1], 10, 64); slices.Contains(w.goingOff, id) {
			running = append(running, object{"id": switchOffActions + id, "status": "running", "progress": 50})
		}
		list("actions", running)
		return
	}
	call := hetznerCall.FindStringSubmatch(r.URL.Path)
	if call == nil {
		http.NotFound(rw, r)
		return
	}
	id, _ := strconv.ParseInt(call[2], 10, 64)
	server, entrance := w.servers[id], w.entrances[id]
	refused := func(name string) bool {
		left := w.refusals[call[3]+" "+name]
		if left != 0 {
			w.refusals[call[3]+" "+name]--
			rw.WriteHeader(http.StatusLocked)
			_, _ = io.WriteString(rw, `{"error":{"code":"locked","message":"another action runs"}}`)
		}
		return left != 0
	}
	switch {
	case server != nil && r.Method == http.MethodGet:
		_ = json.NewEncoder(rw).Encode(object{"server": server.hetzner(id)})
		return
	case entrance != nil && r.Method == http.MethodGet:
		_ = json.NewEncoder(rw).Encode(object{"load_balancer": w.hetznerEntrance(id, entrance)})
		return
	case call[1] == "load_balancers" && id == worldAPI && r.Method == http.MethodGet:
		_ = json.NewEncoder(rw).Encode(object{"load_balancer": w.hetznerAPI()})
		return
	case server != nil && refused(server.name), entrance != nil && refused(entrance.location):
		return
	case call[1] == "load_balancers" && id == worldAPI:
		var asked struct {
			IP       string `json:"ip"`
			Selector struct {
				Selector string `json:"selector"`
			} `json:"label_selector"`
			Private bool `json:"use_private_ip"`
		}
		_ = json.NewDecoder(r.Body).Decode(&asked)
		if refused("api") {
			return
		}
		attached := w.apiAddress != ""
		problem := ""
		switch {
		case call[3] == "attach_to_network" && attached:
			problem = "load_balancer_already_attached"
		case call[3] == "add_target" && asked.Private && !attached:
			problem = "load_balancer_not_attached_to_network"
		}
		if problem != "" {
			rw.WriteHeader(http.StatusUnprocessableEntity)
			_ = json.NewEncoder(rw).Encode(object{"error": object{"code": problem, "message": "refused"}})
			return
		}
		w.calls = append(w.calls, strings.TrimSpace(call[3]+" api "+asked.IP+asked.Selector.Selector))
		switch call[3] {
		case "add_target":
			w.apiTargets = append(w.apiTargets, apiTarget(asked.Selector.Selector, asked.Private))
		case "attach_to_network":
			w.apiAddress = asked.IP
		default:
			w.takeAPIOff()
		}
		w.follow()
	case call[1] == "servers" && server != nil:
		w.calls = append(w.calls, call[3]+" "+server.name)
		server.on = call[3] == "poweron" && (!w.broken["nbg1 stays off"] || server.location != "nbg1")
		if server.address == w.route && !server.on {
			w.reported = time.Now()
			if w.broken["the cluster moves its route itself"] {
				w.route = "10.0.0.3"
			}
		}
		w.follow()
	case call[1] == "load_balancers" && entrance != nil && r.Method == http.MethodDelete:
		w.calls = append(w.calls, "delete entrance "+entrance.location)
		delete(w.entrances, id)
		rw.WriteHeader(http.StatusNoContent)
		return
	case call[1] == "load_balancers" && entrance != nil:
		w.calls = append(w.calls, call[3]+" "+entrance.location)
		entrance.on = call[3] == "enable_public_interface"
		if entrance.on && w.renamed != "" {
			entrance.name = w.renamed
		}
	default:
		rw.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(rw, `{"error":{"code":"not_found","message":"gone"}}`)
		return
	}
	rw.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(rw).Encode(object{"action": object{"id": 7, "status": "success", "progress": 100}})
}

var kubePath = regexp.MustCompile(`^(/api/v1|/apis/[^/]+/[^/]+)(?:/namespaces/([^/]+))?/([a-z]+)(?:/([^/]+))?(/log)?$`)

// within tells whether the object at path lies in the collection a read of asked lists.
func within(path, asked string) bool {
	p, c := kubePath.FindStringSubmatch(path), kubePath.FindStringSubmatch(asked)
	return p != nil && c != nil && p[1] == c[1] && p[3] == c[3] && (c[2] == "" || c[2] == p[2])
}

func (w *outageWorld) matching(r *http.Request, after int) []string {
	var paths []string
	name, byName := strings.CutPrefix(r.URL.Query().Get("fieldSelector"), "metadata.name=")
	key, value, byLabel := strings.Cut(r.URL.Query().Get("labelSelector"), "=")
	for path, o := range w.objects {
		metadata := o["metadata"].(object)
		labels, _ := metadata["labels"].(object)
		if within(path, r.URL.Path) && w.version[path] > after && (!byName || metadata["name"] == name) && (!byLabel || labels[key] == value) {
			paths = append(paths, path)
		}
	}
	slices.SortFunc(paths, func(a, b string) int { return w.version[a] - w.version[b] })
	return paths
}

func (w *outageWorld) serveKube(rw http.ResponseWriter, r *http.Request) {
	path := kubePath.FindStringSubmatch(r.URL.Path)
	switch {
	case r.URL.Path == "/readyz":
		_, _ = io.WriteString(rw, "ok")
	case path == nil:
		http.NotFound(rw, r)
	case path[5] != "":
		w.serveLog(rw, r, path[4])
	case r.Method == http.MethodPatch:
		var o object
		if err := json.NewDecoder(r.Body).Decode(&o); err != nil {
			http.Error(rw, err.Error(), http.StatusBadRequest)
			return
		}
		w.mu.Lock()
		w.store(r.URL.Path, o)
		w.react(path, o)
		w.mu.Unlock()
	case r.URL.Query().Get("watch") == "true" && w.broken["no watch is served"]:
		http.Error(rw, "the API server is starting", http.StatusServiceUnavailable)
	case r.URL.Query().Get("watch") == "true":
		w.serveWatch(rw, r)
	default:
		w.mu.Lock()
		defer w.mu.Unlock()
		if path[4] != "" {
			o, held := w.objects[r.URL.Path]
			if !held {
				http.NotFound(rw, r)
				return
			}
			_ = json.NewEncoder(rw).Encode(o)
			return
		}
		items := []any{}
		for _, p := range w.matching(r, 0) {
			items = append(items, w.objects[p])
		}
		_ = json.NewEncoder(rw).Encode(object{"items": items})
	}
}

func (w *outageWorld) serveWatch(rw http.ResponseWriter, r *http.Request) {
	sent := 0
	for {
		w.mu.Lock()
		grew, encoded := w.changed, [][]byte{}
		for _, p := range w.matching(r, sent) {
			event, _ := json.Marshal(object{"type": "MODIFIED", "object": w.objects[p]})
			encoded = append(encoded, event)
		}
		sent = w.latest
		w.mu.Unlock()
		for _, event := range encoded {
			_, _ = rw.Write(append(event, '\n'))
		}
		rw.(http.Flusher).Flush()
		select {
		case <-grew:
		case <-r.Context().Done():
			return
		}
	}
}

// react does what the cluster's own controllers do with an object the check applies.
func (w *outageWorld) react(path []string, o object) {
	next := maps.Clone(o)
	name, namespace := path[4], path[2]
	switch path[3] {
	case "pods":
		spec := o["spec"].(object)
		next["status"] = object{"phase": "Running", "conditions": readyIs(true)}
		if spec["restartPolicy"] == "Never" {
			next["status"] = object{"phase": "Succeeded"}
			if w.broken["the volume's pod fails"] {
				next["status"] = object{"phase": "Failed"}
			}
		}
		w.store("/api/v1/namespaces/"+namespace+"/pods/"+name, next)
	case "daemonsets":
		template := o["spec"].(object)["template"].(object)["spec"].(object)
		w.readerImage, _ = template["containers"].([]any)[0].(object)["image"].(string)
		updated := len(controlplane.Locations)
		if w.broken["an earlier run's reader never leaves"] {
			updated--
		}
		next["status"] = object{"desiredNumberScheduled": len(controlplane.Locations), "updatedNumberScheduled": updated, "numberReady": updated}
		w.store("/apis/apps/v1/namespaces/"+namespace+"/daemonsets/"+name, next)
	case "certificates":
		if !w.broken["no certificate is issued"] {
			next["status"] = object{"conditions": readyIs(true)}
			w.store("/apis/cert-manager.io/v1/namespaces/"+namespace+"/certificates/"+name, next)
		}
	case "sealedsecrets":
		sealed := o["spec"].(object)["encryptedData"].(object)["value"].(string)
		value, err := components.Open(w.sealingKey, namespace, name, sealed)
		if err == nil && !w.broken["no secret is opened"] {
			w.store("/api/v1/namespaces/"+namespace+"/secrets/"+name, object{"metadata": object{"name": name, "namespace": namespace},
				"data": object{"value": base64.StdEncoding.EncodeToString(value)}})
		}
	}
}

func (w *outageWorld) readersWaitForTheirImage() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.readerImage != "" && (w.readerImage != mirroredTools || w.broken["the gateways mirror no image of the readers"])
}

func (w *outageWorld) serveLog(rw http.ResponseWriter, r *http.Request, pod string) {
	now := time.Now()
	switch {
	case r.URL.Query().Get("container") == "sentinel":
		fmt.Fprintf(rw, "%s 1:X +sdown master shared 10.96.0.1 6379\n%s 1:X +switch-master shared 10.96.0.1 6379 10.96.0.2 6379\n",
			now.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano))
	case strings.HasPrefix(pod, components.RouteKeeperName):
		w.mu.Lock()
		served := w.keeperLogs
		w.keeperLogs++
		w.mu.Unlock()
		if w.broken["the route keepers' logs are served once each"] && served >= len(controlplane.Locations)-1 {
			<-r.Context().Done()
			return
		}
		w.mu.Lock()
		defer w.mu.Unlock()
		if w.broken["the route keepers' logs are not served"] {
			http.Error(rw, "the kubelet does not answer", http.StatusBadGateway)
			return
		}
		if w.broken["a route keeper finds no route for a moment"] && strings.HasSuffix(pod, "-hel1") {
			fmt.Fprintf(rw, "%s route-keeper: the network has no default route\n%s route-keeper: the default route's gateway 10.0.0.3 answers\n",
				now.UTC().Format(time.RFC3339Nano), now.UTC().Format(time.RFC3339Nano))
		}
		fmt.Fprintf(rw, "%s route-keeper: moved the default route to 10.0.0.3, since an earlier fault\n", now.Add(-time.Hour).UTC().Format(time.RFC3339Nano))
		if !w.kept.IsZero() && pod == components.RouteKeeperName+"-nbg1" && !w.broken["the route keepers say nothing of a move"] {
			fmt.Fprintf(rw, "%s route-keeper: moved the default route to 10.0.0.3, since gateway 10.0.0.2 does not answer\n", w.kept.UTC().Format(time.RFC3339Nano))
		}
	case strings.HasPrefix(pod, "gateway-port") && w.gatewayLog != "":
		fmt.Fprint(rw, w.gatewayLog)
	case strings.HasPrefix(pod, "gateway-port"):
		passes, reached := "0 401", "60 no such authority 000"
		if w.broken["the gateways pass nothing on"] || w.broken["the pods reach no gateway"] {
			passes = "7 refused 000"
		}
		if w.broken["the pods reach no gateway"] {
			reached = "28 timed out 000"
		}
		for i := range controlplane.Locations {
			fmt.Fprintf(rw, "READ %d passes:10.0.0.%d 3 %s\nREAD %d reached:10.0.0.%d 3 %s\n", now.UnixMilli(), i+2, passes, now.UnixMilli(), i+2, reached)
		}
	case strings.HasPrefix(pod, "mitstack-remove-node-"):
		fmt.Fprintf(rw, "node %q deleted\n", replacedNode)
	case w.readersWaitForTheirImage():
		http.Error(rw, `container "main" in pod "`+pod+`" is waiting to start: trying and failing to pull image`, http.StatusBadRequest)
	case w.readerLog != nil:
		fmt.Fprint(rw, w.readerLog(pod))
	case !w.broken["the readers log nothing"]:
		w.mu.Lock()
		reached, kept := w.outsideReached(), w.kept
		w.mu.Unlock()
		if !kept.IsZero() {
			fmt.Fprintf(rw, "READ %d outbound 5 28 timed out 000\n", kept.Add(-time.Millisecond).UnixMilli())
		}
		for _, at := range []time.Time{now.Add(-30 * time.Second), now.Add(-4 * time.Millisecond), now.Add(-3 * time.Millisecond), now} {
			status, outbound := "0 200", "0 404"
			if w.broken["the pods lose the API"] && now.Sub(at) < time.Second {
				status = "28 timed out 000"
			}
			if (!reached || w.broken["the pods lose the outside for a moment"] && at != now) && now.Sub(at) < time.Second {
				outbound = "28 timed out 000"
			}
			fmt.Fprintf(rw, "READ %d page 3 0 200\nREAD %d api 4 %s\nREAD %d outbound 5 %s\n", at.UnixMilli(), at.UnixMilli(), status, at.UnixMilli(), outbound)
		}
	}
}

// balanced is the cluster's API behind its load balancer.
func (w *outageWorld) balanced(rw http.ResponseWriter, r *http.Request) {
	w.mu.Lock()
	off := w.apiAddress == "" || len(w.apiTargets) == 0 ||
		w.broken["the API load balancer passes nothing on once it is back"] && slices.Contains(w.calls, "attach_to_network api "+worldAPIPlace)
	w.mu.Unlock()
	if off {
		http.Error(rw, "the API load balancer is off the network or has no target", http.StatusBadGateway)
		return
	}
	w.serveKube(rw, r)
}

// github is the cluster repository, which Argo CD brings to the cluster when a file changes.
func (w *outageWorld) github(req *http.Request) (*http.Response, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	answer := httptest.NewRecorder()
	switch {
	case strings.HasSuffix(req.URL.Path, "/contents/sealed-secrets.crt"):
		_, _ = answer.Write(w.sealingCertificate)
	case strings.HasSuffix(req.URL.Path, "/commits"):
		since, _ := time.Parse(time.RFC3339, req.URL.Query().Get("since"))
		listed := []object{}
		for _, c := range slices.Backward(w.history) {
			if c.path == req.URL.Query().Get("path") && !c.at.Before(since) {
				listed = append(listed, object{"sha": c.sha})
			}
		}
		_ = json.NewEncoder(answer).Encode(listed)
	case req.URL.Query().Get("ref") != "":
		i := slices.IndexFunc(w.history, func(c worldCommit) bool { return c.sha == req.URL.Query().Get("ref") })
		if w.history[i].content == "" {
			answer.WriteHeader(http.StatusNotFound)
			break
		}
		_, _ = io.WriteString(answer, w.history[i].content)
	case req.Method == http.MethodGet:
		if _, held := w.files[req.URL.Path]; !held {
			answer.WriteHeader(http.StatusNotFound)
			break
		}
		fmt.Fprintf(answer, `{"sha":"sha-%d"}`, len(w.files[req.URL.Path]))
	case w.broken["no commit lands"]:
		answer.WriteHeader(http.StatusInternalServerError)
	default:
		var sent struct {
			SHA     string `json:"sha"`
			Content []byte `json:"content"`
		}
		_ = json.NewDecoder(req.Body).Decode(&sent)
		held, exists := w.files[req.URL.Path]
		if exists != (sent.SHA != "") || exists && sent.SHA != fmt.Sprintf("sha-%d", len(held)) {
			answer.WriteHeader(http.StatusConflict)
			break
		}
		w.files[req.URL.Path] = string(sent.Content)
		var o object
		if json.Unmarshal(sent.Content, &o) == nil && !w.broken["Argo CD syncs nothing"] {
			metadata := o["metadata"].(object)
			w.store(fmt.Sprintf("/api/v1/namespaces/%s/configmaps/%s", metadata["namespace"], metadata["name"]), o)
		}
	}
	return answer.Result(), nil
}

// certificateFor is the certificate the ingress serves for name, from the Secret the cluster holds.
func (w *outageWorld) certificateFor(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
	w.mu.Lock()
	secret := w.objects["/api/v1/namespaces/"+outageNamespace+"/secrets/"+pageTLS]
	if strings.HasPrefix(hello.ServerName, "harbor-") {
		secret = w.objects["harbor's certificate"]
	}
	w.mu.Unlock()
	raw, _ := json.Marshal(secret)
	var held struct {
		Data map[string][]byte `json:"data"`
	}
	_ = json.Unmarshal(raw, &held)
	pair, err := tls.X509KeyPair(held.Data["tls.crt"], held.Data["tls.key"])
	return &pair, err
}

// nameHarbor gives the run's Harbor its name and a certificate the returned roots verify.
func (w *outageWorld) nameHarbor(t *testing.T) (host string, roots *x509.CertPool) {
	t.Helper()
	host = harborHost(ingressBalancer{id: 11, address: netip.MustParseAddr("203.0.113.11")})
	minted, err := mintPageCertificate(host, time.Now())
	require.NoError(t, err)
	w.objects["harbor's certificate"] = object{"metadata": object{}, "data": map[string][]byte{"tls.crt": minted.certificate, "tls.key": minted.key}}
	return host, minted.roots
}

func (w *outageWorld) servePage(rw http.ResponseWriter, r *http.Request) {
	w.mu.Lock()
	_, routed := w.objects["/apis/networking.k8s.io/v1/namespaces/"+outageNamespace+"/ingresses/"+outagePage]
	gone := w.broken["the page goes with hel1"] && !w.location("hel1") || w.broken["the page needs the outside"] && !w.outsideReached() ||
		w.broken["no pod answers at its own address"] && r.URL.Path == "/page-by-pod"
	w.mu.Unlock()
	switch {
	case strings.HasPrefix(r.Host, "harbor-"):
		w.registry.ServeHTTP(rw, r)
	case !routed || gone || r.Host != pageHost(scratchInputs(false)):
		http.Error(rw, "no available server", http.StatusServiceUnavailable)
	default:
		_, _ = io.WriteString(rw, pageText)
	}
}

// check is the run's outage check on w, whose limits are far beyond what the fake takes.
func (w *outageWorld) check(t *testing.T) *zoneOutage {
	t.Helper()
	plain := httptest.NewServer(http.HandlerFunc(w.servePage))
	secure := httptest.NewUnstartedServer(http.HandlerFunc(w.servePage))
	secure.TLS = &tls.Config{GetCertificate: w.certificateFor}
	secure.StartTLS()
	hetzner, kube := httptest.NewServer(http.HandlerFunc(w.serveHetzner)), httptest.NewServer(http.HandlerFunc(w.balanced))
	node := httptest.NewServer(http.HandlerFunc(w.serveKube))
	for _, srv := range []*httptest.Server{plain, secure, hetzner, kube, node} {
		t.Cleanup(srv.Close)
	}
	in := scratchInputs(false)
	in.zoneOutage, in.everyLocation, in.commit, in.platform = true, true, strings.Repeat("b", 40), "https://198.51.100.20"
	in.toolsImage, in.routeKeeper = testToolsImage, w.broken["a route keeper runs"]
	hc := hcloud.NewClient(hcloud.WithToken("hetzner-token"), hcloud.WithEndpoint(hetzner.URL+"/v1"),
		hcloud.WithPollOpts(hcloud.PollOpts{BackoffFunc: hcloud.ConstantBackoff(time.Millisecond)}))
	z := newZoneOutage(in, hc, t.TempDir())
	z.gh.http = &http.Client{Transport: roundTrip(w.github)}
	z.results.say = w.log
	z.open = func(context.Context) (*access, error) { return &access{kube: kube.Client(), base: kube.URL}, nil }
	z.openNode = func(_ context.Context, address string) (*access, error) {
		w.mu.Lock()
		defer w.mu.Unlock()
		if w.broken["no node takes the check's tunnel"] {
			return nil, errors.New("the certificate names another address")
		}
		w.around = append(w.around, address)
		return &access{kube: node.Client(), base: node.URL}, nil
	}
	z.dial = func(ctx context.Context, network, address string) (net.Conn, error) {
		target, err := netip.ParseAddrPort(address)
		if err != nil {
			return nil, err
		}
		w.mu.Lock()
		reachable := slices.ContainsFunc(slices.Collect(maps.Values(w.entrances)), func(e *worldEntrance) bool {
			return e.on && e.address == target.Addr().String()
		})
		w.mu.Unlock()
		if !reachable {
			return nil, fmt.Errorf("%s: connection refused", address)
		}
		server := map[uint16]*httptest.Server{80: plain, 443: secure}[target.Port()]
		return (&net.Dialer{}).DialContext(ctx, network, server.Listener.Addr().String())
	}
	// Every read opens a connection, so a faster rhythm in parallel tests starves the reads the outage waits for.
	z.times = outageTimes{every: 100 * time.Millisecond, outgoing: 200 * time.Millisecond, readLimit: 5 * time.Second, slow: 5 * time.Second, retry: 2 * time.Millisecond,
		firstAnswer: 10 * time.Second, entranceOff: 150 * time.Millisecond, apiOff: 150 * time.Millisecond, outageAtLeast: 150 * time.Millisecond,
		outageMost: 10 * time.Second, recoverMost: 10 * time.Second, settleMost: 10 * time.Second,
		silence: worldSilence, repairMost: 2 * time.Second, keeperMost: 3 * time.Second, routeOutageMost: 10 * time.Second}
	return z
}

// runCheck takes every reading on a cluster that stands, and returns the run's result.
func (w *outageWorld) runCheck(t *testing.T, z *zoneOutage) error {
	t.Helper()
	a, err := z.open(t.Context())
	require.NoError(t, err)
	z.check(t.Context(), a, true, w.kit())
	return z.end(t.Context(), nil)
}
