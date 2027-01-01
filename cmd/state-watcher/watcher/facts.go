package watcher

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const (
	// readAgain is the longest time between two readings, each of which says that the facts still hold.
	readAgain = time.Minute
	// gathered is how long a reading gathers the changes that belong together.
	gathered = time.Second
	// proven is how long after its beginning a reading waits for its watches to end, since one over a dead connection ends
	// only once the client misses the answer to its ping, and tells of nothing until then.
	proven = 10 * time.Second
	// readingsLast is how long the node report's readings hold, which are three of its runs.
	readingsLast = 15 * time.Minute
	// watchedFor keeps the watches from ending often, since each end has a reading taken again.
	watchedFor = 30 * time.Minute
	// cutOften is how many readings in a row may be cut off before the watcher says so.
	cutOften = 10
)

// factKind is a kind of object the facts are of.
type factKind struct {
	schema.GroupVersionResource
	// listed is the name a subscription's fact lists the kind under, and is empty for a kind it leaves out.
	listed string
	// value is what a fact says of one object, and is nil for a kind that only a subscription's fact lists.
	value func(*unstructured.Unstructured) map[string]any
}

func served(group, version, resource string) schema.GroupVersionResource {
	return schema.GroupVersionResource{Group: group, Version: version, Resource: resource}
}

// factKinds are in the order a subscription's fact lists them in.
func factKinds(runnersNamespace string) []factKind {
	return []factKind{
		{served("", "v1", "namespaces"), "namespace", nil},
		{served("", "v1", "serviceaccounts"), "serviceaccount", nil},
		{served("", "v1", "services"), "service", nil},
		{served("", "v1", "resourcequotas"), "resourcequota", nil},
		{served("", "v1", "limitranges"), "limitrange", nil},
		{served("apps", "v1", "deployments"), "deployment.apps", nil},
		{served("networking.k8s.io", "v1", "ingresses"), "ingress.networking.k8s.io", ingressValue},
		{served("networking.k8s.io", "v1", "networkpolicies"), "networkpolicy.networking.k8s.io", nil},
		{served("rbac.authorization.k8s.io", "v1", "roles"), "role.rbac.authorization.k8s.io", nil},
		{served("rbac.authorization.k8s.io", "v1", "rolebindings"), "rolebinding.rbac.authorization.k8s.io", nil},
		{served("argoproj.io", "v1alpha1", "applications"), "application.argoproj.io", applicationValue},
		{served("argoproj.io", "v1alpha1", "appprojects"), "appproject.argoproj.io", nil},
		{served("external-secrets.io", "v1", "externalsecrets"), "externalsecret.external-secrets.io", nil},
		{served("", "v1", "nodes"), "", nodeValue},
		{served("", "v1", "pods"), "", func(pod *unstructured.Unstructured) map[string]any { return podValue(pod, runnersNamespace) }},
		{served("", "v1", "persistentvolumeclaims"), "", claimValue},
		{served("postgresql.cnpg.io", "v1", "clusters"), "", databaseClusterValue},
		{served("postgresql.cnpg.io", "v1", "databases"), "", databaseObjectValue},
		{served("postgresql.cnpg.io", "v1", "databaseroles"), "", databaseObjectValue},
		{served("barmancloud.cnpg.io", "v1", "objectstores"), "", objectStoreValue},
	}
}

const readingsKind = "configmaps"

// facts reads the cluster for the facts its blocks go by.
type facts struct {
	cfg    Config
	mirror *mirror
	kinds  []factKind
	// known is each thing that has a fact of its own, by the prefix of such facts.
	known map[string]map[string]bool
	// unreadAt is when the facts only the node report reads were last null.
	unreadAt time.Time
}

func newFacts(cfg Config, logf func(string, ...any)) *facts {
	f := &facts{cfg: cfg, kinds: factKinds(cfg.RunnersNamespace), known: map[string]map[string]bool{},
		mirror: &mirror{logf: logf, unread: "each fact they are in is null until they can", watchFor: watchedFor, changed: make(chan struct{}, 1), kinds: map[string]*kind{}}}
	for _, k := range f.kinds {
		selector := ""
		if k.value == nil {
			selector = subscriptionLabel
		}
		read(f.mirror, k.Resource, selector, cfg.Dynamic.Resource(k.GroupVersionResource)).keep = k.entry
	}
	if cfg.Readings.Name == "" {
		return f
	}
	readings := read(f.mirror, readingsKind, "", cfg.Dynamic.Resource(served("", "v1", readingsKind)).Namespace(cfg.Readings.Namespace))
	readings.fields = "metadata.name=" + cfg.Readings.Name
	readings.keep = func(object any) any {
		left := text(object.(*unstructured.Unstructured).Object, "data", "readings")
		if left == "" {
			return entry{}
		}
		read := &reportReadings{}
		if err := json.Unmarshal([]byte(left), read); err != nil {
			logf("what the node report left cannot be read (%v), so each fact that only it reads is null", err)
			return entry{}
		}
		return entry{readings: read}
	}
	return f
}

func (k factKind) entry(object any) any {
	held := object.(*unstructured.Unstructured)
	e := entry{namespace: held.GetNamespace(), name: held.GetName(), subscription: held.GetLabels()[subscriptionLabel]}
	if k.value != nil {
		e.value = k.value(held)
	}
	if k.Resource == "pods" {
		e.node, e.apiServer = apiServerOf(held)
	}
	return e
}

// run reads the cluster after each change and at least each minute until ctx ends, and hands over each reading in full,
// also an unchanged one, since a fact nobody vouches for soon reads as unknown.
func (f *facts) run(ctx context.Context, told chan<- []contract.Fact) {
	for cuts := 0; ctx.Err() == nil; {
		read, version, whole := f.reading(ctx)
		if !whole {
			if cuts++; cuts == cutOften {
				f.mirror.logf("a watch ended within each of the last %d readings of the facts, so mitstack hears no new fact", cuts)
			}
			continue
		}
		cuts = 0
		select {
		case told <- read:
		case <-ctx.Done():
		}
		f.mirror.until(ctx, time.After(readAgain), func() bool { return f.mirror.version != version })
	}
}

// reading is every fact as of one moment with the version of the mirror it is of, and false when a watch ended
// meanwhile, which may have missed a change from before that moment.
func (f *facts) reading(ctx context.Context) ([]contract.Fact, int, bool) {
	breaks := 0
	f.mirror.until(ctx, nil, func() bool { breaks = f.mirror.breaks; return f.mirror.settled() })
	var at time.Time
	for range 3 {
		at = time.Now()
		before := f.mirror.seen()
		f.mirror.until(ctx, time.After(gathered), func() bool { return false })
		if f.mirror.seen() == before {
			break
		}
	}
	f.mirror.mu.Lock()
	read, version := f.asOf(at), f.mirror.version
	f.mirror.mu.Unlock()
	cut := f.mirror.until(ctx, time.After(time.Until(at.Add(proven))), func() bool { return f.mirror.breaks != breaks })
	return read, version, !cut && ctx.Err() == nil
}

// asOf is every fact of a reading that began at that time.
func (f *facts) asOf(at time.Time) []contract.Fact {
	var told []contract.Fact
	state := func(name string, value any, at time.Time) {
		raw, err := json.Marshal(value)
		if err != nil {
			f.mirror.logf("the fact %s is null, since its value is no JSON (%v)", name, err)
			raw = []byte("null")
		}
		told = append(told, contract.Fact{Name: name, Value: raw, At: at})
	}
	left, leftAt := f.left(at)
	if f.cfg.Readings.Name != "" {
		state(contract.FactEtcdMembers, left.Etcd, leftAt)
		state(contract.FactIngressAnswers, left.IngressAnswers, leftAt)
		state(contract.FactGateways, left.Gateways, leftAt)
		if f.cfg.RunnersNamespace != "" {
			state(contract.FactRunners, left.Runners, leftAt)
		}
	}
	state(contract.FactNodes, f.nodes(left), at)
	ingresses, read := f.entries("ingresses")
	state(contract.FactIngresses, values(ingresses, read), at)

	pods, read := f.byNamespace("pods")
	state(contract.FactPods, index(pods, read), at)
	f.things(state, contract.PodsFact, pods, read, at)
	claims, read := f.byNamespace("persistentvolumeclaims")
	state(contract.FactStorageClaims, index(claims, read), at)
	f.things(state, contract.StorageClaimsFact, claims, read, at)
	stores, read := f.byNamespace("objectstores")
	f.things(state, contract.BackupWindowsFact, stores, read, at)
	databases, read := f.byNamespace("clusters", "databases", "databaseroles")
	withInstances(databases, left)
	state(contract.FactDatabases, index(databases, read), at)
	f.things(state, contract.DatabasesFact, databases, read, at)
	f.applications(state, at)
	f.subscriptions(state, at)
	return told
}

type stating func(name string, value any, at time.Time)

// entries is what the facts need of each object of a kind, in the order of their names, and false while it cannot be read.
func (f *facts) entries(resource string) ([]entry, bool) {
	k, followed := f.mirror.kinds[resource]
	return held[entry](f.mirror, resource), followed && k.read
}

// left is what the node report left and when it read that, and empty and now while it left nothing new enough.
func (f *facts) left(now time.Time) (reportReadings, time.Time) {
	kept, read := f.entries(readingsKind)
	if !read || len(kept) == 0 || kept[0].readings == nil || now.Sub(kept[0].readings.MadeAt) > readingsLast {
		f.unreadAt = now
		return reportReadings{}, now
	}
	made := kept[0].readings.MadeAt
	if !made.After(f.unreadAt) {
		// The platform passes over a value that is no newer than the null it holds.
		made = f.unreadAt.Add(time.Millisecond)
	}
	if made.After(now) {
		made = now
	}
	return *kept[0].readings, made
}

func values(entries []entry, read bool) any {
	if !read {
		return nil
	}
	values := make([]any, len(entries))
	for i, e := range entries {
		values[i] = e.value
	}
	return values
}

func (f *facts) nodes(left reportReadings) any {
	servers := map[string]map[string]any{}
	if pods, read := f.entries("pods"); read {
		for _, pod := range pods {
			if pod.node != "" {
				servers[pod.node] = pod.apiServer
			}
		}
	}
	nodes, read := f.entries("nodes")
	for i, node := range nodes {
		value := maps.Clone(node.value)
		value["apiServer"] = servers[node.name]
		for _, seen := range left.Nodes {
			// An answer from before a restart says nothing of the kubelet that runs now.
			if seen.Name == node.name && seen.BootID != "" && seen.BootID == value["bootID"] {
				value["kubeletServing"] = seen.KubeletServing
			}
		}
		nodes[i].value = value
	}
	return values(nodes, read)
}

// byNamespace is the value of each object of the kinds under its namespace, and false while one of them cannot be read.
func (f *facts) byNamespace(resources ...string) (map[string]any, bool) {
	found := map[string]any{}
	for _, resource := range resources {
		entries, read := f.entries(resource)
		if !read {
			return nil, false
		}
		for _, e := range entries {
			held, _ := found[e.namespace].([]any)
			found[e.namespace] = append(held, e.value)
		}
	}
	return found, true
}

// index lists the things found, and is null while they cannot be read.
func index(found map[string]any, read bool) any {
	if !read {
		return nil
	}
	return contract.FactIndex{Names: sorted(found), Complete: true}
}

// sorted is never nil, which an index would state as null.
func sorted[V any](of map[string]V) []string {
	return append([]string{}, slices.Sorted(maps.Keys(of))...)
}

// things states each thing found, an empty list for each that is gone, and null for each while they cannot be read.
func (f *facts) things(state stating, fact func(string) string, found map[string]any, read bool, at time.Time) {
	known := f.knownAs(fact(""))
	for name := range found {
		known[name] = true
	}
	for _, name := range sorted(known) {
		value, held := found[name]
		if !held && read {
			value = []any{}
		}
		state(fact(name), value, at)
	}
}

func (f *facts) knownAs(prefix string) map[string]bool {
	if f.known[prefix] == nil {
		f.known[prefix] = map[string]bool{}
	}
	return f.known[prefix]
}

// withInstances gives each database cluster what its instances told the node report.
func withInstances(databases map[string]any, left reportReadings) {
	for _, listed := range databases {
		values, _ := listed.([]any)
		for i, held := range values {
			value := held.(map[string]any)
			for _, seen := range left.CloudNativePG {
				if value["kind"] == "Cluster" && seen.Kind == "Cluster" && seen.Namespace == value["namespace"] && seen.Name == value["name"] {
					value = maps.Clone(value)
					value["instanceStatus"] = seen.InstanceStatus
				}
			}
			values[i] = value
		}
	}
}

func (f *facts) applications(state stating, at time.Time) {
	entries, read := f.entries("applications")
	var found map[string]any
	if read {
		found = map[string]any{}
		// The index drops an application that is gone, so nobody asks for its fact.
		f.known[contract.AppliedObjectsFact("")] = nil
	}
	for _, e := range entries {
		if read && e.namespace == f.cfg.ArgoCDNamespace {
			found[e.name] = e.value
		}
	}
	state(contract.FactAppliedObjects, index(found, read), at)
	f.things(state, contract.AppliedObjectsFact, found, read, at)
}

// subscriptions states the objects of each subscription, and names the kinds it read while it cannot read each.
func (f *facts) subscriptions(state stating, at time.Time) {
	found, listed, complete := map[string][]any{}, []string{}, true
	for _, k := range f.kinds {
		if k.listed == "" {
			continue
		}
		entries, read := f.entries(k.Resource)
		if !read {
			complete = false
			continue
		}
		listed = append(listed, k.listed)
		for _, e := range entries {
			if e.subscription == "" {
				continue
			}
			object := map[string]any{"namespace": nil, "kind": k.listed, "name": e.name, "subscription": e.subscription}
			if e.namespace != "" {
				object["namespace"] = e.namespace
			}
			found[e.subscription] = append(found[e.subscription], object)
		}
	}
	about, prefix := contract.FactIndex{Complete: complete}, contract.SubscriptionObjectsFact("")
	if complete {
		f.known[prefix] = nil
	} else {
		about.Kinds = listed
	}
	known := f.knownAs(prefix)
	for subscription := range found {
		known[subscription] = true
	}
	about.Names = sorted(known)
	state(contract.FactSubscriptionObjects, about, at)
	for _, subscription := range about.Names {
		value := map[string]any{"subscriptionResources": append([]any{}, found[subscription]...)}
		if complete {
			value["subscriptionResourcesComplete"] = true
		} else {
			value["subscriptionResourceKinds"] = listed
		}
		state(contract.SubscriptionObjectsFact(subscription), value, at)
	}
}

// settled is whether each kind is watched or known to be unreadable.
func (m *mirror) settled() bool {
	for _, k := range m.kinds {
		if !k.open && k.problem == "" {
			return false
		}
	}
	return true
}

func (m *mirror) seen() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.version
}
