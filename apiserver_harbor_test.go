//go:build apiserver

// Harbor's parts, its database and CoreDNS run one instance in each of three zones, CoreDNS a second one on
// the worker of a zone that has one, and the instance of a lost zone waits for that zone, under the scheduler and controllers of the Kubernetes release the kit pins.
package talosclusterkit

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

// harborOverZones is what a release renders of Harbor for a cluster whose workers sit in nodeZones.
func harborOverZones(t *testing.T) []map[string]any {
	t.Helper()
	harbor, err := components.HostingServed().Harbor(&components.HarborInputs{Host: "registry.example.com", Bucket: "registry-layers", Region: "nl-ams",
		Endpoint: "https://s3.storage.example.com", LeaseResource: "arn:cloud:registry", Resource: "example.registry"}, "sub-0123", testutil.ToolsImage, "https://platform.example.com")
	require.NoError(t, err)
	harbor, err = components.HarborAcrossZones(harbor, nodeZones)
	require.NoError(t, err)
	return testutil.Documents(t, harbor[0].Bytes)
}

// zonePart is a workload that runs three instances, with the labels its pods are found by.
type zonePart struct{ kind, namespace, name, labels string }

func (m *meshNodes) podsOf(t *testing.T, p zonePart) []podCopy {
	t.Helper()
	return m.pods(t, "-n", p.namespace, "-l", p.labels)
}

// applyParts applies each workload in docs that runs three instances, and the service accounts they name.
func (m *meshNodes) applyParts(t *testing.T, docs []map[string]any) []zonePart {
	t.Helper()
	var parts []zonePart
	var applied []map[string]any
	for _, doc := range docs {
		if kind := doc["kind"]; kind != "Deployment" && kind != "StatefulSet" || testutil.Field(t, doc, "spec", "replicas") != 3 {
			continue
		}
		part := zonePart{kind: doc["kind"].(string), namespace: testutil.Field(t, doc, "metadata", "namespace").(string), name: testutil.Field(t, doc, "metadata", "name").(string)}
		var labels []string
		for key, value := range testutil.Field(t, doc, "spec", "selector", "matchLabels").(map[string]any) {
			labels = append(labels, fmt.Sprintf("%s=%v", key, value))
		}
		part.labels = strings.Join(labels, ",")
		parts, applied = append(parts, part), append(applied, doc)
		if account, named := testutil.Field(t, doc, "spec", "template", "spec").(map[string]any)["serviceAccountName"]; named {
			applied = append(applied, map[string]any{"apiVersion": "v1", "kind": "ServiceAccount",
				"metadata": map[string]any{"name": account, "namespace": part.namespace}})
		}
	}
	m.applyPods(t, applied)
	return parts
}

// standsIn is whether copies serve one from each of zones, each other one waits for a node or ends with its own, and
// asked of them are not evicted.
func standsIn(copies []podCopy, asked int, zones ...string) bool {
	on := slices.Collect(maps.Values(servingOn(copies)))
	kept := slices.DeleteFunc(slices.Clone(copies), func(c podCopy) bool { return c.evicted })
	waiting := slices.DeleteFunc(slices.Clone(kept), func(c podCopy) bool { return !c.unschedulable || c.node != "" })
	return len(on) == len(zones) && slices.Equal(zonesOf(on), zones) && len(kept) == asked && len(on)+len(waiting) == asked
}

// remove deletes each lost node and the pods bound to it, as a node's replacement does.
func (m *meshNodes) remove(t *testing.T, nodes ...string) {
	t.Helper()
	for _, node := range nodes {
		m.admin(t, nil, "delete", "node", node)
		m.admin(t, nil, "delete", "pods", "--all-namespaces", "--field-selector", "spec.nodeName="+node, "--grace-period=0", "--force")
	}
}

// replaceThird joins the third zone's two nodes anew, its worker held back from CI jobs as a dedicated one joins.
func (m *meshNodes) replaceThird(t *testing.T) {
	t.Helper()
	m.admin(t, jsonOf(t, map[string]any{"apiVersion": "v1", "kind": "List", "items": []any{
		meshNode("cp-3", map[string]string{components.ControlPlaneLabel: "", components.ZoneLabel: nodeZones[2]},
			[]map[string]any{{"key": components.ControlPlaneLabel, "effect": "NoSchedule"}}),
		meshNode("worker-3", map[string]string{components.ZoneLabel: nodeZones[2]}, []map[string]any{{"key": nodeconfig.JobIsolationHold, "effect": "NoSchedule"}}),
	}}), "create", "-f", "-")
}

func TestAPIServer_TheThirdInstanceOfEachPartOfHarborAndOfCoreDNSWaitsForALostZoneAndReturnsThere(t *testing.T) {
	for _, tc := range []struct {
		name    string
		removed bool
	}{
		{"WhileTheZonesNodesAreAway", false},
		{"OnceTheZonesNodesAreRemovedAndReplaced", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := startMeshNodes(t, nodeZones...)
			dns, err := components.CoreDNS(nodeZones, nil)
			require.NoError(t, err)
			parts := m.applyParts(t, append(harborOverZones(t), testutil.Documents(t, dns[0].Bytes)...))
			require.Len(t, parts, 7, "Harbor's five parts, its Redis and CoreDNS")
			m.await(t, func() bool {
				return !slices.ContainsFunc(parts, func(p zonePart) bool { return !standsIn(m.podsOf(t, p), 3, "1", "2", "3") })
			}, "one instance of each part in each zone")

			m.lose(t, "worker-3", "cp-3")
			if tc.removed {
				m.remove(t, "worker-3", "cp-3")
			}

			for _, p := range parts {
				asked := 3
				if p.kind == "StatefulSet" && !tc.removed {
					// A StatefulSet starts no pod in the place of one whose node never said it stopped.
					asked = 2
				}
				m.await(t, func() bool { return standsIn(m.podsOf(t, p), asked, "1", "2") },
					fmt.Sprintf("one instance of %s in each zone left, and no other on a node", p.name))
			}

			if tc.removed {
				m.replaceThird(t)
			}
			m.comeBack(t, "worker-3", "cp-3")

			for _, p := range parts {
				m.await(t, func() bool { return standsIn(m.podsOf(t, p), 3, "1", "2", "3") },
					fmt.Sprintf("one instance of %s in each zone again", p.name))
			}
		})
	}
}

func TestAPIServer_CoreDNSRunsOnTwoServersOfEachLocationWithAWorkerAfterEachServerDrainsAndAfterARollout(t *testing.T) {
	m := startMeshNodes(t, "fsn1", "nbg1")
	dns, err := components.CoreDNS(nodeZones, []string{"fsn1", "nbg1"})
	require.NoError(t, err)
	account := map[string]any{"apiVersion": "v1", "kind": "ServiceAccount", "metadata": map[string]any{"name": "coredns", "namespace": "kube-system"}}
	m.applyPods(t, append(testutil.Documents(t, dns[0].Bytes), account))
	serving := func() map[string]string { return servingOn(m.pods(t, "-n", "kube-system", "-l", "k8s-app=kube-dns")) }
	runsOn := func(when string, servers ...string) {
		t.Helper()
		m.await(t, func() bool { return slices.Equal(slices.Sorted(maps.Values(serving())), servers) }, "one instance of CoreDNS on each server "+when)
	}
	all := []string{"cp-1", "cp-2", "cp-3", "worker-1", "worker-2"}
	runsOn("at first", all...)

	for _, server := range []string{"cp-1", "worker-1", "cp-3"} {
		out, err := m.drain(t, server)
		require.NoError(t, err, "the drain of %s printed:\n%s", server, out)
		runsOn("left once "+server+" is drained", slices.DeleteFunc(slices.Clone(all), func(s string) bool { return s == server })...)
		m.admin(t, nil, "uncordon", server)
		runsOn("once "+server+" takes pods again", all...)
	}

	old := serving()
	m.admin(t, nil, "rollout", "restart", "deployment", "-n", "kube-system")
	m.await(t, func() bool {
		return !slices.ContainsFunc(slices.Collect(maps.Keys(serving())), func(name string) bool { return old[name] != "" })
	}, "no instance of CoreDNS from before the rollout")
	runsOn("after the rollout", all...)
}

func TestAPIServer_ARolloutOfHarborWhileAZoneIsLostReplacesTheTwoInstancesThatServeAndLeavesTheThirdWaiting(t *testing.T) {
	m := startMeshNodes(t, nodeZones...)
	parts := slices.DeleteFunc(m.applyParts(t, harborOverZones(t)), func(p zonePart) bool { return p.kind != "Deployment" })
	require.Len(t, parts, 4, "Harbor's Deployments")
	m.await(t, func() bool {
		return !slices.ContainsFunc(parts, func(p zonePart) bool { return !standsIn(m.podsOf(t, p), 3, "1", "2", "3") })
	}, "one instance of each part in each zone")
	m.lose(t, "worker-3", "cp-3")
	m.remove(t, "worker-3", "cp-3")
	old := map[string]bool{}
	for _, p := range parts {
		m.await(t, func() bool { return standsIn(m.podsOf(t, p), 3, "1", "2") }, "the third instance of "+p.name+" waits")
		for _, c := range m.podsOf(t, p) {
			old[c.uid] = true
		}
	}

	for _, p := range parts {
		m.admin(t, nil, "rollout", "restart", "deployment", p.name, "-n", p.namespace)
	}

	for _, p := range parts {
		var short []podCopy
		m.await(t, func() bool {
			copies := m.podsOf(t, p)
			if len(servingOn(copies)) < 2 {
				short = copies
				return true
			}
			return standsIn(copies, 3, "1", "2") && !slices.ContainsFunc(copies, func(c podCopy) bool { return old[c.uid] })
		}, "a new instance of "+p.name+" in each zone left, and the third waiting")
		require.Empty(t, short, "the instances of %s when fewer than two served during the rollout", p.name)
	}
}

// databaseInstance is the claim and the pod of the instance number n of database as CloudNativePG makes them, the claim on
// a volume of node's own disk or, for no node, on none yet.
func databaseInstance(t *testing.T, database map[string]any, n int, node string) []any {
	t.Helper()
	name, namespace := fmt.Sprintf("harbor-database-%d", n), components.HarborNamespace
	claim := map[string]any{"accessModes": []string{"ReadWriteOnce"}, "storageClassName": "local-path",
		"resources": map[string]any{"requests": map[string]any{"storage": "5Gi"}}}
	bound := map[string]any{}
	var made []any
	if node != "" {
		claim["volumeName"], bound["pv.kubernetes.io/bind-completed"] = name, "yes"
		made = append(made, map[string]any{"apiVersion": "v1", "kind": "PersistentVolume", "metadata": map[string]any{"name": name}, "spec": map[string]any{
			"accessModes": claim["accessModes"], "storageClassName": "local-path", "capacity": map[string]any{"storage": "5Gi"},
			"local": map[string]any{"path": "/data"}, "claimRef": map[string]any{"namespace": namespace, "name": name},
			"nodeAffinity": map[string]any{"required": map[string]any{"nodeSelectorTerms": []any{map[string]any{"matchExpressions": []any{
				map[string]any{"key": "kubernetes.io/hostname", "operator": "In", "values": []string{node}}}}}}},
		}})
	}
	affinity := testutil.Field(t, database, "spec", "affinity").(map[string]any)
	return append(made,
		map[string]any{"apiVersion": "v1", "kind": "PersistentVolumeClaim", "metadata": map[string]any{"name": name, "namespace": namespace, "annotations": bound}, "spec": claim},
		map[string]any{"apiVersion": "v1", "kind": "Pod",
			"metadata": map[string]any{"name": name, "namespace": namespace, "labels": map[string]any{"cnpg.io/cluster": "harbor-database", "cnpg.io/instanceName": name}},
			"spec": map[string]any{
				"affinity": map[string]any{"nodeAffinity": affinity["nodeAffinity"]}, "tolerations": affinity["tolerations"],
				"topologySpreadConstraints": testutil.Field(t, database, "spec", "topologySpreadConstraints"),
				"containers":                []any{map[string]any{"name": "postgres", "image": "postgres"}},
				"volumes":                   []any{map[string]any{"name": "pgdata", "persistentVolumeClaim": map[string]any{"claimName": name}}},
			}})
}

func TestAPIServer_ANewInstanceOfHarborsDatabaseWaitsForALostZoneAndTakesItsVolumeThere(t *testing.T) {
	m := startMeshNodes(t, nodeZones...)
	database := testutil.Named(t, harborOverZones(t), "Cluster", "harbor-database")
	provisioner := testutil.Documents(t, testutil.Manifest(t, "local-path-provisioner", components.HostingServed().Served).Bytes)
	list := func(items ...any) []byte {
		return jsonOf(t, map[string]any{"apiVersion": "v1", "kind": "List", "items": items})
	}
	m.admin(t, list(map[string]any{"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]any{"name": components.HarborNamespace}},
		testutil.Named(t, provisioner, "StorageClass", "local-path")), "create", "-f", "-")
	m.await(t, func() bool {
		out, _ := m.adminCommand(nil, "get", "serviceaccount", "default", "-n", components.HarborNamespace, "-o", "name").Output()
		return len(out) > 0
	}, "the account of the instances' pods")
	for i := range nodeZones {
		m.admin(t, list(databaseInstance(t, database, i+1, fmt.Sprintf("worker-%d", i+1))...), "create", "-f", "-")
	}
	instances := []string{"-n", components.HarborNamespace, "-l", "cnpg.io/cluster=harbor-database"}
	m.await(t, func() bool { return standsIn(m.pods(t, instances...), 3, "1", "2", "3") }, "one instance in each zone, beside its volume")
	m.lose(t, "worker-3", "cp-3")
	m.remove(t, "worker-3", "cp-3")
	// The scheduler writes the node it chose on a claim whose volume the provisioner then makes there.
	chosen := func() string {
		return string(m.admin(t, nil, "get", "pvc", "harbor-database-4", "-n", components.HarborNamespace, "-o",
			`jsonpath={.metadata.annotations.volume\.kubernetes\.io/selected-node}`))
	}

	m.admin(t, list(databaseInstance(t, database, 4, "")...), "create", "-f", "-")

	m.await(t, func() bool { return chosen() != "" || standsIn(m.pods(t, instances...), 3, "1", "2") }, "the scheduler judges the new instance")
	require.Empty(t, chosen(), "a node of a zone left, whose disk would keep the new instance beside another")

	m.replaceThird(t)
	m.comeBack(t, "worker-3", "cp-3")

	m.await(t, func() bool { return chosen() != "" }, "a node for the new instance's volume")
	assert.Equal(t, "worker-3", chosen(), "the node of the new instance's volume, in the zone that returned")
}
