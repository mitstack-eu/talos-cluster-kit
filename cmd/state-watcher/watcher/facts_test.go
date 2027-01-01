// Each fact reads as the node report's own member, carries the time of its reading, and is null when it cannot be read.
package watcher_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/helpers/reportproof"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	authenticationv1 "k8s.io/api/authentication/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/mitstack-eu/talos-cluster-kit/cmd/state-watcher/watcher"
)

const (
	// told is longer than a reading, the wait that proves it and the sender's gap take together.
	told = 20 * time.Second
	// reportEvery is the time between two node reports, each of which leaves new readings.
	reportEvery = 5 * time.Minute
	runners     = "mitstack-runners"
)

var (
	// served is where the API server serves each kind the generic client reads.
	served = map[string]schema.GroupVersionResource{
		"Namespace":             {Version: "v1", Resource: "namespaces"},
		"Node":                  {Version: "v1", Resource: "nodes"},
		"Pod":                   {Version: "v1", Resource: "pods"},
		"ConfigMap":             {Version: "v1", Resource: "configmaps"},
		"Service":               {Version: "v1", Resource: "services"},
		"ServiceAccount":        {Version: "v1", Resource: "serviceaccounts"},
		"ResourceQuota":         {Version: "v1", Resource: "resourcequotas"},
		"LimitRange":            {Version: "v1", Resource: "limitranges"},
		"PersistentVolumeClaim": {Version: "v1", Resource: "persistentvolumeclaims"},
		"Deployment":            {Group: "apps", Version: "v1", Resource: "deployments"},
		"Ingress":               {Group: "networking.k8s.io", Version: "v1", Resource: "ingresses"},
		"NetworkPolicy":         {Group: "networking.k8s.io", Version: "v1", Resource: "networkpolicies"},
		"Role":                  {Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"},
		"RoleBinding":           {Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "rolebindings"},
		"Application":           {Group: "argoproj.io", Version: "v1alpha1", Resource: "applications"},
		"AppProject":            {Group: "argoproj.io", Version: "v1alpha1", Resource: "appprojects"},
		"ExternalSecret":        {Group: "external-secrets.io", Version: "v1", Resource: "externalsecrets"},
		"Cluster":               {Group: "postgresql.cnpg.io", Version: "v1", Resource: "clusters"},
		"Database":              {Group: "postgresql.cnpg.io", Version: "v1", Resource: "databases"},
		"DatabaseRole":          {Group: "postgresql.cnpg.io", Version: "v1", Resource: "databaseroles"},
		"ObjectStore":           {Group: "barmancloud.cnpg.io", Version: "v1", Resource: "objectstores"},
		"EphemeralRunner":       {Group: "actions.github.com", Version: "v1alpha1", Resource: "ephemeralrunners"},
	}
	readingsAt = types.NamespacedName{Namespace: "mitstack-node", Name: "mitstack-node-readings"}
)

func (r *rig) refuseList(action clienttesting.Action) (bool, runtime.Object, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	err := r.refusing[action.GetResource().Resource]
	return err != nil, nil, err
}

func (r *rig) watchDynamic(action clienttesting.Action) (bool, watch.Interface, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	resource := action.GetResource()
	if err := r.refusing[resource.Resource]; err != nil {
		return true, nil, err
	}
	events, err := r.dynamic.Tracker().Watch(resource, action.GetNamespace())
	r.opened[resource.Resource] = append(r.opened[resource.Resource], events)
	return true, events, err
}

// refuse has the API server answer each list and watch of the resource with err, or normally when it is nil, from the end of its open watch on.
func (r *rig) refuse(resource string, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.refusing[resource] = err
	for _, events := range r.opened[resource] {
		events.Stop()
	}
	r.opened[resource] = nil
}

func (r *rig) remove(t *testing.T, kind, namespace, name string) {
	t.Helper()
	require.NoError(t, r.dynamic.Tracker().Delete(served[kind], namespace, name))
}

// statedIn is each fact the requests since the first n stated, by name, with how often they did.
func (r *rig) statedIn(n int) map[string]int {
	r.mu.Lock()
	defer r.mu.Unlock()
	times := map[string]int{}
	for _, sent := range r.stating[n:] {
		for _, fact := range sent.Facts {
			times[fact.Name]++
		}
	}
	return times
}

func (r *rig) requests() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.stating)
}

// read asks the platform for a fact as a block's reader does, and returns false for one it was never told.
func (r *rig) read(t *testing.T, name string) (contract.Fact, bool) {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/v1/subscriptions/"+cluster.Subscription+"/source-facts?name="+url.QueryEscape(name), nil)
	req.Header.Set("Authorization", "Bearer "+readerToken)
	rec := httptest.NewRecorder()
	r.platform.ServeHTTP(rec, req)
	if rec.Code == http.StatusNotFound {
		return contract.Fact{}, false
	}
	require.Equal(t, http.StatusOK, rec.Code, rec.Body)
	var fact contract.Fact
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &fact))
	return fact, true
}

func (r *rig) fact(t *testing.T, name string) contract.Fact {
	t.Helper()
	fact, stated := r.read(t, name)
	require.True(t, stated, "%s was never stated; the watcher logged:\n%s", name, r.logged())
	return fact
}

func (r *rig) value(t *testing.T, name string) any {
	t.Helper()
	return decoded(t, r.fact(t, name).Value)
}

func decoded(t *testing.T, raw []byte) any {
	t.Helper()
	var value any
	require.NoError(t, json.Unmarshal(raw, &value))
	return value
}

func index(names ...string) map[string]any {
	listed := make([]any, len(names))
	for i, name := range names {
		listed[i] = name
	}
	return map[string]any{"names": listed, "complete": true}
}

// ofKinds is an index that vouches for kinds alone, since a labelled object can be of a kind the watcher never reads.
func ofKinds(kinds any, names ...string) map[string]any {
	about := index(names...)
	about["complete"], about["kinds"] = false, kinds
	return about
}

func subscriptionKinds(unread string) []any {
	return slices.DeleteFunc([]any{"namespace", "serviceaccount", "service", "resourcequota", "limitrange", "deployment.apps", "ingress.networking.k8s.io",
		"networkpolicy.networking.k8s.io", "role.rbac.authorization.k8s.io", "rolebinding.rbac.authorization.k8s.io", "application.argoproj.io",
		"appproject.argoproj.io", "externalsecret.external-secrets.io"}, func(kind any) bool { return kind == unread })
}

func reportFile(t *testing.T, path ...string) any {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(append([]string{"..", "..", "..", "report", "testdata"}, path...)...))
	require.NoError(t, err)
	return decoded(t, raw)
}

// fixtures is each object of kinds in a list the report's own tests read, whose items may leave their kind out.
func fixtures(t *testing.T, file string, kinds ...string) []runtime.Object {
	t.Helper()
	var objects []runtime.Object
	for _, item := range reportFile(t, file).(map[string]any)["items"].([]any) {
		object := &unstructured.Unstructured{Object: item.(map[string]any)}
		if object.GetKind() == "" {
			object.SetGroupVersionKind(served[kinds[0]].GroupVersion().WithKind(kinds[0]))
		}
		if slices.Contains(kinds, object.GetKind()) {
			objects = append(objects, object)
		}
	}
	return objects
}

func object(kind, namespace, name string, fields map[string]any) *unstructured.Unstructured {
	made := &unstructured.Unstructured{Object: map[string]any{}}
	maps.Copy(made.Object, fields)
	made.SetGroupVersionKind(served[kind].GroupVersion().WithKind(kind))
	made.SetNamespace(namespace)
	made.SetName(name)
	return made
}

func ownedByApp(object *unstructured.Unstructured, subscription string) *unstructured.Unstructured {
	object.SetLabels(map[string]string{"mitstack.dev/subscription": subscription})
	return object
}

// leave puts readings where the node report leaves them, made at that time.
func (r *rig) leave(t *testing.T, madeAt time.Time, readings map[string]any) {
	t.Helper()
	stamped := maps.Clone(readings)
	stamped["madeAt"] = madeAt.UTC().Format(time.RFC3339)
	text, err := json.Marshal(stamped)
	require.NoError(t, err)
	r.apply(t, object("ConfigMap", readingsAt.Namespace, readingsAt.Name, map[string]any{"data": map[string]any{"readings": string(text)}}))
}

// readingsIn is the part of a posted report that its script leaves for the watcher.
func readingsIn(body map[string]any) map[string]any {
	left := map[string]any{"nodes": body["nodes"], "cloudNativePG": body["cloudNativePG"]}
	for _, member := range []string{"etcd", "ingressAnswers", "gateways", "runners"} {
		if value, held := body[member]; held {
			left[member] = value
		}
	}
	return left
}

// ofNamespace is each entry of a report's list that lies in namespace.
func ofNamespace(list any, namespace string) []any {
	return slices.DeleteFunc(slices.Clone(list.([]any)), func(entry any) bool { return entry.(map[string]any)["namespace"] != namespace })
}

func namespacesOf(list any) []string {
	var names []string
	for _, entry := range list.([]any) {
		names = append(names, entry.(map[string]any)["namespace"].(string))
	}
	slices.Sort(names)
	return slices.Compact(names)
}

// withoutOutput takes away what a container printed, which the report carries and no fact does.
func withoutOutput(pods any) any {
	for _, pod := range pods.([]any) {
		for _, held := range pod.(map[string]any)["containers"].([]any) {
			container := held.(map[string]any)
			if container["state"] == "terminated" {
				delete(container, "message")
			}
			if failure, failed := container["lastFailure"].(map[string]any); failed {
				delete(failure, "message")
			}
		}
	}
	return pods
}

// assertByNamespace compares the index name and each fact under it with the entries of the report's list.
func (r *rig) assertByNamespace(t *testing.T, name string, list any) {
	t.Helper()
	namespaces := namespacesOf(list)
	assert.Equal(t, index(namespaces...), r.value(t, name))
	for _, namespace := range namespaces {
		assert.ElementsMatch(t, ofNamespace(list, namespace), r.value(t, name+"/"+namespace), "%s of %s", name, namespace)
	}
}

func TestRun_EachFactReadsAsTheNodeReportOfTheSameClusterPostsIt(t *testing.T) {
	report := reportFile(t, "golden", "healthy-body.json").(map[string]any)
	kindOf := map[string]string{"namespace": "Namespace", "deployment.apps": "Deployment", "appproject.argoproj.io": "AppProject", "externalsecret.external-secrets.io": "ExternalSecret"}
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		r.reportNodes(t)
		r.apply(t, fixtures(t, "nodes.json", "Node")...)
		r.apply(t, fixtures(t, "pods.json", "Pod")...)
		r.apply(t, fixtures(t, "applications.json", "Application")...)
		r.apply(t, fixtures(t, "cloudnative-pg.json", "Cluster", "Database", "DatabaseRole")...)
		r.apply(t, fixtures(t, "object-stores.json", "ObjectStore")...)
		r.apply(t, fixtures(t, "storage-and-services.json", "PersistentVolumeClaim")...)
		for file, kind := range kindOf {
			r.apply(t, fixtures(t, filepath.Join("subscription-resources", file+".json"), kind)...)
		}
		r.leave(t, time.Now(), readingsIn(report))

		r.start(t)
		r.after(told)

		assert.ElementsMatch(t, report["nodes"], r.value(t, contract.FactNodes))
		for name, member := range map[string]string{contract.FactIngressAnswers: "ingressAnswers", contract.FactGateways: "gateways", contract.FactEtcdMembers: "etcd", contract.FactIngresses: "ingresses"} {
			assert.Equal(t, report[member], r.value(t, name), name)
		}
		_, sweeps := r.read(t, contract.FactRunners)
		assert.False(t, sweeps, "a cluster that runs no runners states nothing of them")
		r.assertByNamespace(t, contract.FactPods, withoutOutput(report["pods"]))
		r.assertByNamespace(t, contract.FactStorageClaims, report["storage"].(map[string]any)["claims"])
		r.assertByNamespace(t, contract.FactDatabases, report["cloudNativePG"])
		for _, namespace := range namespacesOf(report["cloudNativePGObjectStores"]) {
			assert.ElementsMatch(t, ofNamespace(report["cloudNativePGObjectStores"], namespace), r.value(t, contract.BackupWindowsFact(namespace)))
		}
		var applications []string
		for _, held := range reportFile(t, "golden", "argocd.json").(map[string]any)["applications"].([]any) {
			application := held.(map[string]any)
			delete(application, "resourcesDigest")
			applications = append(applications, application["name"].(string))
			assert.Equal(t, application, r.value(t, contract.AppliedObjectsFact(application["name"].(string))))
		}
		slices.Sort(applications)
		assert.Equal(t, index(applications...), r.value(t, contract.FactAppliedObjects))
		kinds := report["subscriptionResourceKinds"]
		assert.Equal(t, ofKinds(kinds, "sub_deploy012345", "sub_slice0123456"), r.value(t, contract.FactSubscriptionObjects))
		for _, subscription := range []string{"sub_deploy012345", "sub_slice0123456"} {
			objects := slices.DeleteFunc(slices.Clone(report["subscriptionResources"].([]any)), func(entry any) bool { return entry.(map[string]any)["subscription"] != subscription })
			assert.Equal(t, map[string]any{"subscriptionResources": objects, "subscriptionResourceKinds": kinds}, r.value(t, contract.SubscriptionObjectsFact(subscription)))
		}
	})
}

func TestRun_EachPodsFactReadsAsTheNodeReportsWithoutWhatItsContainersPrinted(t *testing.T) {
	for _, file := range []string{"traefik-pods.json", "failed-job-pods.json", "failed-runner-pods.json", "runner-pods.json"} {
		t.Run(file, func(t *testing.T) {
			report := reportFile(t, "golden", file)
			synctest.Test(t, func(t *testing.T) {
				r := newRig(t)
				r.cfg.RunnersNamespace = runners
				r.reportNodes(t)
				r.apply(t, fixtures(t, file, "Pod")...)

				r.start(t)
				r.after(told)

				r.assertByNamespace(t, contract.FactPods, withoutOutput(report))
			})
		})
	}
}

func TestRun_TheIngressesAreOneFactThatReadsAsTheNodeReports(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		r.reportNodes(t)
		r.apply(t, fixtures(t, "ingresses.json", "Ingress")...)

		r.start(t)
		r.after(told)

		assert.ElementsMatch(t, reportFile(t, "golden", "ingresses.json"), r.value(t, contract.FactIngresses))
	})
}

func TestRun_ADatabaseCarriesItsInstancesAsTheNewestNodeReportReadThemAndTheTimeItWasReadItself(t *testing.T) {
	report := reportFile(t, "golden", "instance-status.json")
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		r.reportNodes(t)
		r.apply(t, fixtures(t, "instance-status-clusters.json", "Cluster", "Database")...)
		r.leave(t, time.Now().Add(-time.Minute), map[string]any{"cloudNativePG": report})
		started := time.Now()

		r.start(t)
		r.after(told)

		r.assertByNamespace(t, contract.FactDatabases, report)
		for _, name := range []string{contract.FactDatabases, contract.DatabasesFact("app-pg"), contract.DatabasesFact("app-solo")} {
			assert.False(t, r.fact(t, name).At.Before(started), "%s was read at %s", name, r.fact(t, name).At)
		}
	})
}

func TestRun_ANodesAPIServerIsReadFromItsMirrorPodInKubeSystemAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		r.reportNodes(t)
		r.apply(t, fixtures(t, "nodes.json", "Node")...)
		r.apply(t, fixtures(t, "api-server-pods.json", "Pod")...)

		r.start(t)
		r.after(told)

		got := map[string]any{}
		for _, node := range r.value(t, contract.FactNodes).([]any) {
			got[node.(map[string]any)["name"].(string)] = node.(map[string]any)["apiServer"]
		}
		assert.Equal(t, map[string]any{
			"poc-talos4-cp1": map[string]any{"serviceAccountExtendTokenExpiration": "false", "kubeletCertificateAuthority": true},
			"poc-talos4-cp2": map[string]any{"serviceAccountExtendTokenExpiration": nil, "kubeletCertificateAuthority": false},
			"poc-talos4-cp3": nil,
		}, got)
	})
}

func roomOf(name, cpu string) *unstructured.Unstructured {
	return object("Node", "", name, map[string]any{"status": map[string]any{"allocatable": map[string]any{"cpu": cpu, "memory": "8Gi", "pods": "110"},
		"nodeInfo": map[string]any{"bootID": "boot-of-" + name}}})
}

func (r *rig) room(t *testing.T) map[string]any {
	t.Helper()
	room := map[string]any{}
	for _, node := range r.value(t, contract.FactNodes).([]any) {
		room[node.(map[string]any)["name"].(string)] = node.(map[string]any)["allocatable"].(map[string]any)["cpu"]
	}
	return room
}

func TestRun_ANewNodeAddsItsFreeRoomWithATimeAfterItJoined(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		r.reportNodes(t)
		r.apply(t, roomOf("node-a", "4"))
		r.start(t)
		r.after(told)
		before := r.room(t)
		joined := time.Now()

		r.apply(t, roomOf("node-b", "8"))
		r.after(told)

		assert.Equal(t, map[string]any{"node-a": "4"}, before)
		assert.Equal(t, map[string]any{"node-a": "4", "node-b": "8"}, r.room(t))
		assert.False(t, r.fact(t, contract.FactNodes).At.Before(joined), "a reader that waits for the new node takes the fact")
	})
}

func storeBackedUpAt(at string) *unstructured.Unstructured {
	return object("ObjectStore", "app-pg", "shared", map[string]any{"status": map[string]any{"serverRecoveryWindow": map[string]any{"shared": map[string]any{
		"firstRecoverabilityPoint": "2026-11-01T02:00:00Z", "lastSuccessfulBackupTime": at}}}})
}

func TestRun_ABackupThatEndsBecomesAFactOfItsNamespace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		r.reportNodes(t)
		r.apply(t, storeBackedUpAt("2026-11-12T02:00:11Z"))
		r.start(t)
		r.after(told)

		r.apply(t, storeBackedUpAt("2026-11-13T02:00:09Z"))
		r.after(told)

		assert.Equal(t, []any{map[string]any{"namespace": "app-pg", "kind": "ObjectStore", "name": "shared", "subscription": nil,
			"recoveryWindows": map[string]any{"shared": map[string]any{"firstRecoverabilityPoint": "2026-11-01T02:00:00Z",
				"lastSuccessfulBackupTime": "2026-11-13T02:00:09Z", "lastFailedBackupTime": nil}}}}, r.value(t, contract.BackupWindowsFact("app-pg")))
	})
}

func TestRun_AnUnchangedClusterStatesEachFactOnceInAnHourAndVouchesForThemAll(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		r.reportNodes(t)
		beaten := func() *unstructured.Unstructured {
			node := roomOf("node-a", "4")
			require.NoError(t, unstructured.SetNestedSlice(node.Object, []any{map[string]any{"type": "Ready", "status": "True",
				"lastHeartbeatTime": time.Now().UTC().Format(time.RFC3339)}}, "status", "conditions"))
			return node
		}
		readings := map[string]any{"etcd": map[string]any{"members": []any{}, "leader": nil, "statusError": nil}, "ingressAnswers": []any{}, "gateways": []any{}}
		r.apply(t, beaten(), storeBackedUpAt("2026-11-12T02:00:11Z"), object("Pod", "app-shop", "web-1", nil),
			ownedByApp(object("Namespace", "", "app-shop", nil), "sub_app"), application("shop", "web", health("Healthy")))
		r.leave(t, time.Now(), readings)
		r.start(t)
		r.after(told)
		first, names := r.requests(), r.statedIn(0)

		for range 12 {
			r.after(reportEvery)
			r.apply(t, beaten())
			r.leave(t, time.Now(), readings)
		}

		assert.Contains(t, names, contract.FactNodes)
		once := map[string]int{}
		for name := range names {
			once[name] = 1
		}
		assert.Equal(t, once, r.statedIn(first))
		for name := range names {
			assert.WithinDuration(t, time.Now(), r.fact(t, name).HoldsAt, 2*reportEvery+told, "%s still holds", name)
		}
	})
}

func TestRun_AThingThatIsGoneLeavesItsIndexAndLeavesNoOldValueBehind(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		r.reportNodes(t)
		r.apply(t, object("Pod", "app-shop", "web-1", nil), object("Pod", "app-pg", "shared-1", nil), storeBackedUpAt("2026-11-12T02:00:11Z"),
			object("PersistentVolumeClaim", "app-pg", "data", nil), object("Database", "app-pg", "shop", nil),
			ownedByApp(object("Namespace", "", "app-shop", nil), "sub_app"), ownedByApp(object("Namespace", "", "app-pg", nil), "sub_pg"),
			application("shop", "", health("Healthy")))
		r.start(t)
		r.after(told)
		require.Equal(t, index("app-pg", "app-shop"), r.value(t, contract.FactPods))

		r.remove(t, "Pod", "app-pg", "shared-1")
		r.remove(t, "PersistentVolumeClaim", "app-pg", "data")
		r.remove(t, "Database", "app-pg", "shop")
		r.remove(t, "ObjectStore", "app-pg", "shared")
		r.remove(t, "Namespace", "", "app-pg")
		r.remove(t, "Application", "argocd", "shop")
		r.after(2 * told)

		assert.Equal(t, index("app-shop"), r.value(t, contract.FactPods))
		assert.Equal(t, ofKinds(subscriptionKinds(""), "sub_app"), r.value(t, contract.FactSubscriptionObjects))
		for _, name := range []string{contract.FactStorageClaims, contract.FactDatabases, contract.FactAppliedObjects} {
			assert.Equal(t, index(), r.value(t, name), name)
		}
		for _, name := range []string{contract.PodsFact("app-pg"), contract.StorageClaimsFact("app-pg"), contract.DatabasesFact("app-pg"), contract.BackupWindowsFact("app-pg")} {
			assert.Equal(t, []any{}, r.value(t, name), name)
		}
		assert.True(t, r.fact(t, contract.PodsFact("app-pg")).At.Equal(r.fact(t, contract.FactPods).At), "the index and its things are one reading")
	})
}

func TestRun_AKindThatCannotBeReadIsNullAndTheOtherFactsAndTheStatesGoOn(t *testing.T) {
	missing := apierrors.NewNotFound(schema.GroupResource{Resource: "any"}, "")
	incomplete := func(left string) map[string]any {
		kinds := subscriptionKinds(left)
		return map[string]any{contract.FactSubscriptionObjects: ofKinds(kinds, "sub_app"),
			contract.SubscriptionObjectsFact("sub_app"): map[string]any{"subscriptionResourceKinds": kinds,
				"subscriptionResources": []any{map[string]any{"namespace": nil, "kind": "namespace", "name": "app-shop", "subscription": "sub_app"}}}}
	}
	for resource, want := range map[string]map[string]any{
		"nodes":                  {contract.FactNodes: nil},
		"pods":                   {contract.FactPods: nil, contract.PodsFact("app-pg"): nil},
		"persistentvolumeclaims": {contract.FactStorageClaims: nil, contract.StorageClaimsFact("app-pg"): nil},
		"clusters":               {contract.FactDatabases: nil, contract.DatabasesFact("app-pg"): nil},
		"databases":              {contract.FactDatabases: nil, contract.DatabasesFact("app-pg"): nil},
		"databaseroles":          {contract.FactDatabases: nil, contract.DatabasesFact("app-pg"): nil},
		"objectstores":           {contract.BackupWindowsFact("app-pg"): nil},
		"externalsecrets":        incomplete("externalsecret.external-secrets.io"),
		"limitranges":            incomplete("limitrange"),
	} {
		t.Run(resource, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newRig(t, deployment("web", 1, 1))
				r.reportNodes(t)
				r.apply(t, roomOf("node-a", "4"), storeBackedUpAt("2026-11-12T02:00:11Z"), object("Pod", "app-pg", "shared-1", nil), object("Database", "app-pg", "shop", nil),
					object("PersistentVolumeClaim", "app-pg", "data", nil), ownedByApp(object("Namespace", "", "app-shop", nil), "sub_app"))
				r.start(t)
				r.after(told)
				for name := range want {
					require.NotNil(t, r.value(t, name), "%s before the kind is refused", name)
				}

				r.refuse(resource, missing)
				r.after(time.Minute)
				r.set(t, deployment("web", 0, 1))
				sent := r.after(settled)

				for name, value := range want {
					assert.Equal(t, value, r.value(t, name), name)
				}
				for _, name := range []string{contract.FactNodes, contract.FactPods, contract.FactDatabases, contract.FactIngresses} {
					if _, unread := want[name]; !unread {
						assert.NotNil(t, r.value(t, name), name)
					}
				}
				assert.Equal(t, contract.MessageState("down"), newest(sent)["web"].State, "the states go on")
				assert.Contains(t, r.logged(), resource+" cannot be read")

				r.refuse(resource, nil)
				r.after(2 * time.Minute)
				for name := range want {
					assert.NotNil(t, r.value(t, name), "%s once the kind is read again", name)
				}
				assert.Contains(t, r.logged(), resource+" can be read again")
			})
		})
	}
}

// A connection can be dead for seconds before the watch on it ends, and what happened meanwhile is in no reading.
func TestRun_AReadingThatTheEndOfAWatchInterruptsIsTakenAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		r.reportNodes(t)
		r.apply(t, roomOf("node-a", "4"), object("Pod", "app-shop", "web-1", nil))
		r.start(t)
		r.after(told)

		r.apply(t, roomOf("node-b", "8"))
		r.after(6 * time.Second)
		ended := time.Now()
		r.refuse("pods", nil)
		r.after(7 * time.Second)
		early := r.room(t)
		r.after(told)

		assert.Equal(t, map[string]any{"node-a": "4"}, early)
		assert.Equal(t, map[string]any{"node-a": "4", "node-b": "8"}, r.room(t))
		assert.False(t, r.fact(t, contract.FactNodes).At.Before(ended), "the reading begins after the watch ended")
	})
}

func TestRun_WhatOnlyTheNodeReportReadsCarriesItsTimeAndIsNullOnceItIsOldOrMissing(t *testing.T) {
	names := []string{contract.FactEtcdMembers, contract.FactIngressAnswers, contract.FactGateways, contract.FactRunners}
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		r.cfg.RunnersNamespace = runners
		r.reportNodes(t)
		r.apply(t, roomOf("node-a", "4"), object("Cluster", "app-pg", "shared", nil))
		r.start(t)
		r.after(told)
		for _, name := range names {
			assert.Nil(t, r.value(t, name), "%s before the first report left its readings", name)
		}
		readings := map[string]any{"etcd": map[string]any{"members": []any{}, "leader": "25afe91c7e8956f1", "statusError": nil},
			"ingressAnswers": []any{map[string]any{"node": "node-a"}}, "gateways": []any{map[string]any{"address": "10.0.0.2", "passed": true}},
			"runners": []any{map[string]any{"scaleSet": "ci", "listed": 1.0}},
			"nodes":   []any{map[string]any{"name": "node-a", "bootID": "boot-of-node-a", "kubeletServing": map[string]any{"verified": true}}},
			"cloudNativePG": []any{map[string]any{"namespace": "app-pg", "kind": "Cluster", "name": "shared",
				"instanceStatus": []any{map[string]any{"name": "shared-1"}}}}}
		member := func(name, member string) any {
			t.Helper()
			return r.value(t, name).([]any)[0].(map[string]any)[member]
		}

		made := time.Now()
		r.leave(t, made, readings)
		r.after(told)

		for i, name := range names {
			assert.Equal(t, readings[[]string{"etcd", "ingressAnswers", "gateways", "runners"}[i]], r.value(t, name), name)
			assert.True(t, r.fact(t, name).At.Equal(made), "%s was read at %s", name, r.fact(t, name).At)
		}
		assert.Equal(t, map[string]any{"verified": true}, member(contract.FactNodes, "kubeletServing"))
		assert.NotNil(t, member(contract.DatabasesFact("app-pg"), "instanceStatus"))

		rebooted := roomOf("node-a", "4")
		require.NoError(t, unstructured.SetNestedField(rebooted.Object, "another-boot", "status", "nodeInfo", "bootID"))
		r.apply(t, rebooted)
		r.after(told)
		assert.Nil(t, member(contract.FactNodes, "kubeletServing"), "the reading is of the boot before")

		r.after(3*reportEvery + time.Minute)
		for _, name := range names {
			assert.Nil(t, r.value(t, name), "%s once three reports are missing", name)
		}
		assert.Nil(t, member(contract.DatabasesFact("app-pg"), "instanceStatus"))
	})
}

func TestRun_WhatTheNodeReportReadBeforeTheFactWasNullStillReachesAPlatformThatHoldsTheNull(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, deployment("web", 1, 1))
		r.reportNodes(t)
		r.start(t)
		r.after(told)
		require.Nil(t, r.value(t, contract.FactGateways))
		gateways := []any{map[string]any{"address": "10.0.0.2", "passed": true}}

		// A kind of the states that cannot be read ends the sender, and the next one knows nothing of the null.
		r.answerWith(errors.New("connection refused"))
		r.endWatch(t)
		r.leave(t, time.Now().Add(-time.Minute), map[string]any{"gateways": gateways})
		r.after(told)
		r.answerWith(nil)
		r.after(2 * time.Minute)

		assert.Equal(t, gateways, r.value(t, contract.FactGateways))
	})
}

func TestRun_AClusterWhoseNodeReportLeavesNoReadingsStatesNoFactThatOnlyTheReportReads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		r.cfg.Readings = types.NamespacedName{}
		r.reportNodes(t)
		r.apply(t, roomOf("node-a", "4"), object("Cluster", "app-pg", "shared", nil))
		r.refuse("configmaps", errors.New("the account has no right to a ConfigMap"))
		r.start(t)
		r.after(told)

		for _, name := range []string{contract.FactEtcdMembers, contract.FactIngressAnswers, contract.FactGateways, contract.FactRunners} {
			_, stated := r.read(t, name)
			assert.False(t, stated, name)
		}
		for _, name := range []string{contract.FactNodes, contract.DatabasesFact("app-pg")} {
			assert.NotNil(t, r.value(t, name), name)
		}
		assert.NotContains(t, r.logged(), "configmaps", "the watcher asks for no ConfigMap")
	})
}

func TestRun_StatesTheFactsAgainOnceItCanTellTheStatesAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, deployment("web", 1, 1))
		r.reportNodes(t)
		r.apply(t, roomOf("node-a", "4"))
		r.start(t)
		r.after(told)
		stated := r.statedIn(0)

		r.answerWith(errors.New("connection refused"))
		r.endWatch(t)
		before := r.requests()
		r.apply(t, roomOf("node-a", "2"))
		r.after(time.Hour)
		silent := r.requests() - before
		r.answerWith(nil)
		r.after(2 * time.Minute)

		assert.Zero(t, silent)
		assert.ElementsMatch(t, slices.Collect(maps.Keys(stated)), slices.Collect(maps.Keys(r.statedIn(before))))
		assert.Equal(t, map[string]any{"node-a": "2"}, r.room(t))
	})
}

func keySets(t *testing.T, key ed25519.PrivateKey) (first, second []byte) {
	t.Helper()
	next, _, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	first = reportproof.KeySet(kid, key.Public().(ed25519.PublicKey))
	joined := decoded(t, first).(map[string]any)
	joined["keys"] = append(joined["keys"].([]any), decoded(t, reportproof.KeySet("next", next)).(map[string]any)["keys"].([]any)...)
	second, err = json.Marshal(joined)
	require.NoError(t, err)
	return first, second
}

func TestRun_TellsTheKeySetWithItsFirstRequestAndAChangedOneWithAProofOfTheKeyBefore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, deployment("web", 1, 1))
		current, next := keySets(t, r.key)
		var unread error
		r.cfg.KeySet = func(context.Context) ([]byte, error) {
			r.mu.Lock()
			defer r.mu.Unlock()
			return current, unread
		}
		r.cfg.Sender.ProveKeySet = func(_ context.Context, keySet []byte) (string, error) {
			return reportproof.SignKeySet(r.key, kid, keySet, origin, time.Now())
		}
		change := func(keySet []byte, err error) {
			r.mu.Lock()
			defer r.mu.Unlock()
			current, unread = keySet, err
		}

		opening := r.start(t)
		r.after(told)
		change(nil, errors.New("the key set is away"))
		r.after(2 * time.Minute)
		before := r.requests()
		change(next, nil)
		r.after(2 * time.Minute)

		require.Len(t, opening, 1, "no node report came before it, so the request itself brings the key set")
		assert.JSONEq(t, string(reportproof.KeySet(kid, r.key.Public().(ed25519.PublicKey))), string(opening[0].KeySet))
		assert.Contains(t, r.logged(), "the key set is away")
		r.mu.Lock()
		defer r.mu.Unlock()
		var stated []string
		for _, sent := range r.stating[before:] {
			if len(sent.KeySet) > 0 {
				stated = append(stated, string(sent.KeySet))
			}
		}
		require.Len(t, stated, 1, "the changed key set is told once")
		assert.JSONEq(t, string(next), stated[0])
	})
}

func TestKeySetProof_MintsATenMinuteTokenOfItsOwnAccountForThePlatformAndTheKeySetAlone(t *testing.T) {
	kube := fake.NewClientset()
	var asked clienttesting.CreateActionImpl
	kube.PrependReactor("create", "serviceaccounts", func(action clienttesting.Action) (bool, runtime.Object, error) {
		asked = action.(clienttesting.CreateActionImpl)
		return true, &authenticationv1.TokenRequest{Status: authenticationv1.TokenRequestStatus{Token: "a.b.c"}}, nil
	})
	_, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	keySet, _ := keySets(t, key)

	proof, err := watcher.KeySetProof(kube, "mitstack-node", "watcher", origin)(t.Context(), keySet)

	require.NoError(t, err)
	require.Equal(t, "a.b.c", proof)
	assert.Equal(t, "mitstack-node/watcher/token", asked.Namespace+"/"+asked.Name+"/"+asked.Subresource)
	spec := asked.Object.(*authenticationv1.TokenRequest).Spec
	bound, err := reportproof.KeySetAudience(keySet)
	require.NoError(t, err)
	assert.Equal(t, []string{origin, bound}, spec.Audiences)
	assert.Equal(t, int64(600), *spec.ExpirationSeconds)
}

func TestRun_NoFactCarriesWhatAPodPrintedOrALoginAMessageRepeats(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		r.reportNodes(t)
		printed := object("Pod", "app-shop", "web-1", map[string]any{"status": map[string]any{"phase": "Failed", "message": logLine,
			"containerStatuses": []any{map[string]any{"name": "app", "state": map[string]any{"terminated": map[string]any{"exitCode": int64(1), "reason": "Error", "message": logLine}},
				"lastState": map[string]any{"terminated": map[string]any{"exitCode": int64(1), "reason": "Error", "message": logLine}}}}}})
		refused := map[string]any{"phase": "Failed", "message": "cannot fetch https://robot:s3cr3t-marker@git.example.com/shop: password=s3cr3t-marker refused (retried 3 times). No token: s3cr3t-marker, not found."}
		r.apply(t, object("Application", "argocd", "shop", map[string]any{"status": map[string]any{"operationState": refused}}), printed, ownedByApp(object("ExternalSecret", "app-shop", "shop-db", map[string]any{"spec": map[string]any{"target": map[string]any{"name": "login-of-the-shop"}}}), "sub_app"))

		r.start(t)
		r.after(told)

		require.Contains(t, r.statedIn(0), contract.PodsFact("app-shop"))
		assert.Equal(t, map[string]any{"phase": "Failed", "message": "cannot fetch https://git.example.com/shop: password=(hidden) refused (retried 3 times). No token: (hidden) not found."},
			r.value(t, contract.AppliedObjectsFact("shop")).(map[string]any)["operation"], "the rest of the message reads as the node report's")
		r.mu.Lock()
		defer r.mu.Unlock()
		sent := string(mustJSON(t, r.stating))
		for _, hidden := range []string{"s3cr3t-marker", "login-of-the-shop"} {
			assert.False(t, strings.Contains(sent, hidden), "a request carries %q", hidden)
		}
	})
}

func mustJSON(t *testing.T, value any) []byte {
	t.Helper()
	raw, err := json.Marshal(value)
	require.NoError(t, err)
	return raw
}
