package testutil

import (
	"crypto/sha256"
	"encoding/json"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// ObjectRef names a Kubernetes object as Argo CD lists it, with no namespace for a cluster-wide one.
type ObjectRef struct {
	Group, Kind, Namespace, Name string
}

func (r ObjectRef) String() string {
	if r.Namespace == "" {
		return r.Kind + " " + r.Name
	}
	return r.Kind + " " + r.Namespace + "/" + r.Name
}

func sortedRefs(objects map[ObjectRef]map[string]any) []ObjectRef {
	return slices.SortedFunc(maps.Keys(objects), func(a, b ObjectRef) int { return strings.Compare(a.String(), b.String()) })
}

// RefOf is the object doc states.
func RefOf(t *testing.T, doc map[string]any) ObjectRef {
	t.Helper()
	group, _, versioned := strings.Cut(Field(t, doc, "apiVersion").(string), "/")
	if !versioned {
		group = ""
	}
	namespace, _ := Field(t, doc, "metadata", "namespace").(string)
	return ObjectRef{Group: group, Kind: doc["kind"].(string), Namespace: namespace, Name: Field(t, doc, "metadata", "name").(string)}
}

// Cluster is a running cluster as far as a cluster repository reaches it: the objects its API serves, the ones Talos
// created once at the build among them, and Argo CD, whose Applications apply, change and prune what the repository holds
// and run its hooks. It tracks no field manager, so an object reads as it does once its Application's handover gave up
// Talos's fields.
type Cluster struct {
	t          *testing.T
	objects    map[ObjectRef]map[string]any
	repository map[string][]byte
	// applied is what each Application applied at its last sync, which it prunes once the repository drops it.
	applied map[string]map[ObjectRef]map[string]any
	// unread are the Applications whose address the cluster holds no repository credential for, so their last sync
	// compared and applied nothing.
	unread map[string]bool
	// steps is what each Application's last sync applied and ran, in order.
	steps map[string][]string
	// failing are the hooks that fail at each run.
	failing map[ObjectRef]bool
	// failed says why each Application's last sync failed, for one that did.
	failed map[string]string
}

// rootApplication is the cluster's own Application, whose address alone the cluster's repository credential opens.
var rootApplication = ObjectRef{Group: "argoproj.io", Kind: "Application", Namespace: "argocd", Name: "cluster"}

// BuildCluster creates each object of manifests once, as Talos does at a cluster's first build.
func BuildCluster(t *testing.T, manifests ...[]byte) *Cluster {
	t.Helper()
	c := &Cluster{t: t, objects: map[ObjectRef]map[string]any{}, repository: map[string][]byte{}, applied: map[string]map[ObjectRef]map[string]any{},
		unread: map[string]bool{}, steps: map[string][]string{}, failing: map[ObjectRef]bool{}, failed: map[string]string{}}
	for _, m := range manifests {
		for _, doc := range Documents(t, m) {
			c.objects[RefOf(t, doc)] = doc
		}
	}
	c.applied["cluster"] = map[ObjectRef]map[string]any{}
	return c
}

// Commit writes each file to the cluster repository, as a block's commit does, and takes out each file whose content is nil.
func (c *Cluster) Commit(files map[string][]byte) {
	for path, data := range files {
		if data == nil {
			delete(c.repository, path)
			continue
		}
		c.repository[path] = data
	}
}

// Files are the paths the cluster repository holds, sorted.
func (c *Cluster) Files() []string { return slices.Sorted(maps.Keys(c.repository)) }

// Object is the object the cluster's API serves under ref, or nil.
func (c *Cluster) Object(ref ObjectRef) map[string]any { return c.objects[ref] }

// Sync runs each Application once, the cluster Application first, so one it applies syncs in the same pass. On a cluster
// that holds the root Application, an Application at any other address applies nothing and reads sync "Unknown".
func (c *Cluster) Sync() {
	c.sync("cluster", "cluster")
	for _, app := range sortedRefs(c.objects) {
		if app.Kind != "Application" || app.Name == "cluster" {
			continue
		}
		if !c.readable(c.objects[app]) {
			c.unread[app.Name] = true
			continue
		}
		delete(c.unread, app.Name)
		c.sync(app.Name, Field(c.t, c.objects[app], "spec", "source", "path").(string))
	}
}

// Drift adds a label to the first object Application app applied, as an edit outside Argo CD does, so app reads
// OutOfSync until its next sync applies the object again.
func (c *Cluster) Drift(app string) {
	c.t.Helper()
	refs := sortedRefs(c.applied[app])
	require.NotEmpty(c.t, refs, "Argo CD's Application %s applied no object to change", app)
	served := maps.Clone(c.objects[refs[0]])
	metadata, _ := served["metadata"].(map[string]any)
	metadata = maps.Clone(metadata)
	if metadata == nil {
		metadata = map[string]any{}
	}
	labels, _ := metadata["labels"].(map[string]any)
	labels = maps.Clone(labels)
	if labels == nil {
		labels = map[string]any{}
	}
	labels["edited-outside-argocd"] = "true"
	metadata["labels"] = labels
	served["metadata"] = metadata
	require.False(c.t, reflect.DeepEqual(served, c.applied[app][refs[0]]), "the edit of %s leaves it as Argo CD's Application %s applied it", refs[0], app)
	c.objects[refs[0]] = served
}

// readable is whether the cluster's repository credential opens app's address: any address on a cluster built without
// the root Application, and otherwise the root Application's alone.
func (c *Cluster) readable(app map[string]any) bool {
	root, rooted := c.objects[rootApplication]
	return !rooted || Field(c.t, app, "spec", "source", "repoURL") == Field(c.t, root, "spec", "source", "repoURL")
}

// sync runs app's sync as Argo CD does: each step in turn, a step's objects applied before its hooks run, and the next
// step only once every hook before it succeeded. A hook that fails ends the sync there, pruning nothing; once every step
// succeeded, the sync prunes what app applied before and no longer states.
func (c *Cluster) sync(app, path string) {
	c.steps[app] = nil
	delete(c.failed, app)
	applied := map[ObjectRef]map[string]any{}
	for _, step := range c.plan(path) {
		for _, ref := range step.objects {
			c.objects[ref], applied[ref] = step.docs[ref], step.docs[ref]
			c.steps[app] = append(c.steps[app], "apply "+ref.String())
		}
		for _, ref := range step.hooks {
			if failure := c.runHook(app, ref, step.docs[ref]); failure != "" {
				c.failed[app] = failure
				kept := maps.Clone(c.applied[app])
				if kept == nil {
					kept = map[ObjectRef]map[string]any{}
				}
				maps.Copy(kept, applied)
				c.applied[app] = kept
				return
			}
		}
	}
	for ref := range c.applied[app] {
		if _, kept := applied[ref]; !kept {
			c.delete(ref)
		}
	}
	c.applied[app] = applied
}

// Argo CD's sync phases in the order a sync runs them. An object that is no hook applies in the Sync phase, and a hook
// of any other phase, such as SyncFail or Skip, never runs in a sync that succeeds.
var syncPhases = []string{"PreSync", "Sync", "PostSync"}

const (
	hookDeletePolicyAnnotation = "argocd.argoproj.io/hook-delete-policy"
	beforeHookCreation         = "BeforeHookCreation"
	hookSucceeded              = "HookSucceeded"
	hookFailed                 = "HookFailed"
)

// syncStep is one wave of one phase: the objects Argo CD applies and the hooks it runs there, each sorted by name.
type syncStep struct {
	phase, wave    int
	objects, hooks []ObjectRef
	docs           map[ObjectRef]map[string]any
}

// plan is the steps of a sync of the directory path, by phase and then by wave.
func (c *Cluster) plan(path string) []*syncStep {
	var steps []*syncStep
	at := func(phase, wave int) *syncStep {
		i := slices.IndexFunc(steps, func(s *syncStep) bool { return s.phase == phase && s.wave == wave })
		if i < 0 {
			steps = append(steps, &syncStep{phase: phase, wave: wave, docs: map[ObjectRef]map[string]any{}})
			i = len(steps) - 1
		}
		return steps[i]
	}
	sync := slices.Index(syncPhases, "Sync")
	for _, doc := range c.directory(path) {
		ref, wave := RefOf(c.t, doc), SyncWave(c.t, doc)
		if !IsHook(doc) {
			step := at(sync, wave)
			step.objects, step.docs[ref] = append(step.objects, ref), doc
			continue
		}
		for _, phase := range hookPhases(doc) {
			step := at(phase, wave)
			step.hooks, step.docs[ref] = append(step.hooks, ref), doc
		}
	}
	byName := func(a, b ObjectRef) int { return strings.Compare(a.String(), b.String()) }
	for _, step := range steps {
		slices.SortFunc(step.objects, byName)
		slices.SortFunc(step.hooks, byName)
	}
	slices.SortFunc(steps, func(a, b *syncStep) int {
		if a.phase != b.phase {
			return a.phase - b.phase
		}
		return a.wave - b.wave
	})
	return steps
}

// hookPhases are the indexes in syncPhases of each phase hook names, which may be several, separated by commas.
func hookPhases(hook map[string]any) []int {
	var phases []int
	for _, phase := range strings.Split(annotation(hook, hookAnnotation), ",") {
		if i := slices.Index(syncPhases, strings.TrimSpace(phase)); i >= 0 {
			phases = append(phases, i)
		}
	}
	return phases
}

func annotation(doc map[string]any, name string) string {
	metadata, _ := doc["metadata"].(map[string]any)
	annotations, _ := metadata["annotations"].(map[string]any)
	value, _ := annotations[name].(string)
	return value
}

// deletePolicies are the delete policies hook names, which are BeforeHookCreation alone, Argo CD's default, when it
// names none.
func deletePolicies(hook map[string]any) map[string]bool {
	named := annotation(hook, hookDeletePolicyAnnotation)
	if named == "" {
		return map[string]bool{beforeHookCreation: true}
	}
	policies := map[string]bool{}
	for _, policy := range strings.Split(named, ",") {
		policies[strings.TrimSpace(policy)] = true
	}
	return policies
}

// runHook runs the hook doc states under ref for app, and says why it failed, or nothing once it succeeded. Under
// BeforeHookCreation it first deletes the hook an earlier sync left; without that policy, a hook left there stands for
// this run too, as Argo CD reads the hook it finds rather than create it again. HookSucceeded and HookFailed delete the
// hook once it succeeded or failed.
func (c *Cluster) runHook(app string, ref ObjectRef, doc map[string]any) string {
	policies := deletePolicies(doc)
	if _, left := c.objects[ref]; left && !policies[beforeHookCreation] {
		return c.hookFailure(ref)
	}
	c.objects[ref] = doc
	c.steps[app] = append(c.steps[app], "run "+ref.String())
	failure := c.hookFailure(ref)
	if (failure == "" && policies[hookSucceeded]) || (failure != "" && policies[hookFailed]) {
		delete(c.objects, ref)
	}
	return failure
}

func (c *Cluster) hookFailure(ref ObjectRef) string {
	if c.failing[ref] {
		return "the hook " + ref.String() + " failed"
	}
	return ""
}

// FailHook makes the hook ref fail at each run, which ends the sync it runs in.
func (c *Cluster) FailHook(ref ObjectRef) { c.failing[ref] = true }

// Steps is what Argo CD's last sync of Application app did, in order: "apply <object>" for each object it applied and
// "run <hook>" for each hook it ran, each named as ObjectRef.String names it.
func (c *Cluster) Steps(app string) []string { return slices.Clone(c.steps[app]) }

// resourcesFinalizer on an Application has Argo CD delete what it applied before the Application itself goes.
const resourcesFinalizer = "resources-finalizer.argocd.argoproj.io"

// delete takes ref out of the cluster, and once it is an Application, its list of what it applied, with each object on
// that list when the Application carries Argo CD's resources finalizer.
func (c *Cluster) delete(ref ObjectRef) {
	obj := c.objects[ref]
	delete(c.objects, ref)
	if ref.Kind != "Application" || ref.Group != "argoproj.io" {
		return
	}
	applied := c.applied[ref.Name]
	delete(c.applied, ref.Name)
	delete(c.unread, ref.Name)
	delete(c.failed, ref.Name)
	delete(c.steps, ref.Name)
	metadata, _ := obj["metadata"].(map[string]any)
	finalizers, _ := metadata["finalizers"].([]any)
	if !slices.Contains(finalizers, any(resourcesFinalizer)) {
		return
	}
	for owned := range applied {
		c.delete(owned)
	}
}

// directory is every document of the YAML files under path, file by file in name order.
func (c *Cluster) directory(path string) []map[string]any {
	var docs []map[string]any
	for _, file := range c.Files() {
		if strings.HasPrefix(file, path+"/") && strings.HasSuffix(file, ".yaml") {
			docs = append(docs, c.parsed(c.repository[file])...)
		}
	}
	return docs
}

// hookAnnotation marks a document Argo CD runs during a sync as a hook, which is no object the Application applies.
const hookAnnotation = "argocd.argoproj.io/hook"

// IsHook is whether Argo CD runs doc during a sync as a hook rather than applying it.
func IsHook(doc map[string]any) bool {
	metadata, _ := doc["metadata"].(map[string]any)
	annotations, _ := metadata["annotations"].(map[string]any)
	_, hook := annotations[hookAnnotation]
	return hook
}

// parsedFiles keeps each file's documents by its digest, since a component set runs to megabytes of YAML and a test
// syncs it many times. No caller changes a document it is given.
var parsedFiles sync.Map

func (c *Cluster) parsed(data []byte) []map[string]any {
	key := sha256.Sum256(data)
	if docs, ok := parsedFiles.Load(key); ok {
		return docs.([]map[string]any)
	}
	docs := Documents(c.t, data)
	parsedFiles.Store(key, docs)
	return docs
}

// Report is a node report body holding Argo CD's Applications as report/scripts/report.sh reads them, each object
// Synced while the API serves it as the Application last applied it, each Application whose last sync a hook failed with
// that sync's phase Failed, and each unread Application at sync "Unknown" with no sync run and nothing listed.
func (c *Cluster) Report() []byte {
	type resource struct {
		Group     string  `json:"group"`
		Kind      string  `json:"kind"`
		Namespace *string `json:"namespace"`
		Name      string  `json:"name"`
		Sync      string  `json:"sync"`
	}
	type application struct {
		Name      string         `json:"name"`
		Health    string         `json:"health"`
		Sync      string         `json:"sync"`
		Operation map[string]any `json:"operation"`
		Resources []resource     `json:"resources"`
	}
	names := slices.Collect(maps.Keys(c.applied))
	for name := range c.unread {
		if _, applied := c.applied[name]; !applied {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	var apps []application
	for _, name := range names {
		if c.unread[name] {
			apps = append(apps, application{Name: name, Health: "Healthy", Sync: "Unknown", Resources: []resource{}})
			continue
		}
		operation := map[string]any{"phase": "Succeeded", "message": nil}
		if failure, failed := c.failed[name]; failed {
			operation = map[string]any{"phase": "Failed", "message": failure}
		}
		app := application{Name: name, Health: "Healthy", Sync: "Synced", Operation: operation, Resources: []resource{}}
		for _, ref := range sortedRefs(c.applied[name]) {
			r := resource{Group: ref.Group, Kind: ref.Kind, Name: ref.Name, Sync: "Synced"}
			if ref.Namespace != "" {
				r.Namespace = &ref.Namespace
			}
			if !reflect.DeepEqual(c.objects[ref], c.applied[name][ref]) {
				r.Sync, app.Sync = "OutOfSync", "OutOfSync"
			}
			app.Resources = append(app.Resources, r)
		}
		apps = append(apps, app)
	}
	body, err := json.Marshal(map[string]any{"argocd": map[string]any{"applications": apps}})
	require.NoError(c.t, err)
	return body
}
