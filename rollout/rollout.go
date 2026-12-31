// Package rollout gives a running cluster a release's component set through its cluster repository, where one Argo CD
// Application per component applies, changes and prunes it, and reads each one back from the cluster's node report.
package rollout

import (
	"bytes"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"sync"

	"go.yaml.in/yaml/v4"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/internal/check"
	"github.com/mitstack-eu/talos-cluster-kit/internal/tmpl"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/openbaoinit"
)

const (
	// ApplicationPrefix starts the name of each component's Application and of the file under cluster/ that holds it.
	ApplicationPrefix = "component-"
	// ClusterApplication is the cluster's own Application, which applies what its cluster repository holds.
	ClusterApplication = "cluster"
	// CredentialsApplication applies the credential of each app's repository.
	CredentialsApplication = "repository-credentials"
	// ComponentsDir holds one directory per component, which its Application applies.
	ComponentsDir = "components"
	manifestFile  = "manifest.yaml"
	clusterDir    = "cluster"
	// ArgoCDNamespace holds Argo CD, each component's marker and each component's handover Job.
	ArgoCDNamespace = "argocd"
	markerDigestLen = 12
	synced          = "Synced"
	healthy         = "Healthy"
)

// LegacyFiles apply the hosting policies apart from the carriage, which takes them out so that one Application alone
// applies each policy.
var LegacyFiles = []string{"cluster/mitstack-hosting.yaml", "hosting/policies.yaml"}

//go:embed application.yaml
var applicationTemplate string

var application = tmpl.Must("a component's Application", applicationTemplate)

// Release is the component set a kit release carries to a running cluster.
type Release struct {
	Components []components.Manifest
	// ToolsImage is the tools image the kit release published, by digest, which each component's handover Job runs.
	ToolsImage string
	// RepoURL is the address each component's Application reads the cluster repository at, which is the cluster's own
	// Application's address because the cluster holds a repository credential for that address alone.
	RepoURL string
}

// RunsOpenBao is whether the release carries OpenBao, whose members the cluster's node report and the gate after each
// zone then read.
func (r Release) RunsOpenBao() bool {
	return slices.ContainsFunc(r.Components, func(m components.Manifest) bool { return m.Name == components.OpenBaoName })
}

// File is one file of the release at its path in the cluster repository.
type File struct {
	Path  string
	Bytes []byte
}

// carried is one component as the repository holds it: the documents it carries, the Job that hands them over from
// Talos, for OpenBao the Job that moves its members once the sync is done, then the ConfigMap named for the digest of
// all of them, since Argo CD's list of what it applied names objects and no revision. The handover Job and the
// ConfigMap sync in the wave of the last object, and the sync succeeds only once each Job did.
type carried struct {
	name, app string
	bytes     []byte
	// objects are what Argo CD lists once it applied the file: each carried document but a hook, and the marker.
	objects []object
	live    []components.LiveField
}

// ComponentFile is the path the cluster repository holds the component named name at.
func ComponentFile(name string) string { return carried{name: name}.file() }

func (c carried) dir() string  { return ComponentsDir + "/" + c.name }
func (c carried) file() string { return c.dir() + "/" + manifestFile }

func (c carried) applicationFile() string { return clusterDir + "/" + c.app + ".yaml" }

// Files are what a block commits to the cluster repository: each component's manifest, then the Applications that
// apply them from r.RepoURL, so Argo CD never syncs an Application whose directory is empty.
func (r Release) Files(repository string) ([]File, error) {
	if err := openbaoinit.CheckRepository(repository); err != nil {
		return nil, fmt.Errorf("the component rollout: %w", err)
	}
	if r.RepoURL == "" {
		return nil, errors.New("the component rollout: the release names no address for Argo CD to read the cluster repository at")
	}
	set, err := r.carried()
	if err != nil {
		return nil, err
	}
	files := make([]File, 0, 2*len(set))
	for _, c := range set {
		files = append(files, File{Path: c.file(), Bytes: c.bytes})
	}
	for _, c := range set {
		app, err := tmpl.Execute(application, map[string]any{
			"Name": c.app, "RepoURL": r.RepoURL, "Path": c.dir(), "LiveFields": c.live,
		})
		if err != nil {
			return nil, err
		}
		files = append(files, File{Path: c.applicationFile(), Bytes: app})
	}
	return files, nil
}

// Markers is the marker ConfigMap each Application of the release lists once Argo CD applied it, by the Application's
// name.
func (r Release) Markers() (map[string]string, error) {
	set, err := r.carried()
	if err != nil {
		return nil, err
	}
	markers := map[string]string{}
	for _, c := range set {
		markers[c.app] = c.objects[len(c.objects)-1].Name
	}
	return markers, nil
}

// Retired is each path of held that the carriage committed for an earlier release and this one does not state, so the
// commit that lands this release takes it out; no other file of the repository is ever named.
func (r Release) Retired(held []string) ([]string, error) {
	set, err := r.carried()
	if err != nil {
		return nil, err
	}
	var stated []string
	for _, c := range set {
		stated = append(stated, c.file(), c.applicationFile())
	}
	var retired []string
	for _, p := range held {
		if ownedByCarriage(p) && !slices.Contains(stated, p) {
			retired = append(retired, p)
		}
	}
	return retired, nil
}

// ownedByCarriage is whether p is a path the carriage writes for some component, or one of LegacyFiles, so a file an app
// keeps beside them is never taken out.
func ownedByCarriage(p string) bool {
	if slices.Contains(LegacyFiles, p) {
		return true
	}
	if name, ok := strings.CutPrefix(p, ComponentsDir+"/"); ok {
		name, ok = strings.CutSuffix(name, "/"+manifestFile)
		return ok && check.DNS1123Label(ApplicationPrefix+name) == nil
	}
	app, inCluster := strings.CutPrefix(p, clusterDir+"/")
	app, isYAML := strings.CutSuffix(app, ".yaml")
	return inCluster && isYAML && strings.HasPrefix(app, ApplicationPrefix) && check.DNS1123Label(app) == nil
}

// carriedCache keeps each component as the repository holds it, by its digest, its hooks and the tools image, since
// splitting the set's documents decodes every one of them and a block reads the set on every call.
var carriedCache sync.Map

func (r Release) carried() ([]carried, error) {
	if err := check.DigestRef(r.ToolsImage); err != nil {
		return nil, fmt.Errorf("the release's tools image, which each handover Job runs: %w", err)
	}
	var set []carried
	for _, m := range r.Components {
		c, err := r.carry(m)
		if err != nil {
			return nil, err
		}
		for _, f := range m.LiveFields {
			if err := checkLiveField(f); err != nil {
				return nil, fmt.Errorf("the component %s's live field %s %s/%s %q: %w", m.Name, f.Kind, f.Namespace, f.Name, f.JSONPointer, err)
			}
		}
		c.live = m.LiveFields
		if len(c.objects) > 0 {
			set = append(set, c)
		}
	}
	return set, nil
}

var (
	kindRe  = regexp.MustCompile(`^[A-Z][A-Za-z0-9]*$`)
	groupRe = regexp.MustCompile(`^([a-z0-9]([a-z0-9-]*[a-z0-9])?(\.[a-z0-9]([a-z0-9-]*[a-z0-9])?)*)?$`)
	// pointerRe is a JSON pointer to a field below an object's top, which Argo CD's ignoreDifferences takes.
	pointerRe = regexp.MustCompile(`^(/[^/\x00-\x1f]+)+$`)
)

// checkLiveField fails unless f names one object and a field of it that an Application can leave as the cluster holds it.
func checkLiveField(f components.LiveField) error {
	if !kindRe.MatchString(f.Kind) {
		return fmt.Errorf("%q is no kind", f.Kind)
	}
	if !groupRe.MatchString(f.Group) {
		return fmt.Errorf("%q is no API group", f.Group)
	}
	if err := check.DNS1123Label(f.Name); err != nil {
		return err
	}
	if f.Namespace != "" {
		if err := check.DNS1123Label(f.Namespace); err != nil {
			return err
		}
	}
	if !pointerRe.MatchString(f.JSONPointer) {
		return fmt.Errorf("%q points to no field below the object's top", f.JSONPointer)
	}
	return nil
}

// carry is m as the repository holds it, with no object when each of its documents stays with the build, or an error
// naming a Job or hook of m that neither the repository nor the build can hold.
func (r Release) carry(m components.Manifest) (carried, error) {
	c := carried{name: m.Name, app: ApplicationPrefix + m.Name}
	if err := check.DNS1123Label(c.handoverJob().Name); err != nil {
		return carried{}, fmt.Errorf("the component %s cannot name an Application and its handover Job: %w", m.Name, err)
	}
	key := m.Name + "\x00" + m.SHA256() + "\x00" + r.ToolsImage + "\x00" + string(m.Hooks)
	if kept, ok := carriedCache.Load(key); ok {
		return kept.(carried), nil
	}
	docs, heads, err := keepCarried(m)
	if err != nil {
		return carried{}, err
	}
	switch {
	case len(heads) == 0 && len(docs) > 0:
		// Hooks alone hold no field Talos applied, so no handover Job runs.
		c = c.withMarker(docs, nil, 0)
	case len(heads) > 0:
		wave := lastWave(heads)
		job, err := c.renderHandover(heads, wave, r.ToolsImage)
		if err != nil {
			return carried{}, err
		}
		if m.Name == components.OpenBaoName {
			moves, err := renderOpenBaoRollout(heads, r.ToolsImage)
			if err != nil {
				return carried{}, err
			}
			job = append(job, moves...)
		}
		c = c.withMarker(append(docs, job...), heads, wave)
	}
	carriedCache.Store(key, c)
	return c, nil
}

// markerFormat takes the marker's name, its namespace and its wave.
const markerFormat = "# Argo CD lists this ConfigMap once it compared the documents above, whose digest it is named for.\n" +
	"apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: %s\n  namespace: %s\n  annotations:\n    " + syncWaveAnnotation + ": \"%d\"\n"

// withMarker closes stated, the component's documents and its Jobs, with the marker named for their digest, which
// Argo CD applies in wave.
func (c carried) withMarker(stated []byte, heads []documentHead, wave int) carried {
	stated = append(stated, "---\n"...)
	sum := sha256.Sum256(stated)
	marker := object{Kind: "ConfigMap", Namespace: ArgoCDNamespace, Name: c.app + "-" + hex.EncodeToString(sum[:])[:markerDigestLen]}
	c.bytes = fmt.Appendf(stated, markerFormat, marker.Name, marker.Namespace, wave)
	for _, head := range heads {
		c.objects = append(c.objects, head.object())
	}
	c.objects = append(c.objects, marker)
	return c
}

// keepCarried keeps a hook the kit renders to run at every sync without a head, since Argo CD lists no hook among the
// objects it applied, and refuses any other Job or hook, which no sync would then ever run on a running cluster.
func keepCarried(m components.Manifest) ([]byte, []documentHead, error) {
	var out bytes.Buffer
	var heads []documentHead
	for _, doc := range append(SplitDocuments(m.Bytes), SplitDocuments(m.Hooks)...) {
		var head documentHead
		if err := yaml.Unmarshal(doc, &head); err != nil {
			return nil, nil, fmt.Errorf("the component %s: %w", m.Name, err)
		}
		switch {
		case head.Kind == "" || head.staysWithBuild():
			continue
		case head.kitHookForEverySync():
		case head.isHook() || head.isJob():
			return nil, nil, fmt.Errorf("the component %s renders %s, which the cluster repository carries only as an "+
				"Argo CD hook, annotated %s, labelled %s=%s and with %s in its %s, and which no stated reason leaves with the build",
				m.Name, head.object(), hookAnnotation, renderedByLabel, renderedByKit, beforeHookCreation, hookDeletePolicyAnnotation)
		default:
			heads = append(heads, head)
		}
		out.Write(doc)
		if !bytes.HasSuffix(doc, []byte("\n")) {
			out.WriteByte('\n')
		}
		out.WriteString("---\n")
	}
	return out.Bytes(), heads, nil
}

type documentHead struct {
	APIVersion string `yaml:"apiVersion"`
	Kind       string `yaml:"kind"`
	Metadata   struct {
		Name        string            `yaml:"name"`
		Namespace   string            `yaml:"namespace"`
		Labels      map[string]string `yaml:"labels"`
		Annotations map[string]string `yaml:"annotations"`
	} `yaml:"metadata"`
	Data       map[string]any `yaml:"data"`
	StringData map[string]any `yaml:"stringData"`
}

const (
	helmHookAnnotation         = "helm.sh/hook"
	hookAnnotation             = "argocd.argoproj.io/hook"
	hookDeletePolicyAnnotation = "argocd.argoproj.io/hook-delete-policy"
	// beforeHookCreation is the delete policy under which Argo CD deletes a hook's last run before it creates the next.
	beforeHookCreation = "BeforeHookCreation"
	renderedByLabel    = "mitstack.dev/rendered-by"
	renderedByKit      = "talos-cluster-kit"
)

// stays names every kind of document the cluster repository never holds, which the build applies inline instead, each
// for the reason its comment gives.
var stays = map[string]func(documentHead) bool{
	// A Secret holding data carries a key the repository must never hold.
	"a Secret holding data": func(h documentHead) bool {
		return h.Kind == "Secret" && len(h.Data)+len(h.StringData) > 0
	},
	// Helm runs a Helm hook once, at an install or an upgrade, where Argo CD would run it again at every sync.
	"a Helm hook": func(h documentHead) bool {
		_, ok := h.Metadata.Annotations[helmHookAnnotation]
		return ok
	},
	// The enrolment Job spends the cluster's one-time enrolment token, which only the build holds.
	"the enrolment Job": func(h documentHead) bool {
		return h.isJob() && h.Metadata.Namespace == nodeconfig.TalosAPINamespace && h.Metadata.Name == components.EnrolmentJob
	},
}

// object is the document as Argo CD lists it.
func (h documentHead) object() object {
	group, _, versioned := strings.Cut(h.APIVersion, "/")
	if !versioned {
		group = ""
	}
	return object{Group: group, Kind: h.Kind, Namespace: h.Metadata.Namespace, Name: h.Metadata.Name}
}

func (h documentHead) staysWithBuild() bool {
	for _, matches := range stays {
		if matches(h) {
			return true
		}
	}
	return false
}

func (h documentHead) isJob() bool {
	return h.Kind == "Job" && strings.HasPrefix(h.APIVersion, "batch/")
}

func (h documentHead) isHook() bool {
	_, ok := h.Metadata.Annotations[hookAnnotation]
	return ok
}

// kitHookForEverySync is whether h is an Argo CD hook the kit renders whose delete policy names BeforeHookCreation, so
// each sync runs it afresh.
func (h documentHead) kitHookForEverySync() bool {
	if !h.isHook() || h.Metadata.Labels[renderedByLabel] != renderedByKit {
		return false
	}
	for _, policy := range strings.Split(h.Metadata.Annotations[hookDeletePolicyAnnotation], ",") {
		if strings.TrimSpace(policy) == beforeHookCreation {
			return true
		}
	}
	return false
}

// SplitDocuments cuts a YAML stream at each line that is only a document marker, which a block scalar cannot hold at
// the start of a line.
func SplitDocuments(stream []byte) [][]byte {
	var docs [][]byte
	var current []byte
	for line := range bytes.Lines(stream) {
		if marker := bytes.TrimRight(line, " \t\r\n"); bytes.Equal(marker, []byte("---")) {
			docs, current = appendDocument(docs, current), nil
			continue
		}
		current = append(current, line...)
	}
	return appendDocument(docs, current)
}

func appendDocument(docs [][]byte, doc []byte) [][]byte {
	if len(bytes.TrimSpace(doc)) == 0 {
		return docs
	}
	return append(docs, doc)
}

// Reading is what a node report reads back of a release.
type Reading struct {
	// Applied names each object read back, as its kind and its namespace/name.
	Applied []string
	// Problem says why the report does not read the release back, and is empty when it does.
	Problem string
}

type object struct {
	Group     string `json:"group"`
	Kind      string `json:"kind"`
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
}

func (o object) String() string {
	if o.Namespace == "" {
		return o.Kind + " " + o.Name
	}
	return o.Kind + " " + o.Namespace + "/" + o.Name
}

type listedObject struct {
	object
	Sync string `json:"sync"`
}

type reportedApplication struct {
	Name, Sync, Health string
	// Operation is Argo CD's last sync of the Application, and nil when the report carries none.
	Operation *lastSync
	// Resources is nil when the platform holds no list for this Application, as for one past 256 KiB or not yet joined.
	Resources *[]listedObject
}

// lastSync is the outcome of Argo CD's last sync of an Application, which succeeds only once the handover Job did.
type lastSync struct {
	Phase   string
	Message *string
}

const syncSucceeded = "Succeeded"

// problem says why the sync does not stand for the release, and is empty when it succeeded.
func (s *lastSync) problem(app string) string {
	switch {
	case s == nil:
		return "it carries no outcome of Argo CD's last sync of " + app
	case s.Phase == syncSucceeded:
		return ""
	case s.Message == nil:
		return fmt.Sprintf("Argo CD's last sync of %s reads %q", app, s.Phase)
	}
	return fmt.Sprintf("Argo CD's last sync of %s reads %q: %s", app, s.Phase, *s.Message)
}

// ReadBack reads the release back from a node report: each component's Application reads Synced and Healthy, Argo CD's
// last sync of it succeeded, so its handover Job did, and it lists exactly the objects the release states for it, each
// Synced, so an object the release changed or dropped stands as stated.
func (r Release) ReadBack(report []byte) (Reading, error) {
	set, err := r.carried()
	if err != nil {
		return Reading{}, err
	}
	var body struct {
		ArgoCD struct {
			Applications []reportedApplication `json:"applications"`
		} `json:"argocd"`
	}
	if json.Unmarshal(report, &body) != nil {
		return problem("the newest node report is not a node report's JSON"), nil
	}
	var applied, problems []string
	for _, c := range set {
		objects, missing := c.readApplication(body.ArgoCD.Applications)
		applied, problems = append(applied, objects...), append(problems, missing...)
	}
	if len(problems) > 0 {
		return problem("the newest node report does not read the release back: %s", strings.Join(problems, "; ")), nil
	}
	slices.Sort(applied)
	return Reading{Applied: applied}, nil
}

func problem(format string, args ...any) Reading {
	return Reading{Problem: fmt.Sprintf(format, args...)}
}

// readApplication is each object the report reads back of the component's Application, or why it does not.
func (c carried) readApplication(apps []reportedApplication) (applied, problems []string) {
	i := slices.IndexFunc(apps, func(a reportedApplication) bool { return a.Name == c.app })
	switch {
	case i < 0:
		return nil, []string{"it lists no Argo CD Application " + c.app}
	case apps[i].Resources == nil:
		return nil, []string{"it carries no list of the objects Argo CD's Application " + c.app + " applied"}
	case apps[i].Sync != synced || apps[i].Health != healthy:
		return nil, []string{fmt.Sprintf("Argo CD's Application %s reads sync %q and health %q", c.app, apps[i].Sync, apps[i].Health)}
	}
	if unsettled := apps[i].Operation.problem(c.app); unsettled != "" {
		return nil, []string{unsettled}
	}
	for _, l := range *apps[i].Resources {
		switch {
		case !slices.Contains(c.objects, l.object):
			problems = append(problems, fmt.Sprintf("%s lists %s, which the release does not state", c.app, l.object))
		case l.Sync != synced:
			problems = append(problems, fmt.Sprintf("%s lists %s %s", c.app, l.object, l.Sync))
		default:
			applied = append(applied, l.String())
		}
	}
	for _, o := range c.objects {
		if !slices.ContainsFunc(*apps[i].Resources, func(l listedObject) bool { return l.object == o }) {
			problems = append(problems, fmt.Sprintf("%s does not list %s", c.app, o))
		}
	}
	return applied, problems
}
