package report

import (
	"bytes"
	"crypto/sha256"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.yaml.in/yaml/v4"

	"github.com/mitstack-eu/talos-cluster-kit/internal/tmpl"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
)

// AskFile is the file under the cluster repository's cluster/ that holds the newest Ask, which each later one replaces.
const AskFile = "cluster/node-report-request.yaml"

const (
	askAnnotation = "mitstack.dev/asked"
	// A pod lost with its node, or a watch the API server cut, must not cost the step its report.
	askRetries = 3
	// Each asked report script exits with this once the report itself ran, and with another status when only its wait failed.
	askedReportRan = 1
	// A Job that waits on a gateway reads Progressing for as long, which must not keep the cluster's Application from Healthy.
	ignoreHealthAnnotation = "argocd.argoproj.io/ignore-healthcheck"
	probeCronJob           = "mitstack-mesh-probe"
	// ReportCronJob is the node report's CronJob in components.SnapshotNamespace.
	ReportCronJob = "mitstack-node-report"
)

var (
	//go:embed asked.yaml
	askedTemplate string
	//go:embed scripts/asked-probe.sh
	askedProbeScript string
	//go:embed scripts/asked-report.sh
	askedReportScript string
	//go:embed scripts/asked-release.sh
	askedReleaseScript string

	askedManifests = tmpl.Must("the ask for a node report", askedTemplate)

	neverAgainOnceReported = map[string]any{"rules": []any{map[string]any{"action": "FailJob",
		"onExitCodes": map[string]any{"operator": "In", "values": []int{askedReportRan}}}}}
)

// Window is from when a step waits on a report, and until when it does.
type Window struct {
	From  time.Time `json:"from"`
	Until time.Time `json:"until"`
}

// ReleaseLimit is how long a cluster watches for Argo CD to apply a release before only the scheduled reports tell.
const ReleaseLimit = time.Hour

// ReleaseWait is a release's wait on Argo CD: Markers is the marker ConfigMap each Application lists once it applied
// the release.
type ReleaseWait struct {
	Window
	Markers map[string]string `json:"markers"`
}

// Ask is each node report a cluster's steps wait on: one made after At, one once the gateway at each address serves,
// and one once Argo CD applied Release.
type Ask struct {
	At       time.Time         `json:"at"`
	Gateways map[string]Window `json:"gateways,omitempty"`
	Release  *ReleaseWait      `json:"release,omitempty"`
}

// ReadAsk reads back the ask Manifests rendered into file.
func ReadAsk(file []byte) (Ask, error) {
	docs, err := decodeAll[struct {
		Metadata struct{ Annotations map[string]string }
	}](file)
	if err != nil {
		return Ask{}, fmt.Errorf("reading %s: %w", AskFile, err)
	}
	for _, doc := range docs {
		if asked, ok := doc.Metadata.Annotations[askAnnotation]; ok {
			var ask Ask
			if err := json.Unmarshal([]byte(asked), &ask); err != nil {
				return Ask{}, fmt.Errorf("reading the ask %s holds: %w", AskFile, err)
			}
			return ask, nil
		}
	}
	return Ask{}, fmt.Errorf("%s holds no ask", AskFile)
}

// Beside is a with what held still waits on at now, so replacing held's file ends no wait of another step.
func (a Ask) Beside(held Ask, now time.Time) Ask {
	joined := Ask{At: a.At, Gateways: map[string]Window{}, Release: a.Release}
	if held.At.After(a.At) && now.Before(held.At.Add(Interval)) {
		joined.At = held.At
	}
	if joined.Release == nil && held.Release != nil && now.Before(held.Release.Until) {
		joined.Release = held.Release
	}
	for address, window := range held.Gateways {
		if now.Before(window.Until) {
			joined.Gateways[address] = window
		}
	}
	maps.Copy(joined.Gateways, a.Gateways)
	return joined
}

// askWait is one report a waits on: the mark the probe leaves for it, and the gateway the probe first waits for, or the
// markers a release's Applications list, which no probe tells.
type askWait struct {
	name, key, value, gateway string
	markers                   map[string]string
	window                    Window
}

func (a Ask) waits() []askWait {
	var waits []askWait
	if !a.At.IsZero() {
		// Past one interval a scheduled report was made after At too.
		waits = append(waits, askWait{name: "asked", key: "asked", value: a.At.UTC().Format(time.RFC3339), window: Window{From: a.At, Until: a.At.Add(Interval)}})
	}
	for _, address := range slices.Sorted(maps.Keys(a.Gateways)) {
		window := a.Gateways[address]
		waits = append(waits, askWait{name: "serving", key: "served-" + strings.ReplaceAll(address, ".", "-"),
			value: strconv.FormatInt(window.Until.Unix(), 10), gateway: address, window: window})
	}
	if a.Release != nil {
		waits = append(waits, askWait{name: "release", markers: a.Release.Markers, window: a.Release.Window})
	}
	return waits
}

// Manifests renders the Jobs that answer a, and the rights they need, from the CronJobs of component, a node report's
// manifest, and nothing, without an error, from a component that lacks either.
func (a Ask) Manifests(component []byte) ([]byte, error) {
	cronJobs, err := decodeAll[cronJobManifest](component)
	if err != nil {
		return nil, fmt.Errorf("reading the node report's CronJobs: %w", err)
	}
	named := func(name string) int {
		return slices.IndexFunc(cronJobs, func(c cronJobManifest) bool { return c.Kind == "CronJob" && c.Metadata.Name == name })
	}
	probe, report := named(probeCronJob), named(ReportCronJob)
	if probe < 0 || report < 0 {
		return nil, nil
	}
	asked, err := json.Marshal(a)
	if err != nil {
		return nil, err
	}
	rendered, err := tmpl.Execute(askedManifests, map[string]any{"Namespace": outsideProbeNamespace, "ConfigMap": outsideProbeConfigMap,
		"ReportNamespace": nodeconfig.TalosAPINamespace, "Annotation": askAnnotation, "Ask": string(asked), "Release": a.Release != nil,
		"ArgoCD": rollout.ArgoCDNamespace})
	if err != nil {
		return nil, err
	}
	docs := [][]byte{withoutComments(rendered)}
	type half struct {
		cronJob  cronJobManifest
		script   string
		failures any
	}
	for _, wait := range a.waits() {
		halves := []half{{cronJobs[probe], askedProbeScript, nil}, {cronJobs[report], askedReportScript, neverAgainOnceReported}}
		if wait.markers != nil {
			halves = []half{{cronJobs[report], askedReleaseScript, neverAgainOnceReported}}
		}
		for _, half := range halves {
			job, err := half.cronJob.askedJob(wait, half.script, half.failures)
			if err != nil {
				return nil, err
			}
			docs = append(docs, job)
		}
	}
	return bytes.Join(docs, []byte("---\n")), nil
}

type cronJobManifest struct {
	Kind     string
	Metadata struct{ Name, Namespace string }
	Spec     struct {
		JobTemplate struct {
			Metadata struct{ Labels map[string]string }
			Spec     jobSpec
		} `yaml:"jobTemplate"`
	}
}

type jobSpec struct {
	BackoffLimit          int            `yaml:"backoffLimit"`
	ActiveDeadlineSeconds int            `yaml:"activeDeadlineSeconds"`
	TTL                   *int           `yaml:"ttlSecondsAfterFinished,omitempty"`
	FailurePolicy         any            `yaml:"podFailurePolicy,omitempty"`
	Rest                  map[string]any `yaml:",inline"`
	Template              struct {
		Metadata map[string]any `yaml:"metadata"`
		Spec     struct {
			Containers []jobContainer `yaml:"containers"`
			Rest       map[string]any `yaml:",inline"`
		} `yaml:"spec"`
	} `yaml:"template"`
}

type jobContainer struct {
	Command []string       `yaml:"command"`
	Env     []any          `yaml:"env"`
	Rest    map[string]any `yaml:",inline"`
}

type jobManifest struct {
	APIVersion string      `yaml:"apiVersion"`
	Kind       string      `yaml:"kind"`
	Metadata   jobMetadata `yaml:"metadata"`
	Spec       jobSpec     `yaml:"spec"`
}

type jobMetadata struct {
	Name        string            `yaml:"name"`
	Namespace   string            `yaml:"namespace"`
	Labels      map[string]string `yaml:"labels,omitempty"`
	Annotations map[string]string `yaml:"annotations"`
}

// askedJob names its Job with a digest of all it holds, so an unchanged Job is neither pruned nor run again and Argo CD
// never has to change one, which Kubernetes refuses.
func (c cronJobManifest) askedJob(wait askWait, script string, failures any) ([]byte, error) {
	spec := c.Spec.JobTemplate.Spec
	if len(spec.Template.Spec.Containers) == 0 {
		return nil, fmt.Errorf("the CronJob %s runs no container", c.Metadata.Name)
	}
	// A TTL would delete the finished Job, and Argo CD would create it again from the file that still names it.
	spec.TTL = nil
	spec.BackoffLimit, spec.FailurePolicy = askRetries, failures
	spec.ActiveDeadlineSeconds += int(wait.window.Until.Sub(wait.window.From).Seconds())
	spec.Template.Spec.Containers = slices.Clone(spec.Template.Spec.Containers)
	container := &spec.Template.Spec.Containers[0]
	container.Command = slices.Concat([]string{"bash", "-c", script, c.Metadata.Name + "-asked"}, container.Command)
	env, err := wait.env()
	if err != nil {
		return nil, err
	}
	container.Env = slices.Concat(container.Env, env)
	job := jobManifest{APIVersion: "batch/v1", Kind: "Job", Spec: spec, Metadata: jobMetadata{
		Name: c.Metadata.Name + "-" + wait.name, Namespace: c.Metadata.Namespace,
		Labels: c.Spec.JobTemplate.Metadata.Labels, Annotations: map[string]string{ignoreHealthAnnotation: "true"},
	}}
	unnamed, err := yaml.Marshal(job)
	if err != nil {
		return nil, fmt.Errorf("encoding the Job %s: %w", job.Metadata.Name, err)
	}
	job.Metadata.Name += fmt.Sprintf("-%x", sha256.Sum256(unnamed))[:9]
	return yaml.Marshal(job)
}

func (w askWait) env() ([]any, error) {
	until := map[string]string{"name": "ASK_UNTIL", "value": strconv.FormatInt(w.window.Until.Unix(), 10)}
	if w.markers != nil {
		markers, err := json.Marshal(w.markers)
		return []any{map[string]string{"name": "ASK_APPLICATIONS", "value": string(markers)}, until}, err
	}
	env := []any{map[string]string{"name": "ASK_KEY", "value": w.key}, map[string]string{"name": "ASK_VALUE", "value": w.value}, until}
	if w.gateway != "" {
		env = append(env, map[string]string{"name": "ASK_GATEWAY", "value": w.gateway})
	}
	return env, nil
}

func decodeAll[T any](stream []byte) ([]T, error) {
	var docs []T
	for decoder := yaml.NewDecoder(bytes.NewReader(stream)); ; {
		var doc T
		err := decoder.Decode(&doc)
		if errors.Is(err, io.EOF) {
			return docs, nil
		}
		if err != nil {
			return nil, err
		}
		docs = append(docs, doc)
	}
}
