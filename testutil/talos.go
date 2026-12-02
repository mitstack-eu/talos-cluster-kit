package testutil

import (
	"bufio"
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
)

var applyPlaceRe = regexp.MustCompile(`^[0-9]+-`)

// ManifestName is the manifest a machine configuration names configurationName, without its place in the apply order.
func ManifestName(configurationName string) string {
	return applyPlaceRe.ReplaceAllString(configurationName, "")
}

// AppliedObject is one object of a manifest, Manifest being the manifest's name in the machine configuration.
type AppliedObject struct {
	Manifest string
	Doc      map[string]any
}

func (o AppliedObject) groupVersion() (string, string) {
	apiVersion, _ := o.Doc["apiVersion"].(string)
	group, version, found := strings.Cut(apiVersion, "/")
	if !found {
		return "", apiVersion
	}
	return group, version
}

func (o AppliedObject) kind() string { return fmt.Sprint(o.Doc["kind"]) }

func (o AppliedObject) meta(field string) string {
	value, _ := o.Doc["metadata"].(map[string]any)[field].(string)
	return value
}

func (o AppliedObject) String() string {
	name := o.meta("name")
	if ns := o.meta("namespace"); ns != "" {
		name = ns + "/" + name
	}
	return fmt.Sprintf("%s %s in %s", o.kind(), name, o.Manifest)
}

func (o AppliedObject) isNamespace() bool {
	_, version := o.groupVersion()
	return o.kind() == "Namespace" && version == "v1"
}

func (o AppliedObject) isCRD() bool {
	group, _ := o.groupVersion()
	return o.kind() == "CustomResourceDefinition" && group == "apiextensions.k8s.io"
}

// TalosOrder orders the objects of manifests, keyed by configuration name, as Talos v1.14.4's ManifestApplyController does.
func TalosOrder(t *testing.T, manifests map[string][]byte) []AppliedObject {
	t.Helper()
	var objects []AppliedObject
	for _, name := range slices.SortedFunc(maps.Keys(manifests), func(a, b string) int { return cmp.Compare("99-"+a, "99-"+b) }) {
		for _, doc := range Documents(t, manifests[name]) {
			items, isList := doc["items"].([]any)
			if !isList {
				objects = append(objects, AppliedObject{Manifest: name, Doc: doc})
			}
			for _, item := range items {
				objects = append(objects, AppliedObject{Manifest: name, Doc: item.(map[string]any)})
			}
		}
	}
	sort.SliceStable(objects, func(i, j int) bool {
		l, r := objects[i], objects[j]
		switch {
		case l.isNamespace():
			return !r.isNamespace() || l.meta("name") < r.meta("name")
		case r.isNamespace():
			return false
		case l.isCRD():
			return !r.isCRD() || l.meta("name") < r.meta("name")
		default:
			return false
		}
	})
	return objects
}

// TalosObjects are the objects Talos v1.14.4's SetYAML decodes from manifest, after it trims each document of the
// whitespace around it, and untrimmed, the objects the same loop decodes with that trim left out.
func TalosObjects(t *testing.T, manifest []byte) (trimmed, untrimmed []map[string]any) {
	t.Helper()
	return setYAML(t, manifest, bytes.TrimSpace), setYAML(t, manifest, func(doc []byte) []byte { return doc })
}

// setYAML is the decoding loop of Talos v1.14.4's SetYAML, with prepare in place of its trim.
func setYAML(t *testing.T, manifest []byte, prepare func([]byte) []byte) []map[string]any {
	t.Helper()
	reader := k8syaml.NewYAMLReader(bufio.NewReader(bytes.NewReader(manifest)))
	var objects []map[string]any
	for {
		doc, err := reader.Read()
		if errors.Is(err, io.EOF) {
			return objects
		}
		require.NoError(t, err)
		if doc = prepare(doc); len(doc) == 0 {
			continue
		}
		data, err := k8syaml.ToJSON(doc)
		require.NoError(t, err)
		if string(data) == "null" || string(data) == "{}" {
			continue
		}
		var object map[string]any
		require.NoError(t, json.Unmarshal(data, &object))
		objects = append(objects, object)
	}
}

// InlineFaults names each way carried, a manifest as a node configuration carries it inline, is not original without its
// YAML comments: other objects as Talos reads them, a comment left, a block scalar's text changed or another count of
// document separators.
func InlineFaults(t *testing.T, original, carried []byte) []string {
	t.Helper()
	var faults []string
	want, _ := TalosObjects(t, original)
	got, _ := TalosObjects(t, carried)
	if !reflect.DeepEqual(got, want) {
		faults = append(faults, fmt.Sprintf("Talos reads the objects %v; want %v", got, want))
	}
	if comments := yamlNodes(t, carried, commentsOf); len(comments) > 0 {
		faults = append(faults, fmt.Sprintf("YAML comments are left: %q", comments))
	}
	if want, got := yamlNodes(t, original, blockScalarOf), yamlNodes(t, carried, blockScalarOf); !slices.Equal(got, want) {
		faults = append(faults, fmt.Sprintf("the block scalars read %q; want %q", got, want))
	}
	if want, got := separators(original), separators(carried); got != want {
		faults = append(faults, fmt.Sprintf("%d document separators; want %d", got, want))
	}
	return faults
}

// yamlNodes collects what of returns for each node of each document of manifest, in order.
func yamlNodes(t *testing.T, manifest []byte, of func(*yaml.Node) []string) []string {
	t.Helper()
	decoder := yaml.NewDecoder(bytes.NewReader(manifest))
	var found []string
	var walk func(*yaml.Node)
	walk = func(n *yaml.Node) {
		found = append(found, of(n)...)
		for _, child := range n.Content {
			walk(child)
		}
	}
	for {
		var doc yaml.Node
		err := decoder.Decode(&doc)
		if errors.Is(err, io.EOF) {
			return found
		}
		require.NoError(t, err)
		walk(&doc)
	}
}

func commentsOf(n *yaml.Node) []string {
	return slices.DeleteFunc([]string{n.HeadComment, n.LineComment, n.FootComment}, func(c string) bool { return c == "" })
}

func blockScalarOf(n *yaml.Node) []string {
	if n.Kind == yaml.ScalarNode && n.Style&(yaml.LiteralStyle|yaml.FoldedStyle) != 0 {
		return []string{n.Value}
	}
	return nil
}

func separators(manifest []byte) int {
	count := 0
	for line := range strings.Lines(string(manifest)) {
		if line = strings.TrimRight(line, "\n"); line == "---" || strings.HasPrefix(line, "--- ") {
			count++
		}
	}
	return count
}

// Webhook is one admission webhook of an applied ValidatingWebhookConfiguration or MutatingWebhookConfiguration.
type Webhook struct {
	Name          string
	Configuration AppliedObject
	Service       string
	rules         []webhookRule
}

type webhookRule struct {
	APIGroups   []string `yaml:"apiGroups"`
	APIVersions []string `yaml:"apiVersions"`
	Operations  []string `yaml:"operations"`
	Resources   []string `yaml:"resources"`
}

// Webhooks are every admission webhook objects configure, whether or not one that cannot answer refuses a create.
func Webhooks(t *testing.T, objects []AppliedObject) []Webhook {
	t.Helper()
	var webhooks []Webhook
	for _, o := range objects {
		if group, _ := o.groupVersion(); group != "admissionregistration.k8s.io" || !strings.HasSuffix(o.kind(), "WebhookConfiguration") {
			continue
		}
		for _, w := range o.Doc["webhooks"].([]any) {
			var hook struct {
				Name         string `yaml:"name"`
				ClientConfig struct {
					Service struct{ Namespace, Name string } `yaml:"service"`
				} `yaml:"clientConfig"`
				Rules []webhookRule `yaml:"rules"`
			}
			Decode(t, w, &hook)
			webhook := Webhook{Name: hook.Name, Configuration: o, rules: hook.Rules}
			if svc := hook.ClientConfig.Service; svc.Name != "" {
				webhook.Service = svc.Namespace + "/" + svc.Name
			}
			webhooks = append(webhooks, webhook)
		}
	}
	return webhooks
}

// Intercepts reports whether the API server calls w on creating o, judged by w's rules alone, its selectors aside.
func (w Webhook) Intercepts(o AppliedObject, plurals map[string]string) bool {
	group, version := o.groupVersion()
	resource, known := plurals[group+"/"+o.kind()]
	if !known {
		resource = guessPlural(o.kind())
	}
	for _, r := range w.rules {
		if matchesAny(r.Operations, "CREATE") && matchesAny(r.APIGroups, group) && matchesAny(r.APIVersions, version) &&
			(matchesAny(r.Resources, resource) || slices.Contains(r.Resources, "*/*")) {
			return true
		}
	}
	return false
}

// guessPlural names a built-in kind's resource by apimachinery's UnsafeGuessKindToResource rule.
func guessPlural(kind string) string {
	singular := strings.ToLower(kind)
	switch {
	case strings.HasSuffix(singular, "endpoints"):
		return singular
	case strings.HasSuffix(singular, "s"):
		return singular + "es"
	case strings.HasSuffix(singular, "y"):
		return strings.TrimSuffix(singular, "y") + "ies"
	default:
		return singular + "s"
	}
}

func matchesAny(values []string, want string) bool {
	return slices.Contains(values, "*") || slices.Contains(values, want)
}

// Plurals maps each custom resource's group/kind that objects define a CRD for to its plural, as a webhook rule names it.
func Plurals(t *testing.T, objects []AppliedObject) map[string]string {
	t.Helper()
	plurals := map[string]string{}
	for _, o := range objects {
		if !o.isCRD() {
			continue
		}
		var crd struct {
			Spec struct {
				Group string `yaml:"group"`
				Names struct{ Kind, Plural string }
			} `yaml:"spec"`
		}
		Decode(t, o.Doc, &crd)
		plurals[crd.Spec.Group+"/"+crd.Spec.Names.Kind] = crd.Spec.Names.Plural
	}
	return plurals
}

// Decode reads a decoded YAML node into out, through its YAML.
func Decode(t *testing.T, node any, out any) {
	t.Helper()
	data, err := yaml.Marshal(node)
	require.NoError(t, err)
	require.NoError(t, yaml.Unmarshal(data, out))
}
