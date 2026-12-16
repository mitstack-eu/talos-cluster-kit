package components

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"slices"
	"strings"
	"sync"

	"go.yaml.in/yaml/v4"
)

// harborScannerName names the scanner's StatefulSet and the Secret the chart keeps its Redis address and GitHub token in.
const harborScannerName = "harbor-trivy"

// harborScannerDatabases are the scanner's settings naming the registries it downloads its vulnerability databases from.
var harborScannerDatabases = []string{"SCANNER_TRIVY_DB_REPOSITORY", "SCANNER_TRIVY_JAVA_DB_REPOSITORY"}

// layerHosts are the hosts a registry sends a layer's download to, for a registry that serves layers from elsewhere.
var layerHosts = map[string][]string{"ghcr.io": {"pkg-containers.githubusercontent.com"}}

// documentSeparator opens the line between two documents of a manifest, which only blanks may follow.
const documentSeparator = "---"

// splitDocuments is the documents of manifest, split at each whole separator line found line by line, since a regular
// expression over the megabytes of custom resource definitions a manifest holds costs a release render most of its time.
func splitDocuments(manifest string) []string {
	var docs []string
	start := 0
	for line := 0; line < len(manifest); {
		end := strings.IndexByte(manifest[line:], '\n')
		if end < 0 {
			break
		}
		end += line
		if rest, ok := strings.CutPrefix(manifest[line:end], documentSeparator); ok && onlyBlanks(rest) {
			docs = append(docs, manifest[start:line])
			start = end + 1
		}
		line = end + 1
	}
	return append(docs, manifest[start:])
}

func onlyBlanks(s string) bool { return strings.Trim(s, " \t") == "" }

// servedHarborChart is Harbor's chart as a cluster runs it, read once from the embedded render.
var servedHarborChart = sync.OnceValues(func() (scannedChart, error) {
	chart, hosts, err := harborScanner(string(harborChart))
	return scannedChart{chart: chart, scannerHosts: hosts}, err
})

type scannedChart struct {
	chart        string
	scannerHosts []string
}

// harborScanner is Harbor's chart with its scanner reading its settings from its environment, since the cluster
// repository holds no Secret with data, and the hosts outside the cluster the scanner downloads its databases from.
func harborScanner(chart string) (string, []string, error) {
	docs := splitDocuments(chart)
	secret, scanner := -1, -1
	for i, doc := range docs {
		var head struct {
			Kind     string
			Metadata struct{ Name string }
		}
		if err := yaml.Unmarshal([]byte(doc), &head); err != nil {
			return "", nil, fmt.Errorf("the Harbor chart holds a document that is not YAML: %w", err)
		}
		switch {
		case head.Metadata.Name != harborScannerName:
		case head.Kind == "Secret":
			secret = i
		case head.Kind == "StatefulSet":
			scanner = i
		}
	}
	if secret < 0 || scanner < 0 {
		return "", nil, fmt.Errorf("the Harbor chart renders no Secret and StatefulSet %s for its scanner", harborScannerName)
	}
	settings, err := secretSettings(docs[secret])
	if err != nil {
		return "", nil, err
	}
	served, env, err := withSettingsInline(docs[scanner], settings)
	if err != nil {
		return "", nil, err
	}
	docs[scanner] = served
	docs = slices.Delete(docs, secret, secret+1)
	for _, doc := range docs {
		var root yaml.Node
		if err := yaml.Unmarshal([]byte(doc), &root); err != nil {
			return "", nil, fmt.Errorf("the Harbor chart holds a document that is not YAML: %w", err)
		}
		if readsScannerSecret(&root) {
			return "", nil, fmt.Errorf("the Harbor chart still reads the Secret %s, which the cluster repository cannot hold, "+
				"from a place other than the scanner's environment", harborScannerName)
		}
	}
	hosts, err := scannerHosts(env)
	if err != nil {
		return "", nil, err
	}
	return strings.Join(docs, "---\n"), hosts, nil
}

// readsScannerSecret says whether n holds a reference to the scanner's Secret: a secretKeyRef, secretRef or projected
// volume's secret naming it, or a volume's secretName.
func readsScannerSecret(n *yaml.Node) bool {
	if n.Kind == yaml.MappingNode {
		for i := 0; i+1 < len(n.Content); i += 2 {
			key, value := n.Content[i].Value, n.Content[i+1]
			if key == "secretName" && value.Value == harborScannerName {
				return true
			}
			name := mappingValue(value, "name")
			if slices.Contains([]string{"secretKeyRef", "secretRef", "secret"}, key) && name != nil && name.Value == harborScannerName {
				return true
			}
		}
	}
	return slices.ContainsFunc(n.Content, readsScannerSecret)
}

// secretSettings are the decoded values of the Secret document doc.
func secretSettings(doc string) (map[string]string, error) {
	var secret struct{ Data map[string]string }
	if err := yaml.Unmarshal([]byte(doc), &secret); err != nil {
		return nil, fmt.Errorf("the scanner's Secret %s: %w", harborScannerName, err)
	}
	settings := map[string]string{}
	for key, encoded := range secret.Data {
		value, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			return nil, fmt.Errorf("the scanner's Secret %s holds %s undecodable: %w", harborScannerName, key, err)
		}
		settings[key] = string(value)
	}
	return settings, nil
}

// withSettingsInline is the scanner's StatefulSet doc with each setting it reads from its Secret set as a value from
// settings, and its container's environment once set.
func withSettingsInline(doc string, settings map[string]string) (string, map[string]string, error) {
	var root yaml.Node
	if err := yaml.Unmarshal([]byte(doc), &root); err != nil {
		return "", nil, fmt.Errorf("the scanner's StatefulSet %s: %w", harborScannerName, err)
	}
	containers := mappingValue(podTemplateSpec(root.Content[0]), "containers")
	if containers == nil || len(containers.Content) != 1 {
		return "", nil, fmt.Errorf("the scanner's StatefulSet %s runs no one container", harborScannerName)
	}
	vars := mappingValue(containers.Content[0], "env")
	if vars == nil {
		return "", nil, fmt.Errorf("the scanner's StatefulSet %s sets no environment", harborScannerName)
	}
	env := map[string]string{}
	for _, item := range vars.Content {
		named := mappingValue(item, "name")
		if named == nil {
			return "", nil, fmt.Errorf("the scanner's StatefulSet %s sets an environment variable with no name", harborScannerName)
		}
		name := named.Value
		if err := setInline(item, settings); err != nil {
			return "", nil, fmt.Errorf("the scanner's setting %s: %w", name, err)
		}
		if value := mappingValue(item, "value"); value != nil {
			env[name] = value.Value
		}
	}
	var out bytes.Buffer
	enc := yaml.NewEncoder(&out)
	enc.SetIndent(yamlIndent)
	if err := enc.Encode(&root); err != nil {
		return "", nil, fmt.Errorf("encoding the scanner's StatefulSet %s: %w", harborScannerName, err)
	}
	if err := enc.Close(); err != nil {
		return "", nil, fmt.Errorf("encoding the scanner's StatefulSet %s: %w", harborScannerName, err)
	}
	return out.String(), env, nil
}

// setInline replaces the environment variable item's reference to the scanner's Secret with the value settings holds.
func setInline(item *yaml.Node, settings map[string]string) error {
	ref := mappingValue(mappingValue(item, "valueFrom"), "secretKeyRef")
	if ref == nil {
		return nil
	}
	name, key := mappingValue(ref, "name"), mappingValue(ref, "key")
	if name == nil || name.Value != harborScannerName || key == nil {
		return fmt.Errorf("it is read from a Secret other than %s", harborScannerName)
	}
	value, ok := settings[key.Value]
	if !ok {
		return fmt.Errorf("it is read from %s, which the Secret %s does not hold", key.Value, harborScannerName)
	}
	i := slices.IndexFunc(item.Content, func(n *yaml.Node) bool { return n.Value == "valueFrom" })
	item.Content[i] = &yaml.Node{Kind: yaml.ScalarNode, Value: "value"}
	item.Content[i+1] = &yaml.Node{Kind: yaml.ScalarNode, Value: value, Style: yaml.DoubleQuotedStyle}
	return nil
}

// scannerHosts are the hosts of the registries the scanner's settings name for its databases, and the hosts those
// registries send a layer's download to.
func scannerHosts(env map[string]string) ([]string, error) {
	var hosts []string
	for _, setting := range harborScannerDatabases {
		if env[setting] == "" {
			return nil, fmt.Errorf("the scanner's StatefulSet %s names no registry in %s", harborScannerName, setting)
		}
		for _, repository := range strings.Split(env[setting], ",") {
			host, _, _ := strings.Cut(strings.TrimSpace(repository), "/")
			if !hostName.MatchString(host) {
				return nil, fmt.Errorf("the scanner's setting %s names the registry %q, whose host %q is no DNS name",
					setting, repository, host)
			}
			hosts = append(hosts, host)
			hosts = append(hosts, layerHosts[host]...)
		}
	}
	slices.Sort(hosts)
	return slices.Compact(hosts), nil
}
