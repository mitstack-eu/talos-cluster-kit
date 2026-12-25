package components

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
	"sync"

	"go.yaml.in/yaml/v4"
)

// harborRegistryClaim names the volume claim the registry keeps its layers on while a cluster binds no bucket.
const harborRegistryClaim = "harbor-registry"

// harborRegistryRoot is where the registry's pod mounts its storage volume, which the chart names registry-data.
const harborRegistryRoot = "/storage"

// diskHarborChart is Harbor's served chart with the registry keeping its layers on its claim, made once.
var diskHarborChart = sync.OnceValues(func() (string, error) {
	served, err := servedHarborChart()
	if err != nil {
		return "", err
	}
	return harborOnDisk(served.chart)
})

// harborDiskEdit is one change a chart document takes for the registry to store its layers on its claim.
type harborDiskEdit struct {
	kind, name string
	edit       func(doc *yaml.Node) error
}

var harborDiskEdits = []harborDiskEdit{
	{"ConfigMap", "harbor-registry", registryStoresOnDisk},
	{"ConfigMap", "harbor-core", coreReportsDiskStorage},
	{"Deployment", "harbor-registry", registryMountsItsClaim},
}

// harborOnDisk is chart with the registry storing its layers under its claim and reading no bucket key, refusing a chart
// that holds a document an edit needs fewer or more times than once.
func harborOnDisk(chart string) (string, error) {
	docs := splitDocuments(chart)
	edited := make([]int, len(harborDiskEdits))
	for i, doc := range docs {
		var head struct {
			Kind     string
			Metadata struct{ Name string }
		}
		if err := yaml.Unmarshal([]byte(doc), &head); err != nil {
			return "", fmt.Errorf("the Harbor chart holds a document that is not YAML: %w", err)
		}
		at := slices.IndexFunc(harborDiskEdits, func(e harborDiskEdit) bool { return e.kind == head.Kind && e.name == head.Metadata.Name })
		if at < 0 {
			continue
		}
		var root yaml.Node
		if err := yaml.Unmarshal([]byte(doc), &root); err != nil {
			return "", fmt.Errorf("the Harbor chart's %s %s: %w", head.Kind, head.Metadata.Name, err)
		}
		if err := harborDiskEdits[at].edit(root.Content[0]); err != nil {
			return "", fmt.Errorf("the Harbor chart's %s %s: %w", head.Kind, head.Metadata.Name, err)
		}
		encoded, err := encodeYAML(&root)
		if err != nil {
			return "", fmt.Errorf("encoding Harbor's %s %s: %w", head.Kind, head.Metadata.Name, err)
		}
		docs[i] = encoded
		edited[at]++
	}
	for at, count := range edited {
		if count != 1 {
			e := harborDiskEdits[at]
			return "", fmt.Errorf("the Harbor chart renders the %s %s %d times, where its registry's storage needs it once", e.kind, e.name, count)
		}
	}
	return strings.Join(docs, "---\n"), nil
}

// encodeYAML is root as YAML at the kit's indent.
func encodeYAML(root *yaml.Node) (string, error) {
	var out bytes.Buffer
	enc := yaml.NewEncoder(&out)
	enc.SetIndent(yamlIndent)
	if err := enc.Encode(root); err != nil {
		return "", err
	}
	if err := enc.Close(); err != nil {
		return "", err
	}
	return out.String(), nil
}

// registryStoresOnDisk sets the registry's storage driver to its volume's mount in place of the bucket, keeping its
// cache, upload purging, deletes and redirects.
func registryStoresOnDisk(doc *yaml.Node) error {
	config := mappingValue(mappingValue(doc, "data"), "config.yml")
	if config == nil {
		return fmt.Errorf("it holds no config.yml")
	}
	var root yaml.Node
	if err := yaml.Unmarshal([]byte(config.Value), &root); err != nil {
		return fmt.Errorf("its config.yml: %w", err)
	}
	storage := mappingValue(root.Content[0], "storage")
	if storage == nil || storage.Kind != yaml.MappingNode {
		return fmt.Errorf("its config.yml sets no storage")
	}
	at := slices.IndexFunc(storage.Content, func(n *yaml.Node) bool { return n.Value == "s3" })
	if at < 0 || at%2 != 0 {
		return fmt.Errorf("its config.yml stores the registry's layers in no bucket")
	}
	storage.Content[at] = &yaml.Node{Kind: yaml.ScalarNode, Value: "filesystem"}
	storage.Content[at+1] = &yaml.Node{Kind: yaml.MappingNode, Content: []*yaml.Node{
		{Kind: yaml.ScalarNode, Value: "rootdirectory"}, {Kind: yaml.ScalarNode, Value: harborRegistryRoot},
	}}
	encoded, err := encodeYAML(&root)
	if err != nil {
		return fmt.Errorf("encoding its config.yml: %w", err)
	}
	config.Value = encoded
	return nil
}

func coreReportsDiskStorage(doc *yaml.Node) error {
	provider := mappingValue(mappingValue(doc, "data"), "REGISTRY_STORAGE_PROVIDER_NAME")
	if provider == nil {
		return fmt.Errorf("it names no registry storage provider")
	}
	provider.Value = "filesystem"
	return nil
}

// registryMountsItsClaim runs one registry copy on the claim, stopping the old copy before its replacement starts, since
// a local-path volume serves one node, and drops the containers' read of the bucket key.
func registryMountsItsClaim(doc *yaml.Node) error {
	spec := mappingValue(doc, "spec")
	replicas, strategy := mappingValue(spec, "replicas"), mappingValue(mappingValue(spec, "strategy"), "type")
	if replicas == nil || strategy == nil {
		return fmt.Errorf("it sets no replicas or update strategy")
	}
	replicas.Value, strategy.Value = "1", "Recreate"
	pod := podTemplateSpec(doc)
	containers := mappingValue(pod, "containers")
	if containers == nil {
		return fmt.Errorf("its pod runs no container")
	}
	dropped := 0
	for _, container := range containers.Content {
		envFrom := mappingValue(container, "envFrom")
		if envFrom == nil {
			continue
		}
		kept := slices.DeleteFunc(envFrom.Content, func(n *yaml.Node) bool {
			name := mappingValue(mappingValue(n, "secretRef"), "name")
			return name != nil && name.Value == harborKeySecret
		})
		dropped += len(envFrom.Content) - len(kept)
		envFrom.Content = kept
	}
	if dropped == 0 {
		return fmt.Errorf("no container reads the bucket key %s", harborKeySecret)
	}
	if err := mountsStorageAtRoot(containers); err != nil {
		return err
	}
	volumes := mappingValue(pod, "volumes")
	if volumes == nil {
		return fmt.Errorf("its pod mounts no volume")
	}
	at := slices.IndexFunc(volumes.Content, func(n *yaml.Node) bool {
		name := mappingValue(n, "name")
		return name != nil && name.Value == "registry-data"
	})
	if at < 0 {
		return fmt.Errorf("its pod mounts no volume registry-data")
	}
	volumes.Content[at] = &yaml.Node{Kind: yaml.MappingNode, Content: []*yaml.Node{
		{Kind: yaml.ScalarNode, Value: "name"}, {Kind: yaml.ScalarNode, Value: "registry-data"},
		{Kind: yaml.ScalarNode, Value: "persistentVolumeClaim"}, {Kind: yaml.MappingNode, Content: []*yaml.Node{
			{Kind: yaml.ScalarNode, Value: "claimName"}, {Kind: yaml.ScalarNode, Value: harborRegistryClaim},
		}},
	}}
	return nil
}

// mountsStorageAtRoot refuses containers that mount registry-data anywhere but harborRegistryRoot, or that none mount,
// since the registry's configuration writes its layers there and a layer written elsewhere is lost with its container.
func mountsStorageAtRoot(containers *yaml.Node) error {
	mounted := 0
	for _, container := range containers.Content {
		mounts := mappingValue(container, "volumeMounts")
		if mounts == nil {
			continue
		}
		for _, mount := range mounts.Content {
			if name := mappingValue(mount, "name"); name == nil || name.Value != "registry-data" {
				continue
			}
			if path := mappingValue(mount, "mountPath"); path == nil || path.Value != harborRegistryRoot {
				return fmt.Errorf("a container mounts registry-data elsewhere than %s, where the registry stores its layers", harborRegistryRoot)
			}
			mounted++
		}
	}
	if mounted == 0 {
		return fmt.Errorf("no container mounts registry-data at %s, where the registry stores its layers", harborRegistryRoot)
	}
	return nil
}
