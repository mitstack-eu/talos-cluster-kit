package components

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"

	"github.com/mitstack-eu/talos-cluster-kit/internal/check"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
)

const (
	// HarborEngine is the engine's name in OpenBao's catalog, and its file in the tools image and the plugin directory.
	HarborEngine = "vault-plugin-secrets-harbor"
	// harborEngineSource is where the tools image holds the engine it built.
	harborEngineSource = tools.ScriptDir + "/" + HarborEngine
	openBaoPluginDir   = "/openbao/plugins"
	openBaoConfigKey   = "extraconfig-from-values.hcl"
)

// HarborEngineSHA256 and HarborEngineVersion are the pins the tools image builds the engine to, which OpenBao's
// catalog registers it by.
func HarborEngineSHA256() string  { return tools.Pin("HARBOR_ENGINE_SHA256") }
func HarborEngineVersion() string { return tools.Pin("HARBOR_ENGINE_VERSION") }

// RunningHarborEngine returns s unchanged unless in lists a pushing repository, so a cluster with no list keeps its
// members running.
func (s Set) RunningHarborEngine(in *HarborInputs, toolsImage string) (Set, error) {
	if in == nil || len(in.Pushers) == 0 {
		return s, nil
	}
	if err := check.DigestRef(toolsImage); err != nil {
		return Set{}, fmt.Errorf("the tools image OpenBao copies the Harbor engine from: %w", err)
	}
	served := slices.Clone(s.Served)
	i := slices.IndexFunc(served, func(m Manifest) bool { return m.Name == OpenBaoName })
	if i < 0 {
		return Set{}, errors.New("the set serves no OpenBao to run the Harbor engine in")
	}
	out := served[i].Bytes
	for _, edit := range []struct{ field, anchor, replacement string }{
		{"configuration", "\n    ui = false\n", "\n    ui = false\n    plugin_directory = \"" + openBaoPluginDir + "\"\n"},
		{"volumes", "\n        - name: home\n          emptyDir: {}\n      containers:\n",
			"\n        - name: home\n          emptyDir: {}\n        - name: plugins\n          emptyDir: {}\n" + engineCopier(toolsImage) + "      containers:\n"},
		{"home mount", "\n            - name: home\n              mountPath: /home/openbao\n",
			"\n            - name: home\n              mountPath: /home/openbao\n            - name: plugins\n              mountPath: " +
				openBaoPluginDir + "\n              readOnly: true\n"},
	} {
		if n := bytes.Count(out, []byte(edit.anchor)); n != 1 {
			return Set{}, fmt.Errorf("the OpenBao manifest holds its %s anchor %d times, want once", edit.field, n)
		}
		out = bytes.Replace(out, []byte(edit.anchor), []byte(edit.replacement), 1)
	}
	was, sum, err := openBaoConfigSum(out)
	if err != nil {
		return Set{}, err
	}
	if n := bytes.Count(out, []byte(was)); n != 2 {
		return Set{}, fmt.Errorf("the OpenBao manifest holds the configuration's checksum %d times, want on its ConfigMap and its pod template", n)
	}
	served[i].Bytes = bytes.ReplaceAll(out, []byte(was), []byte(sum))
	s.Served = served
	return s, nil
}

// engineCopier is the init container that copies the engine into the plugin directory, as OpenBao's own user, so
// OpenBao runs the file the tools image checked against its pin.
func engineCopier(toolsImage string) string {
	return `      initContainers:
        - name: harbor-engine
          image: ` + toolsImage + `
          command: ["cp", "` + harborEngineSource + `", "` + openBaoPluginDir + `/"]
          resources:
            requests:
              cpu: 10m
              memory: 16Mi
            limits:
              cpu: 100m
              memory: 64Mi
          securityContext:
            runAsUser: 100
            runAsGroup: 1000
            runAsNonRoot: true
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities:
              drop: [ALL]
          volumeMounts:
            - name: plugins
              mountPath: ` + openBaoPluginDir + `
`
}

// openBaoConfigSum returns the checksum the chart wrote on the manifest's ConfigMap and the sha256 of the
// configuration that ConfigMap holds now.
func openBaoConfigSum(manifest []byte) (was, sum string, err error) {
	dec := yaml.NewDecoder(bytes.NewReader(manifest))
	for {
		var doc struct {
			Kind     string `yaml:"kind"`
			Metadata struct {
				Name        string            `yaml:"name"`
				Annotations map[string]string `yaml:"annotations"`
			} `yaml:"metadata"`
			Data map[string]string `yaml:"data"`
		}
		err := dec.Decode(&doc)
		if errors.Is(err, io.EOF) {
			return "", "", errors.New("the OpenBao manifest holds no ConfigMap openbao-config")
		}
		if err != nil {
			return "", "", fmt.Errorf("decoding the OpenBao manifest: %w", err)
		}
		if doc.Kind != "ConfigMap" || doc.Metadata.Name != "openbao-config" {
			continue
		}
		config, ok := doc.Data[openBaoConfigKey]
		if !ok {
			return "", "", fmt.Errorf("the ConfigMap openbao-config holds no %s, the configuration the engine's plugin directory is added to", openBaoConfigKey)
		}
		was = doc.Metadata.Annotations["vault.hashicorp.com/config-checksum"]
		if was == "" {
			return "", "", errors.New("the ConfigMap openbao-config carries no configuration checksum to replace")
		}
		hashed := sha256.Sum256([]byte(config))
		return was, hex.EncodeToString(hashed[:]), nil
	}
}

// openBaoActiveSelector is the selector of the chart's Service for the active member, which the public route reuses.
func openBaoActiveSelector(s Set) (map[string]string, error) {
	i := slices.IndexFunc(s.Served, func(m Manifest) bool { return m.Name == OpenBaoName })
	if i < 0 {
		return nil, errors.New("the set serves no OpenBao for a pushing repository to log in to")
	}
	dec := yaml.NewDecoder(bytes.NewReader(s.Served[i].Bytes))
	for {
		var doc struct {
			Kind     string                `yaml:"kind"`
			Metadata struct{ Name string } `yaml:"metadata"`
			Spec     struct {
				// A workload's selector is a map of maps, so the field is decoded only once the kind is known.
				Selector yaml.Node `yaml:"selector"`
			} `yaml:"spec"`
		}
		err := dec.Decode(&doc)
		if errors.Is(err, io.EOF) {
			return nil, errors.New("the OpenBao manifest holds no Service openbao-active")
		}
		if err != nil {
			return nil, fmt.Errorf("decoding the OpenBao manifest: %w", err)
		}
		if doc.Kind != "Service" || doc.Metadata.Name != "openbao-active" {
			continue
		}
		var selector map[string]string
		if err := doc.Spec.Selector.Decode(&selector); err != nil {
			return nil, fmt.Errorf("the OpenBao Service openbao-active's selector: %w", err)
		}
		if len(selector) == 0 {
			return nil, errors.New("the OpenBao Service openbao-active selects no pods")
		}
		return selector, nil
	}
}

// openBaoActiveHost is the name OpenBao's certificate carries for its active member.
func openBaoActiveHost() string {
	host, _, _ := strings.Cut(strings.TrimPrefix(OpenBaoActiveAddress, "https://"), ":")
	return host
}
