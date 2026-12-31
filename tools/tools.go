// Package tools holds the talosctl and kubectl pins that the tools image carries and the gateway copies out of it, the
// Talos installer each node platform upgrades with, the jq pin the tools image alone installs, and the tools image a
// release of this kit published.
package tools

import (
	_ "embed"
	"fmt"
	"strings"
)

// Env is tools.env, the one file that pins both binaries, as the Dockerfile and the gateway's prepare.sh source it.
//
//go:embed tools.env
var Env string

// jqEnv is jq.env, kept out of Env because the gateway runs no jq.
//
//go:embed jq.env
var jqEnv string

// scanEnv is scan.env, which pins the scanners and the NSA framework the tools image carries for the security scan.
//
//go:embed scan.env
var scanEnv string

// crunEnv is crun.env, which pins the crun extension and its installers, kept out of Env because the gateway copies
// Env and needs neither.
//
//go:embed crun.env
var crunEnv string

// harborEngineEnv is harbor-engine.env, which names the source commit OpenBao's Harbor engine was built from and pins the
// hash of the binary the tools image carries.
//
//go:embed harbor-engine.env
var harborEngineEnv string

// ScriptDir is where the tools image carries the scripts the kit's Jobs and CronJobs run, so a node's machine
// configuration, which the builder's user data caps, carries none of them.
const ScriptDir = "/usr/local/lib/mitstack"

// ManifestPath is where the tools image carries the manifest the repository holds at path, which a gateway copies out.
func ManifestPath(path string) string { return ScriptDir + "/" + path }

// Image is the tools image this release published and signed, which the release job writes into the commit it tags.
const Image = "ghcr.io/mitstack-eu/talos-cluster-kit-tools:c40579a512ef7b9af72cb0d33ad8ec9946cfa240@sha256:8492046aca7d0ec9bc144427a8ee9420a5262cf0766f6e6d97319dd5a4db4722"

// installerPins names, for each platform Talos reports for a node, the tools.env line pinning its Image Factory
// installer, which writes Talos to the node's disk on an upgrade.
var installerPins = []struct{ platform, pin string }{
	{platform: "hcloud", pin: "TALOS_HCLOUD_INSTALLER"},
	{platform: "metal", pin: "TALOS_METAL_INSTALLER"},
}

// Installer returns the installer tools.env pins for platform, the name Talos reports for a node's platform, and
// refuses a platform it pins none for.
func Installer(platform string) (string, error) {
	var platforms []string
	for _, p := range installerPins {
		platforms = append(platforms, p.platform)
		if p.platform != platform {
			continue
		}
		ref := Pin(p.pin)
		if ref == "" {
			return "", fmt.Errorf("tools.env names no %s, the installer of platform %q", p.pin, platform)
		}
		return ref, nil
	}
	return "", fmt.Errorf("the kit pins no installer for platform %q, only for %s", platform, strings.Join(platforms, " and "))
}

// Installers returns, through Installer, the installer of each platform the kit pins one for, by that platform's name.
func Installers() (map[string]string, error) {
	out := make(map[string]string, len(installerPins))
	for _, p := range installerPins {
		ref, err := Installer(p.platform)
		if err != nil {
			return nil, err
		}
		out[p.platform] = ref
	}
	return out, nil
}

// crunInstallerPins names, for each platform a runner worker runs on, the crun.env line pinning the installer of the
// Image Factory schematic that adds the crun extension, so an upgrade keeps crun on a node that carries it and gives it
// to a worker of an isolating cluster.
var crunInstallerPins = []struct{ platform, pin string }{
	{platform: "hcloud", pin: "TALOS_HCLOUD_CRUN_INSTALLER"},
	{platform: "metal", pin: "TALOS_METAL_CRUN_INSTALLER"},
}

// CrunInstallers returns the crun installer of each platform the kit pins one for, by that platform's name.
func CrunInstallers() (map[string]string, error) {
	out := make(map[string]string, len(crunInstallerPins))
	for _, p := range crunInstallerPins {
		ref := Pin(p.pin)
		if ref == "" {
			return nil, fmt.Errorf("crun.env names no %s, the crun installer of platform %q", p.pin, p.platform)
		}
		out[p.platform] = ref
	}
	return out, nil
}

// Pin returns the value tools.env, jq.env, scan.env, crun.env or harbor-engine.env gives name, or "" when none names it.
func Pin(name string) string {
	for _, line := range strings.Split(Env+jqEnv+scanEnv+crunEnv+harborEngineEnv, "\n") {
		key, value, ok := strings.Cut(line, "=")
		if ok && key == name {
			return value
		}
	}
	return ""
}
