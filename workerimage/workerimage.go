// Package workerimage renders the Job that builds a Cloud pool's worker image from inside the cluster, from the keys a
// control-plane node runs with, since no copy of them stands outside it once the install's builder is gone.
package workerimage

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/etcd"
	"github.com/mitstack-eu/talos-cluster-kit/internal/tmpl"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/noderollout"
)

//go:embed job.yaml
var jobTemplate string

var jobTmpl = tmpl.Must("the worker image Job", jobTemplate)

// ExitRefused is worker-image's exit code for a control-plane configuration or an order refused alike on a retry, which
// fails the Job at once.
const ExitRefused = 3

const (
	jobNamePrefix    = "mitstack-worker-image-"
	shortFingerprint = 12
	// backoffLimit lets the Job controller's doubling waits from ten seconds retry a passing failure for most of the deadline.
	backoffLimit = 6
	// deadlineSeconds bounds the whole Job, each attempt's image pull, configuration read and order together.
	deadlineSeconds = 900
)

var nameRe = regexp.MustCompile(`^` + jobNamePrefix + `[0-9a-f]{12}$`)

// Build is the worker image a Job builds: the configuration fingerprint names, of Profile, with the tools image of the
// release that renders it, through the builder Order names.
type Build struct {
	// ToolsImage is the image built from tools/Dockerfile, by digest, which carries talosctl, kubectl and worker-image.
	ToolsImage  string
	Fingerprint string
	Profile     nodeconfig.WorkerProfile
	Order       controlplane.WorkerBuilderOrder
}

// JobName names the Job that builds the worker image of the configuration fingerprint names.
func JobName(fingerprint string) string {
	return jobNamePrefix + fingerprint[:min(shortFingerprint, len(fingerprint))]
}

// Path is where the cluster repository holds the Job, so the cluster's own Application applies it while main holds
// the file and prunes it once main does not.
func Path(fingerprint string) string { return etcd.RemovalDir + JobName(fingerprint) + ".yaml" }

// IsPath reports whether path is one Path gives, by which a block lists the worker image Jobs main holds.
func IsPath(path string) bool {
	name, inDir := strings.CutPrefix(path, etcd.RemovalDir)
	short, isYAML := strings.CutSuffix(name, ".yaml")
	return inDir && isYAML && nameRe.MatchString(short)
}

// Job renders the objects that build b's worker image.
func Job(b Build) ([]byte, error) {
	if b.Fingerprint == "" {
		return nil, errors.New("the worker image Job names no configuration fingerprint")
	}
	return job(jobSpec{toolsImage: b.ToolsImage, name: JobName(b.Fingerprint), fingerprint: b.Fingerprint,
		configName: nodeconfig.WorkerConfigName(b.Fingerprint), profile: b.Profile, order: b.Order})
}

// jobSpec is what a Job is rendered from: configName, what a worker names its configuration by, is set only for a worker
// image, and box, the JSON of a dedicated server, and the extensions its image carries only for an image server.
type jobSpec struct {
	toolsImage, name, fingerprint string
	configName                    string
	profile                       nodeconfig.WorkerProfile
	order                         controlplane.WorkerBuilderOrder
	box                           string
	extensions                    []string
}

// job renders a Job that builds a Cloud pool's worker image, or the image server of s.box when it is set.
func job(s jobSpec) ([]byte, error) {
	release, err := noderollout.Release(s.toolsImage)
	if err != nil {
		return nil, err
	}
	profile, err := json.Marshal(s.profile)
	if err != nil {
		return nil, err
	}
	order, err := json.Marshal(s.order)
	if err != nil {
		return nil, err
	}
	return tmpl.Execute(jobTmpl, map[string]string{
		"Name":           s.name,
		"Box":            s.box,
		"Extensions":     strings.Join(s.extensions, " "),
		"Namespace":      nodeconfig.TalosAPINamespace,
		"Fingerprint":    s.fingerprint,
		"TokenNamespace": components.AutoscalerNamespace,
		"TokenSecret":    components.AutoscalerSecret,
		"TokenItem":      components.AutoscalerTokenItem,
		"Image":          s.toolsImage,
		"Release":        release,
		"ConfigName":     s.configName,
		"Profile":        string(profile),
		"Order":          string(order),
		"BackoffLimit":   strconv.Itoa(backoffLimit),
		"Deadline":       strconv.Itoa(deadlineSeconds),
		"ExitRefused":    strconv.Itoa(ExitRefused),
	})
}

// Render is the worker builder's user data of the profile encoded as JSON, read from a control-plane node's running
// configuration and annotated with name.
func Render(controlPlane []byte, name, profile string) (string, error) {
	var p nodeconfig.WorkerProfile
	if err := json.Unmarshal([]byte(profile), &p); err != nil {
		return "", fmt.Errorf("reading the worker profile: %w", err)
	}
	return controlplane.NewWorkerBuild(p).UserData(controlPlane, name)
}

// Create orders the worker builder order encodes as JSON with userData, and reports false when one stands already.
func Create(ctx context.Context, api controlplane.API, order, userData string) (bool, error) {
	var o controlplane.WorkerBuilderOrder
	if err := json.Unmarshal([]byte(order), &o); err != nil {
		return false, fmt.Errorf("reading the worker builder's order: %w", err)
	}
	return controlplane.CreateWorkerBuilder(ctx, api, o, userData)
}
