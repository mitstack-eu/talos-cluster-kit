package components

import (
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"regexp"
	"slices"
	"strings"
	"sync"

	"github.com/mitstack-eu/talos-cluster-kit/internal/check"
	"github.com/mitstack-eu/talos-cluster-kit/internal/tmpl"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
)

// RunnerImage is the runner image a release published and signed for RunnerInputs.RunnerImage, which the release job
// writes into the commit it tags, so main's value names no published image.
const RunnerImage = "ghcr.io/mitstack-eu/talos-cluster-kit-runner:94c7f3f5bcad7c83c666475e7c03051e07b746c7@sha256:4e291b34c538e27766319f1c970b7e8c197783441cd1c50186f93a6aa34f5de5"

const (
	// RunnersNamespace holds ARC's controller, the scale set's listener and every job's pod.
	RunnersNamespace = "mitstack-runners"
	// RunnerTokenSecret is the Secret the lease job fills with a GitHub token, which ARC reads as github_token.
	RunnerTokenSecret = "mitstack-runner-token"
	// RunnerSweepTokenSecret is the Secret in the report's namespace the lease job also fills with the GitHub token, which
	// the node report mounts to remove the scale set's dead runners, since the report holds no right on any Secret.
	RunnerSweepTokenSecret = "mitstack-runner-sweep-token"
	// RunnerTokenName names the control plane's manifest of the runner token's Secret and the CronJob that leases it.
	RunnerTokenName = "mitstack-runner-token"
	// RunnerScaleSetName names the manifest of the org's runner scale sets, one for each RunnerSize, and their accounts.
	RunnerScaleSetName = "mitstack-runner-scale-set"

	// runnerJobLabel marks a job's pod of any size and no other pod of RunnersNamespace, so jobs can gather on a server.
	runnerJobLabel = "mitstack.dev/runner-job"

	runnersName          = "mitstack-runners"
	runnerControllerName = "gha-runner-scale-set-controller"
	runnerControllerPath = "gha-runner-scale-set-controller/gha-runner-scale-set-controller.yaml"
	runnerPoliciesDir    = "runners/policies"
	githubURL            = "https://github.com/"
)

var (
	//go:embed runners/runners.yaml runners/policies gha-runner-scale-set-controller
	runnerFiles embed.FS
	//go:embed runners/scale-set.yaml
	scaleSetTemplate string
)

var scaleSet = tmpl.Must("the runner scale set", scaleSetTemplate)

// containerSize is the CPU and memory a container requests and is limited to, equal so its pod is Guaranteed.
type containerSize struct{ CPU, Memory string }

// jobInitSize is the size of a job pod's init containers but the copy and the Docker daemon, the same for every block
// and every RunnerSize.
var jobInitSize = containerSize{CPU: "100m", Memory: "128Mi"}

// jobCopySize is the size of the init container that copies the runner's files, above the one core its cp can fill and
// no whole number of cores, for which the kubelet would set cores apart.
var jobCopySize = containerSize{CPU: "1500m", Memory: jobInitSize.Memory}

// dockerBridges are Docker's default bridge and the pattern matching each custom network's bridge, whose traffic
// Istio's ambient redirect would catch both ways: Istio reroutes what enters from them, and the bypass init container
// keeps the job's own calls into them out of the redirect.
var dockerBridges = []string{"docker0", "br-+"}

// controllerAccountRe matches a pod's serviceAccountName with its value, which a CRD schema's bare key never has.
var controllerAccountRe = regexp.MustCompile(`(?m)^[ \t]+serviceAccountName:[ \t]+(\S+)[ \t]*$`)

// RunnerInputs are what the org's runner scale sets, one for each RunnerSize, take from the operator that runs them.
type RunnerInputs struct {
	// Organization is the GitHub organisation login whose repositories the runners serve.
	Organization string
	// Group is the runner group every scale set registers into.
	Group string
	// ScaleSet names the small size's scale set, which is also the label its jobs run on; ScaleSetOf names the others.
	ScaleSet string
	// RunnerImage and DindImage are the digest-pinned images each job's pod runs its steps and its Docker daemon in;
	// the kit's own runner image is RunnerImage, the constant.
	RunnerImage, DindImage string
	// Room is the servers whose room sets each scale set's maximum; a size it holds no job of renders no scale set.
	Room RunnerRoom
	// LeaseResource is the resource type whose GitHub token the lease job asks the platform for.
	LeaseResource string
	// IsolateJobs runs each job's pod in its own user namespace with an unprivileged Docker daemon; false runs the
	// daemon privileged, sharing its node's users.
	IsolateJobs bool
}

// githubLogin matches a GitHub organisation login: letters, digits and single hyphens, at most 39 characters.
var githubLogin = regexp.MustCompile(`^[A-Za-z0-9](?:[A-Za-z0-9]|-[A-Za-z0-9]){0,38}$`)

// Validate refuses inputs a scale set cannot run with, naming each field it refuses.
func (in RunnerInputs) Validate() error {
	var errs []error
	if !githubLogin.MatchString(in.Organization) {
		errs = append(errs, fmt.Errorf("the runner inputs' Organization %q is no GitHub organisation login", in.Organization))
	}
	labels := []struct{ field, value string }{{"Group", in.Group}}
	for _, size := range RunnerSizes {
		labels = append(labels, struct{ field, value string }{"ScaleSet of the " + size.Name + " size", in.ScaleSetOf(size)})
	}
	for _, label := range labels {
		if err := check.DNS1123Label(label.value); err != nil {
			errs = append(errs, fmt.Errorf("the runner inputs' %s: %w", label.field, err))
		}
	}
	for _, image := range []struct{ field, ref string }{{"RunnerImage", in.RunnerImage}, {"DindImage", in.DindImage}} {
		if _, err := ParseImage(image.ref); err != nil {
			errs = append(errs, fmt.Errorf("the runner inputs' %s: %w", image.field, err))
		}
	}
	if strings.Contains(in.RunnerImage, ":unreleased@") {
		errs = append(errs, fmt.Errorf("the runner inputs' RunnerImage %s is the placeholder an unreleased kit carries; build against a released kit", in.RunnerImage))
	}
	if in.Room.CloudPoolMax < 0 {
		errs = append(errs, fmt.Errorf("the runner inputs' Room has a CloudPoolMax of %d, want 0 or more", in.Room.CloudPoolMax))
	}
	if in.LeaseResource == "" {
		errs = append(errs, errors.New("the runner inputs' LeaseResource names no resource to lease the GitHub token of"))
	}
	return errors.Join(errs...)
}

// ScaleSetOf names the scale set of size, which is also the label its jobs run on: ScaleSet for the small size, and
// ScaleSet followed by the size's name for each other.
func (in RunnerInputs) ScaleSetOf(size RunnerSize) string {
	if size == SmallRunner {
		return in.ScaleSet
	}
	return in.ScaleSet + "-" + size.Name
}

// ScaleSetNames names the scale set of each size, whether or not the room renders it, in the order of RunnerSizes.
func (in RunnerInputs) ScaleSetNames() []string {
	names := make([]string, len(RunnerSizes))
	for i, size := range RunnerSizes {
		names[i] = in.ScaleSetOf(size)
	}
	return names
}

// Images are the runner and dind images each job's pod starts, which the gateway's mirror holds, and none while the
// room holds no job, since no scale set then renders and the cluster pulls neither.
func (in RunnerInputs) Images() ([]Image, error) {
	if len(in.scaleSets()) == 0 {
		return nil, nil
	}
	var images []Image
	for _, ref := range []string{in.RunnerImage, in.DindImage} {
		image, err := ParseImage(ref)
		if err != nil {
			return nil, fmt.Errorf("the runner images: %w", err)
		}
		images = append(images, image)
	}
	return images, nil
}

// WithRunnerServices adds ARC's controller and the runners' namespace to the served manifests and swaps in the pod
// policies that skip RunnersNamespace, so a gateway can serve them without the scale set.
func (s Set) WithRunnerServices() Set {
	if slices.ContainsFunc(s.Served, func(m Manifest) bool { return m.Name == runnersName }) {
		return s
	}
	s.Served = append(slices.Clone(s.Served),
		runnerManifest(runnersName, "runners/runners.yaml"),
		runnerManifest(runnerControllerName, runnerControllerPath),
	)
	variants := runnerPolicyVariants()
	s.Inline = slices.Clone(s.Inline)
	for i, m := range s.Inline {
		if slices.Contains(variants, m.Name) {
			s.Inline[i] = runnerManifest(m.Name, runnerPoliciesDir+"/"+m.Name+".yaml")
		}
	}
	return s
}

// runnerPolicyVariants names each pod policy whose variant skipping RunnersNamespace scripts/render-components.sh
// writes, so the script's list is the one source.
func runnerPolicyVariants() []string {
	entries, err := fs.ReadDir(runnerFiles, runnerPoliciesDir)
	if err != nil {
		panic(err)
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, strings.TrimSuffix(entry.Name(), ".yaml"))
	}
	return names
}

// WithRunners is the set with the runner services, and the scale set and its package caches rendered inline from the
// inputs, the caches on cacheImage's package-cache.
func (s Set) WithRunners(in RunnerInputs, cacheImage string) (Set, error) {
	if err := in.Validate(); err != nil {
		return Set{}, fmt.Errorf("the runner scale set: %w", err)
	}
	caches, err := runnerCaches(cacheImage)
	if err != nil {
		return Set{}, err
	}
	controller, err := controllerImage()
	if err != nil {
		return Set{}, err
	}
	account, err := controllerAccount()
	if err != nil {
		return Set{}, err
	}
	out, err := tmpl.Execute(scaleSet, map[string]any{
		"ScaleSets":         in.scaleSets(),
		"Namespace":         RunnersNamespace,
		"ConfigURL":         githubURL + in.Organization,
		"TokenSecret":       RunnerTokenSecret,
		"Group":             in.Group,
		"RunnerImage":       in.RunnerImage,
		"DindImage":         in.DindImage,
		"ControllerImage":   controller.Ref(),
		"ControllerVersion": controller.Tag,
		"ControllerAccount": account,
		"BurstLabel":        BurstLabel,
		"SteadyLabel":       SteadyLabel,
		"JobLabel":          runnerJobLabel,
		"ControlPlaneLabel": ControlPlaneLabel,
		"InitSize":          jobInitSize,
		"CopySize":          jobCopySize,
		"IsolateJobs":       in.IsolateJobs,
		"DockerBridges":     strings.Join(dockerBridges, ","),
		"DockerBridgeList":  dockerBridges,
		"Caches":            runnerCacheEnv(),
	})
	if err != nil {
		return Set{}, err
	}
	s = s.WithRunnerServices()
	s.Inline = append(slices.Clone(s.Inline), Manifest{Name: RunnerScaleSetName, Path: "components/runners/scale-set.yaml", Bytes: out}, caches)
	if in.IsolateJobs {
		installers, err := CrunInstallers()
		if err != nil {
			return Set{}, err
		}
		s.TalosImages = slices.Concat(s.TalosImages, installers)
	}
	return s, nil
}

// CrunInstallers are the installers that keep the crun extension on a worker an upgrade reaches, by platform.
func CrunInstallers() ([]Image, error) {
	refs, err := tools.CrunInstallers()
	if err != nil {
		return nil, err
	}
	images := make([]Image, 0, len(refs))
	for _, platform := range slices.Sorted(maps.Keys(refs)) {
		image, err := ParseImage(refs[platform])
		if err != nil {
			return nil, fmt.Errorf("the %s crun installer crun.env pins: %w", platform, err)
		}
		images = append(images, image)
	}
	return images, nil
}

type renderedScaleSet struct {
	Name                 string
	MaxRunners           int
	RunnerSize, DindSize containerSize
}

// scaleSets are the scale sets of each size the room holds a job of, so none renders with a maximum of 0.
func (in RunnerInputs) scaleSets() []renderedScaleSet {
	var sets []renderedScaleSet
	for _, size := range in.Room.Rendered() {
		sets = append(sets, renderedScaleSet{Name: in.ScaleSetOf(size), MaxRunners: in.Room.MaxRunners(size), RunnerSize: size.runner, DindSize: size.dind})
	}
	return sets
}

// controllerImage and controllerAccount scan the embedded controller manifest once, since it never changes within a
// build and every render with runners needs both.
var controllerImage, controllerAccount = sync.OnceValues(runnerControllerImage), sync.OnceValues(runnerControllerAccount)

// runnerControllerImage is the one image the rendered controller runs, which its listener runs too and whose tag is
// the release a scale set's version label must name.
func runnerControllerImage() (Image, error) {
	m := runnerManifest(runnerControllerName, runnerControllerPath)
	images, err := m.Images()
	if err != nil {
		return Image{}, err
	}
	slices.SortFunc(images, func(a, b Image) int { return strings.Compare(a.Ref(), b.Ref()) })
	images = slices.Compact(images)
	if len(images) != 1 {
		refs := make([]string, len(images))
		for i, image := range images {
			refs[i] = image.Ref()
		}
		return Image{}, fmt.Errorf("ARC's controller manifest names %d images, want one: %s", len(images), strings.Join(refs, ", "))
	}
	return images[0], nil
}

// runnerControllerAccount is the ServiceAccount the rendered controller runs as, which the scale set's manager Role is
// bound to.
func runnerControllerAccount() (string, error) {
	m := runnerManifest(runnerControllerName, runnerControllerPath)
	matches := controllerAccountRe.FindAllSubmatch(m.Bytes, -1)
	if len(matches) != 1 {
		return "", fmt.Errorf("ARC's controller manifest %s names %d pod service accounts, want one", m.Path, len(matches))
	}
	return string(matches[0][1]), nil
}

// runnerManifest panics on a file the embed directive leaves out, which any test of the runner services reaches first.
func runnerManifest(name, file string) Manifest {
	data, err := runnerFiles.ReadFile(file)
	if err != nil {
		panic(err)
	}
	return Manifest{Name: name, Path: "components/" + file, Bytes: data}
}
