package components

import (
	"crypto/sha256"
	_ "embed"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/mitstack-eu/talos-cluster-kit/internal/check"
	"github.com/mitstack-eu/talos-cluster-kit/internal/tmpl"
)

const (
	HarborName           = "harbor"
	HarborNamespace      = "harbor"
	HarborBucketKeyJob   = "mitstack-harbor-bucket-key"
	HarborPullAccountJob = "mitstack-harbor-pull-account"
	HarborCheckJob       = "mitstack-harbor-check"
	// HarborLibraryJob deletes the project library, and it and the two sync Jobs run after each sync of Harbor.
	HarborLibraryJob         = "mitstack-harbor-library"
	HarborBucketKeySyncJob   = "mitstack-harbor-bucket-key-sync"
	HarborPullAccountSyncJob = "mitstack-harbor-pull-account-sync"
	// HarborPullSecret is the Secret in HarborNamespace that the pull-account Job writes Harbor's current pull account to,
	// and the name of its copy in each namespace that carries HarborPullLabel.
	HarborPullSecret = "harbor-pull-account"
	// HarborPullLabel, set to "true" on a namespace, has External Secrets keep a copy of HarborPullSecret there.
	HarborPullLabel = "mitstack.dev/harbor-pull"
	// harborPullReader is the account External Secrets reads HarborPullSecret as, to copy it into a labelled namespace.
	harborPullReader = "mitstack-harbor-pull-reader"
	// harborKeyRunHours is the period between the key CronJob's runs; it must divide 24, since the schedule's */period
	// restarts at midnight and would otherwise run sooner than the period then.
	harborKeyRunHours = 6
	// harborKeyMarginHours is the least a key a sync keeps has left when the next scheduled run starts.
	harborKeyMarginHours = 2
	// harborKeepHours is what a sync's lease needs left on the registry's key to keep it: one run period and the margin.
	harborKeepHours = harborKeyRunHours + harborKeyMarginHours
	// harborLeaseHours is two run periods and the margin, so after one failed run the registry's key still has the
	// margin left when the run after it starts, exceeds harborKeepHours, so a sync never replaces a key just leased, and
	// stays under the day the platform grants a lease at most.
	harborLeaseHours = 2*harborKeyRunHours + harborKeyMarginHours
	harborAPI        = "http://harbor-core." + HarborNamespace + ".svc"
	// harborKeySecret is the Secret in HarborNamespace the registry reads its bucket key from.
	harborKeySecret = "harbor-bucket-key"
	// HarborEngineJob keeps OpenBao's Harbor engine on a robot account, and names its service account.
	HarborEngineJob = "mitstack-harbor-engine-account"
	// HarborEngineRole names the OpenBao role and policy the engine account Job logs in through.
	HarborEngineRole = "harbor-engine-account"
	// OpenBaoPublicName names the route, Service and transport that reach OpenBao's active member at Harbor's host.
	OpenBaoPublicName = "openbao-public"
	// HarborOpenBaoFlows names the flows a pushing repository's login and robot take through OpenBao.
	HarborOpenBaoFlows = "mitstack-harbor-openbao-flows"
	// HarborLoginMethod is how a listed repository's run logs in to Harbor: GitHub's token, exchanged at OpenBao.
	HarborLoginMethod = "openbao-jwt"
	// GitHubActionsIssuer issues the token a GitHub Actions run logs in to OpenBao with.
	GitHubActionsIssuer = "https://token.actions.githubusercontent.com"
)

// HarborInputs switch Harbor on: the DNS name it serves at, the bucket it stores layers in, the required resource its
// key Job leases the bucket's key from, which may be the snapshots' own or another, and the repositories that push.
type HarborInputs struct {
	Host, Bucket, Region, Endpoint, LeaseResource string
	Pushers                                       []HarborPusher
	// Resource is the name the block's manifest declares the registry by, which Harbor's CronJobs, Deployments and
	// StatefulSets carry as a label; a plane fills an empty one with its own, for a block that declares no registry.
	Resource string
}

// OnDisk says whether Harbor keeps its layers on the cluster's own disks, holding no bucket at all.
func (in HarborInputs) OnDisk() bool {
	return in.Bucket == "" && in.Region == "" && in.Endpoint == "" && in.LeaseResource == ""
}

// HarborPusher is a GitHub repository, by its numeric id, whose main branch pushes to a Harbor project.
type HarborPusher struct {
	Repository string `json:"repository"`
	Project    string `json:"project"`
}

// LoginAddress is where a listed repository's run logs in: OpenBao, reached at Harbor's host.
func (in HarborInputs) LoginAddress() string {
	return "https://" + in.Host
}

// PushPaths is the Harbor project each listed repository pushes to, as a JSON object keyed by the repository's id.
func (in HarborInputs) PushPaths() (string, error) {
	paths := make(map[string]string, len(in.Pushers))
	for _, p := range in.Pushers {
		paths[p.Repository] = p.Project
	}
	encoded, err := json.Marshal(paths)
	return string(encoded), err
}

var (
	repositoryID      = regexp.MustCompile(`^[1-9][0-9]{0,19}$`)
	harborProjectName = regexp.MustCompile(`^[a-z0-9]+([._-][a-z0-9]+)*$`)
)

// CheckHarborPushers refuses a list Harbor's login cannot serve: a repository by name, a project name Harbor refuses,
// or a repository listed twice.
func CheckHarborPushers(pushers []HarborPusher) error {
	return errors.Join(checkPushers(pushers)...)
}

func checkPushers(pushers []HarborPusher) []error {
	var errs []error
	seen := map[string]bool{}
	for _, p := range pushers {
		if !repositoryID.MatchString(p.Repository) {
			errs = append(errs, fmt.Errorf("the pushing repository %q is no GitHub repository id, which outlives a rename", p.Repository))
		}
		if !harborProjectName.MatchString(p.Project) || len(p.Project) > 255 {
			errs = append(errs, fmt.Errorf("the project %q is no name Harbor takes for a project", p.Project))
		}
		if seen[p.Repository] {
			errs = append(errs, fmt.Errorf("the repository %s is listed twice, and pushes to one project", p.Repository))
		}
		seen[p.Repository] = true
	}
	return errs
}

func (in HarborInputs) projects() (string, error) {
	names := []string{}
	for _, p := range in.Pushers {
		names = append(names, p.Project)
	}
	slices.Sort(names)
	listed, err := json.Marshal(slices.Compact(names))
	return string(listed), err
}

var hostName = regexp.MustCompile(`^([a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]([a-z0-9-]{0,61}[a-z0-9])?$`)

// CheckHarborHost refuses a host Harbor cannot serve at, one that is no DNS name.
func CheckHarborHost(host string) error {
	if !hostName.MatchString(host) || len(host) > 253 {
		return fmt.Errorf("the Harbor host %q is no DNS name", host)
	}
	return nil
}

func (in HarborInputs) validate(s Set, subscription, toolsImage string) error {
	errs := []error{CheckHarborHost(in.Host)}
	if !in.OnDisk() {
		bucketErr, regionErr, endpointErr := CheckBucket(in.Bucket, in.Region, in.Endpoint)
		errs = append(errs, bucketErr, regionErr, endpointErr)
		if in.LeaseResource == "" {
			errs = append(errs, errors.New("the Harbor bucket names no resource to lease its key from"))
		}
	}
	if !subscriptionKey.MatchString(subscription) {
		errs = append(errs, fmt.Errorf("the subscription %q cannot name a prefix in Harbor's bucket", subscription))
	}
	if err := check.LabelValue(in.Resource); err != nil {
		errs = append(errs, fmt.Errorf("the resource of Harbor's Jobs: %w", err))
	}
	if err := check.DigestRef(toolsImage); err != nil {
		errs = append(errs, fmt.Errorf("the tools image of Harbor's Jobs: %w", err))
	}
	for _, needed := range []string{traefikName, "cert-manager", "mitstack-hosting-tls", "external-secrets", "cloudnative-pg"} {
		if !slices.ContainsFunc(s.Served, func(m Manifest) bool { return m.Name == needed }) {
			errs = append(errs, fmt.Errorf("Harbor runs on the hosting set, and the set holds no %s", needed))
		}
	}
	errs = append(errs, checkPushers(in.Pushers)...)
	return errors.Join(errs...)
}

var (
	//go:embed harbor/harbor.yaml
	harborChart []byte
	//go:embed harbor/setup.yaml
	harborSetupTemplate string
	//go:embed harbor/scripts/bucket-key.sh
	harborKeyScript string
	//go:embed harbor/scripts/pull-account.sh
	harborPullScript string
	//go:embed harbor/scripts/check.sh
	harborCheckScript string
	//go:embed harbor/scripts/library.sh
	harborLibraryScript string
	//go:embed harbor/scripts/engine-account.sh
	harborEngineScript string
)

// openBaoPublicPath is a path OpenBao's route at Harbor's host forwards.
type openBaoPublicPath struct{ Path, Type string }

// openBaoPublicPaths are the calls a pushing run makes: its login, its robot's read, and its token's revocation.
var openBaoPublicPaths = []openBaoPublicPath{
	{"/v1/auth/jwt/login", "Exact"}, {"/v1/harbor/creds/", "Prefix"}, {"/v1/auth/token/revoke-self", "Exact"},
}

var harborSetup = tmpl.Must("Harbor's setup", harborSetupTemplate)

// harborPassword is a value Harbor reads from a Secret that the cluster generates, under the key Harbor reads it by.
type harborPassword struct {
	Name, Key, Htpasswd string
	Length, Digits      int
}

// harborPasswords are the Secrets the chart's values name; Harbor's secret key and its parts' shared secrets must be
// sixteen characters long.
var harborPasswords = []harborPassword{
	{Name: "harbor-admin", Key: "HARBOR_ADMIN_PASSWORD", Length: 32, Digits: 8},
	{Name: "harbor-secret-key", Key: "secretKey", Length: 16, Digits: 4},
	{Name: "harbor-core-secret", Key: "secret", Length: 16, Digits: 4},
	{Name: "harbor-xsrf", Key: "CSRF_KEY", Length: 32, Digits: 8},
	{Name: "harbor-jobservice-secret", Key: "JOBSERVICE_SECRET", Length: 16, Digits: 4},
	{Name: "harbor-registry-http", Key: "REGISTRY_HTTP_SECRET", Length: 16, Digits: 4},
	{Name: "harbor-registry-credentials", Key: "REGISTRY_PASSWD", Htpasswd: "harbor_registry_user", Length: 32, Digits: 8},
}

// HarborImages are the images Harbor's pods start, which a cluster running Harbor mirrors.
func HarborImages() []string {
	images, err := Manifest{Name: HarborName, Bytes: slices.Concat(harborChart, []byte("\n---\n"), harborRedisServers)}.Images()
	if err != nil {
		panic(fmt.Sprintf("Harbor's rendered chart names an image the kit cannot read: %v", err))
	}
	refs := make([]string, 0, len(images))
	for _, image := range images {
		refs = append(refs, image.Ref())
	}
	slices.Sort(refs)
	return slices.Compact(refs)
}

// Harbor renders Harbor at in.Host with its bucket or, while in holds none, a volume claim on the cluster's disks, its
// Jobs and, while in lists a pushing repository, the route to OpenBao, and a nil in leaves it off.
func (s Set) Harbor(in *HarborInputs, subscription, toolsImage, platformURL string) ([]Manifest, error) {
	if in == nil {
		return nil, nil
	}
	if err := in.validate(s, subscription, toolsImage); err != nil {
		return nil, err
	}
	projects, err := in.projects()
	if err != nil {
		return nil, err
	}
	var activeSelector map[string]string
	if len(in.Pushers) > 0 {
		if activeSelector, err = openBaoActiveSelector(s); err != nil {
			return nil, err
		}
	}
	issuer, err := url.Parse(GitHubActionsIssuer)
	if err != nil {
		return nil, err
	}
	served, err := servedHarborChart()
	if err != nil {
		return nil, err
	}
	chart := served.chart
	if in.OnDisk() {
		if chart, err = diskHarborChart(); err != nil {
			return nil, err
		}
	}
	sum := sha256.Sum256([]byte(subscription))
	pullHour := binary.BigEndian.Uint16(sum[2:4]) % 12
	data := map[string]any{
		"Namespace":    HarborNamespace,
		"JobNamespace": SnapshotNamespace,
		"Host":         in.Host,
		"Subscription": subscription,
		"Resource":     in.Resource,
		// The minute and hour are the subscription's own, so clusters sharing a bucket or a platform do not all call at once.
		"Minute":        binary.BigEndian.Uint16(sum[:2]) % 60,
		"PullHour":      pullHour,
		"PullHourLater": pullHour + 12,
		"KeyRunHours":   harborKeyRunHours,
		"Image":         toolsImage,
		"OnDisk":        in.OnDisk(),
		"RegistryClaim": harborRegistryClaim,
		"KeySecret":     harborKeySecret,
		"KeyDir":        snapshotKeyDir,
		"TokenSecret":   ReportTokenSecret,
		"BurstLabel":    BurstLabel,
		"Passwords":     harborPasswords,
		"Parts":         []string{"core", "jobservice", "portal", "registry", "trivy"},
		"ScannerHosts":  served.scannerHosts,
		"API":           harborAPI,
		"PullSecret":    HarborPullSecret,
		"PullLabel":     HarborPullLabel,
		"PullReader":    harborPullReader,
		"LoginReader":   map[string]string{"Namespace": SignatureLoginNamespace, "Name": SignatureLoginReader},
		"PullRefresh":   signatureLoginRefresh,
		"KeyJob":        HarborBucketKeyJob,
		"PullJob":       HarborPullAccountJob,
		"CheckJob":      HarborCheckJob,
		"LibraryJob":    HarborLibraryJob,
		"KeySyncJob":    HarborBucketKeySyncJob,
		"PullSyncJob":   HarborPullAccountSyncJob,
		"KeyScript":     harborKeyScript,
		"PullScript":    harborPullScript,
		"CheckScript":   harborCheckScript,
		"LibraryScript": harborLibraryScript,
		// The route to OpenBao renders while a repository pushes, and the engine account Job with Harbor, so that once no
		// repository pushes it deletes the engine's accounts.
		"Pushing":          len(in.Pushers) > 0,
		"Projects":         projects,
		"PublicName":       OpenBaoPublicName,
		"PublicPaths":      openBaoPublicPaths,
		"OpenBaoNamespace": OpenBaoName,
		"ActiveSelector":   activeSelector,
		"ActiveHost":       openBaoActiveHost(),
		"OpenBaoAddress":   OpenBaoActiveAddress,
		"FlowsName":        HarborOpenBaoFlows,
		"IssuerHost":       issuer.Hostname(),
		"EngineJob":        HarborEngineJob,
		"EngineRole":       HarborEngineRole,
		"EngineScript":     harborEngineScript,
	}
	// A sync's Jobs run their CronJobs' pods, writing only what is missing.
	sync := maps.Clone(data)
	sync["KeepExisting"] = true
	if !in.OnDisk() {
		scheduledLease, syncLease, err := in.keyLeases(toolsImage, platformURL)
		if err != nil {
			return nil, err
		}
		endpoint, err := url.Parse(in.Endpoint)
		if err != nil {
			return nil, err
		}
		data["KeyLease"], sync["KeyLease"] = scheduledLease, syncLease
		data["EndpointHost"], sync["EndpointHost"] = endpoint.Hostname(), endpoint.Hostname()
	}
	data["Sync"] = sync
	setup, err := tmpl.Execute(harborSetup, data)
	if err != nil {
		return nil, err
	}
	// The values render a placeholder for each of a cluster's own values, which in has passed the checks for above.
	chart = strings.NewReplacer(
		"harbor.kit-placeholder.invalid", in.Host,
		"https://kit-placeholder-endpoint.invalid", in.Endpoint,
		"kit-placeholder-region", in.Region,
		"kit-placeholder-bucket", in.Bucket,
		"kit-placeholder-subscription", subscription,
	).Replace(chart + "\n---\n" + string(harborRedisServers))
	chart = harborWorkload.ReplaceAllString(chart,
		"${0}    mitstack.dev/subscription: "+subscription+"\n    mitstack.dev/resource: "+in.Resource+"\n")
	// Harbor keeps its data in a PostgreSQL cluster and a Redis, whose instances each elect the one that writes.
	return []Manifest{{Name: HarborName, Path: "components/harbor/harbor.yaml", Votes: true,
		Bytes: slices.Concat(setup, []byte("\n---\n"+chart))}}, nil
}

// harborWorkload is the start of a Deployment or a StatefulSet up to its own labels. Those of its pod template stay as
// rendered, since a change there would replace every running pod.
var harborWorkload = regexp.MustCompile(`(?m)^kind: (?:Deployment|StatefulSet)\nmetadata:\n(?:  (?:name|namespace): .*\n)+  labels:\n`)

// keyLeases are the lease containers of the key Job's scheduled run and of a sync's run, which leases the bucket's key
// from in.LeaseResource.
func (in HarborInputs) keyLeases(toolsImage, platformURL string) (scheduled, sync string, err error) {
	keyLease := Lease{Image: toolsImage, PlatformURL: platformURL, Resource: in.LeaseResource, Mode: "bucket-lease",
		Env:    map[string]string{"LEASE_HOURS": strconv.Itoa(harborLeaseHours), "LEASE_KEY_DIR": snapshotKeyDir},
		Mounts: map[string]string{"bucket-key": snapshotKeyDir}}
	if scheduled, err = keyLease.Container(); err != nil {
		return "", "", err
	}
	// A sync's lease asks for no key while the registry's outlives the next scheduled run by the margin, so a sync
	// neither leases nor restarts the registry while that key still serves past the run that replaces it.
	keyLease.Env = maps.Clone(keyLease.Env)
	keyLease.Env["LEASE_KEY_SECRET"] = HarborNamespace + "/" + harborKeySecret
	keyLease.Env["LEASE_KEY_KEEP_HOURS"] = strconv.Itoa(harborKeepHours)
	if sync, err = keyLease.Container(); err != nil {
		return "", "", err
	}
	return scheduled, sync, nil
}

const registryPolicyName = "mitstack-restrict-image-registries"

// Each registry policy lists the registries it admits after registryListAnchor and names them in its refusal after
// registryMessageAnchor.
const (
	registryListAnchor    = "- name: registries\n    expression: \"["
	registryMessageAnchor = "every container image must come from "
)

// WithHarborRegistry has the registry policies admit a pod's image under the address of the Harbor at host, beside the
// registries every cluster admits, and name that address in their refusal.
func (s Set) WithHarborRegistry(host string) (Set, error) {
	if err := CheckHarborHost(host); err != nil {
		return Set{}, err
	}
	i := slices.IndexFunc(s.Inline, func(m Manifest) bool { return m.Name == registryPolicyName })
	if i < 0 {
		return Set{}, fmt.Errorf("the set holds no %s manifest to admit Harbor's images in", registryPolicyName)
	}
	policy := string(s.Inline[i].Bytes)
	lists, refusals := strings.Count(policy, registryListAnchor), strings.Count(policy, registryMessageAnchor)
	if lists == 0 || lists != refusals {
		return Set{}, fmt.Errorf("the %s manifest holds %d registry lists and %d refusals naming them, so Harbor's address "+
			"cannot join each policy's list and refusal", registryPolicyName, lists, refusals)
	}
	policy = strings.NewReplacer(
		registryListAnchor, registryListAnchor+"'"+host+"/', ",
		registryMessageAnchor, registryMessageAnchor+host+"/, ",
	).Replace(policy)
	s.Inline = slices.Clone(s.Inline)
	s.Inline[i] = Manifest{Name: s.Inline[i].Name, Path: s.Inline[i].Path, Bytes: []byte(policy)}
	return s, nil
}
