// Package robotclustertest settles a robot cluster on fakes of every service it calls, for the kit and its operators.
package robotclustertest

import (
	"bytes"
	"cmp"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/mail"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/capabilities/github/ghapi"
	"github.com/mitstack-eu/block-kit/capabilities/github/landing"
	"github.com/mitstack-eu/block-kit/capabilities/github/landing/landingtest"
	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot"
	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot/robottest"
	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/block-kit/helpers/mailbox"
	"github.com/mitstack-eu/block-kit/helpers/mailbox/mailboxtest"
	"github.com/mitstack-eu/block-kit/observe"
	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane/cloudtest"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/noderollout"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/pools"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/serve"
	"github.com/mitstack-eu/talos-cluster-kit/talossecrets"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
	"github.com/mitstack-eu/talos-cluster-kit/workerimage"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"
)

const (
	// Block is the block id a cluster gets unless the test hands the harness an operator's own Config.
	Block = "test-robot-cluster"
	// App is the app the request names, whose cluster repository is Owner's App-cluster.
	App          = "shop"
	Owner        = "acme"
	hetznerToken = "hetzner-token-for-tests"
	// GitHubToken is the token the request's GitHub connection carries.
	GitHubToken = "github-token-for-tests"
	// rounds bounds the subscribes a cluster gets to read present, each a minute after the last.
	rounds = 240
	// TalosSecretsFile is the file the Talos secrets CronJobs of a cluster that hosts the platform commit, and
	// TalosSecretsMessage what Progress commits as it.
	TalosSecretsFile    = robotcluster.TalosSecretsFile
	TalosSecretsMessage = "-----BEGIN PGP MESSAGE-----\n\ntalos secrets\n-----END PGP MESSAGE-----\n"
)

// WorkerCardDefault is the card the dedicated server's rescue system reads unless a test sets Env.WorkerCard.
const WorkerCardDefault = "02:00:5e:10:00:01"

// ReportsKept is how many of a cluster's newest node reports the platform keeps and answers.
const ReportsKept = 50

// Start is the fake clock's time when a test begins.
var Start = time.Date(2026, 11, 18, 9, 0, 0, 0, time.UTC)

// Env is one subscription's cluster with every client it calls faked, its clock moved by the test.
type Env struct {
	T       *testing.T
	Cluster *robotcluster.Cluster
	Config  robotcluster.Config
	Cloud   *cloudtest.Fake
	Robot   *robottest.Fake
	// Mail is the platform's mailboxes of the subscription, which each helper deposits its step's output in.
	Mail   *mailboxtest.Fake
	GitHub *GitHub
	Argo   *testutil.Cluster
	Now    time.Time
	Sub    string
	Params map[string]string
	Own    map[string]string
	// Bindings are the outputs of each requirement the request binds, by its reference, and BoundSecrets the secrets
	// each one hands over.
	Bindings, BoundSecrets map[string]map[string]string
	// NoRobotLogin sends the Hetzner connection with its Cloud token alone.
	NoRobotLogin bool
	// RobotServers, when set, is the server list the Hetzner connection holds beside its Robot login.
	RobotServers string
	// WorkerBuildHangs keeps the worker image's builder running, as a build that failed leaves it.
	WorkerBuildHangs bool
	// Unenrolled sends no node report and spends no enrolment token, as a cluster that never enrolled with the platform.
	Unenrolled bool
	Reports    []observe.NodeReport
	// Facts are the cluster's newest facts, none until State states one, as a cluster that sends node reports alone.
	Facts Facts
	// Reporting is what sends the cluster's node reports as the fakes progress.
	Reporting Reporting
	// GatewayBoots is how long after its creation a gateway's mirror first answers.
	GatewayBoots time.Duration
	// ProbesStandbys has each node report read the standby addresses too, as a cluster with one gateway's does.
	ProbesStandbys bool
	// WaitingPods is what each later node report says of the cluster's pods, as the report serves them.
	WaitingPods []map[string]any
	// Instances names each component whose Deployments with one instance in each location later node reports read: the
	// instance of a location with no Ready worker but Full, which has room for none, waits for a node, and Argo CD reads
	// the component Progressing, or Degraded under PastDeadline.
	Instances    []string
	Full         string
	PastDeadline bool
	// Images is the image list of each later node report, which lists none while it is nil.
	Images []map[string]any
	// Earlier names the nodes that run an earlier release's machine configuration until their zone's rollout Job runs.
	Earlier map[string]string
	// EarlierTalos names the nodes that run an earlier Talos release than the kit pins until their zone's rollout Job
	// runs.
	EarlierTalos map[string]string
	// Kubelets names the nodes whose kubelet runs another Kubernetes release than the kit pins.
	Kubelets map[string]string
	// HeldBack names the nodes that carry the job isolation hold until their zone's rollout Job runs.
	HeldBack map[string]bool
	// WithoutCrun names the workers of runners that isolate their jobs whose Talos carries no crun extension.
	WithoutCrun map[string]bool
	// Boots is the machine configuration each server created after it is set runs until the next rollout Job, as a server
	// booted from an image an earlier release built does.
	Boots string
	// EtcdDown names the node whose etcd member each later report reads unhealthy.
	EtcdDown string
	// TrackMembers keeps each control-plane node's etcd member and Node object from when its server runs until an etcd
	// removal Job Argo CD holds removes them, as a running cluster does, in place of reading them off the servers.
	TrackMembers bool
	// NotReady names each node each later report reads not Ready.
	NotReady []string
	// HeldDrains names each Cloud worker, by its pool key, whose drain a disruption budget holds: an attempt fails each
	// time its timeout passes, and the Job fails once its last attempt has.
	HeldDrains []string
	// NoJobHealth leaves out of each report the health Argo CD keeps of what an Application applied.
	NoJobHealth bool
	// RolloutRefuses is the message the rollout Job's failed pod leaves as the Job refuses the release and changes no
	// node, as it does for a setting a node takes only at reboot.
	RolloutRefuses string
	// RolloutPastDeadline fails each rollout Job as Kubernetes fails one active past its deadline, which leaves no
	// failed pod's message and changes no node.
	RolloutPastDeadline bool
	// WorkerImageRefuses is the message the worker image Job's failed pod leaves as it orders no builder.
	WorkerImageRefuses string
	// NoOpenBaoInit keeps OpenBao's init Job of a cluster that hosts the platform from committing its file.
	NoOpenBaoInit bool
	// NoTalosSecrets keeps the Talos secrets CronJobs of a cluster that hosts the platform from committing their file.
	NoTalosSecrets bool
	// Sealed names the OpenBao member, of openbao-0 to openbao-2, each later report of a cluster that hosts the platform
	// reads sealed; the report of any other cluster lists no OpenBao member, since it runs none.
	Sealed string
	// AppHealth is the health each read of Argo CD gives the named Application in place of the Healthy the fake keeps.
	AppHealth map[string]string
	// Apps is the health and sync each read of Argo CD gives the named Application, listing one Argo CD does not apply.
	Apps map[string]AppState
	// OnZoneRan runs once the rollout Job of zone has run, for a test to change what later reports read.
	OnZoneRan func(zone string)
	// Failing is each gateway address the reports read not serving.
	Failing []string
	// EditReport changes each report body before ReportNodes sends it.
	EditReport func(report map[string]any)
	// AppRevision is the revision each read of Argo CD gives the named Application in place of main's head.
	AppRevision map[string]string
	Created     []contract.CreatedResource
	// HetznerToken is the token the request's Hetzner connection carries.
	HetznerToken string
	// SealingKeyPEM and SealingCertPEM are the pair the cluster's own Sealed Secrets controller makes, whose
	// certificate each report of a cluster whose autoscaler is on, or whose node report asks for it, carries, unless
	// NoSealingCert leaves it out.
	SealingKeyPEM, SealingCertPEM []byte
	NoSealingCert                 bool
	// WorkerCard is the card the dedicated server's rescue system reads, WorkerCardDefault while empty.
	WorkerCard string
	// WorkerReadFails is why the hardware read of the dedicated server fails, which none does while empty.
	WorkerReadFails string
	// InstallFails, when set, fails each write of the dedicated server after its card matched.
	InstallFails error
	// ImageServerSilent has each write find no answer from its image server, before it touches a disk.
	ImageServerSilent bool
	// HelperSilent has each helper deposit nothing, as one that died before its step ended.
	HelperSilent bool
	// LegacyBIOS has each read find the rescue system booted by legacy BIOS rather than UEFI.
	LegacyBIOS bool
	// Hooks is the handler config of the operator Post sends hooks through, its signing keys the harness's own; while it
	// names no manifest, Post serves the dedicated-server manifest over the cluster.
	Hooks handler.Config
	// Replace is what an upgrade Post sends names to replace, as the platform's replacement sends it.
	Replace []string
	// ArgoBehind holds Argo CD on what it last synced, as one that has not yet read main.
	ArgoBehind bool

	hooks          *hooks
	eventsCallback map[string]string
	mu             sync.Mutex
	// played holds each helper whose step PlayHelpers has run.
	played   map[int64]bool
	installs []InstallCall
	runs     []ImageServerRun
	reads    int
	// written is the dedicated server whose disk holds the worker, zero while none does.
	written int64
	// readsSinceInstall counts the hardware reads after the last install, each of which restarts a node that runs.
	readsSinceInstall int
	// joinsAt is when the written worker's node first joins, the zero time joining as it is written.
	joinsAt time.Time
	// validates counts the validates Validate sent, so each carries its own idempotency key.
	validates int
	events    []string
	instances int
	// booted holds each Cloud server the harness has seen, and jobsHeld each rollout Job Argo CD holds, which runs once,
	// as Argo CD creates it.
	booted   map[int64]bool
	jobsHeld map[string]bool
	zonesRun []string
	// waiting holds each Deployment, as namespace/name, one of whose instances the last report read waiting for a node.
	waiting map[string]bool
	// workerImageJobs holds each worker image Job Argo CD holds, true once it has run.
	workerImageJobs map[string]bool
	// nodesRemoved holds each Cloud worker server whose Node object a removal Job deleted, which no report lists again,
	// and removedRunning whether one ran then, which a kubelet undoes.
	nodesRemoved   map[int64]bool
	removedRunning bool
	members        members
	drains         map[string]heldDrain
	// fewestServing is the fewest etcd members any report read healthy, once servingRead.
	fewestServing int
	servingRead   bool
	// workerZone is the location of the dedicated server the install adopted.
	workerZone string
	// rootAddress is the address the cluster's own Applications read the cluster repository at, empty until the harness
	// hands Argo CD the manifest that holds them, once, as Talos applies it at the cluster's first boot.
	rootAddress string
	// askedJobs holds each report Job playAskedReports has seen, by name.
	askedJobs map[string]askedJob
}

// Option changes the Env before its cluster is built.
type Option func(*Env)

// WithParams adds params to the request.
func WithParams(params map[string]string) Option {
	return func(e *Env) { maps.Copy(e.Params, params) }
}

// WithOperator builds from an operator's own Config, its clients faked; it replaces earlier options.
func WithOperator(cfg robotcluster.Config) Option {
	return func(e *Env) { e.Config = e.faked(cfg) }
}

type keyPair struct{ key, cert []byte }

// sealingPair is minted once for a test binary, since minting an RSA key takes a large part of a cluster's run.
var sealingPair = sync.OnceValues(func() (pair keyPair, err error) {
	pair.key, pair.cert, err = components.NewSealedSecretsKeyPair(Start)
	return pair, err
})

// New is subscription sub's Env, its cluster installing the dedicated server through the fakes.
func New(t *testing.T, sub string, opts ...Option) *Env {
	t.Helper()
	e := &Env{T: t, Now: Start, Sub: sub, Params: map[string]string{"appName": App}, HetznerToken: hetznerToken, played: map[int64]bool{}}
	t.Cleanup(e.forget)
	pair, err := sealingPair()
	require.NoError(t, err)
	e.SealingKeyPEM, e.SealingCertPEM = bytes.Clone(pair.key), bytes.Clone(pair.cert)
	e.Cloud = cloudtest.New(func() time.Time { return e.Now })
	e.Robot = robottest.New(t)
	e.Mail = mailboxtest.New(t, sub)
	e.GitHub = newGitHub(t, func() time.Time { return e.Now })
	e.Argo = testutil.BuildCluster(t, components.HostingPolicies()[0].Bytes)
	e.Config = e.faked(robotcluster.Config{Block: Block, Boundary: "test-boundary", DeclaredSize: 3})
	for _, opt := range opts {
		opt(e)
	}
	e.Cluster = robotcluster.New(e.Config)
	return e
}

// forget drops all the Env holds once every other cleanup of its test has run, since Go keeps a parallel test and its
// cleanups until the package's last test ends.
func (e *Env) forget() {
	*e = Env{}
}

func (e *Env) faked(cfg robotcluster.Config) robotcluster.Config {
	cfg.Now = func() time.Time { return e.Now }
	cfg.CloudAPI = func(string) controlplane.API { return e.Cloud }
	cfg.RobotClient = func(string, string) *robot.Client { return e.Robot.Client() }
	cfg.GitHubClient = e.gitHubAt(e.GitHub.server.URL)
	cfg.NodeReports = e.nodeReports
	e.Facts = Facts{}
	cfg.Facts = e.Facts
	cfg.EnrolledAt = e.enrolledAt
	cfg.Mailboxes = func(_ context.Context, subID string) (robot.Mailboxes, error) {
		return mailbox.Platform{BaseURL: e.Mail.URL, Subscription: subID, Token: e.Mail.Token, HTTPClient: e.Mail.Client()}, nil
	}
	cfg.MintSecrets = testutil.SharedSecrets
	cfg.EmitProgress = func(_ context.Context, detail string) error {
		with(&e.mu, func() { e.events = append(e.events, detail) })
		return nil
	}
	return cfg
}

// gitHubAt makes one operator instance's clients of the GitHub fake at address, which share that instance's pace.
func (e *Env) gitHubAt(address string) func(base, token string) *ghapi.Client {
	// block-kit's default pace sleeps up to a real minute once a test's commits pass GitHub's limit.
	pace := ghapi.NewContentPace(func() time.Time { return e.Now }, func(ctx context.Context, _ time.Duration) error { return ctx.Err() })
	return func(_, token string) *ghapi.Client {
		c := ghapi.NewClient(address, token, e.GitHub.server.Client())
		c.Pace = pace
		return c
	}
}

func with(mu *sync.Mutex, f func()) {
	mu.Lock()
	defer mu.Unlock()
	f()
}

// Desired is the request the platform sends for the subscription now.
func (e *Env) Desired() contract.Desired {
	hetzner := map[string]string{"api_token": e.HetznerToken, "robot_user": robottest.User, "robot_password": robottest.Password}
	if e.NoRobotLogin {
		hetzner = map[string]string{"api_token": e.HetznerToken}
	}
	secrets := map[string]map[string]string{"hetzner": hetzner, "github": {"token": GitHubToken, "owner": Owner}}
	for reference, bound := range e.BoundSecrets {
		secrets[reference] = maps.Clone(bound)
	}
	d := contract.Desired{
		Identity:   contract.Identity{SubscriptionID: e.Sub},
		Params:     maps.Clone(e.Params),
		Secrets:    secrets,
		OwnSecrets: maps.Clone(e.Own),
	}
	if e.RobotServers != "" {
		d.Instances = map[string]contract.InstanceConfig{"hetzner": {Name: "hetzner", Config: map[string]string{"robot_servers": e.RobotServers}}}
	}
	for reference, outputs := range e.Bindings {
		if d.Bindings == nil {
			d.Bindings = map[string]map[string]string{}
		}
		d.Bindings[reference] = maps.Clone(outputs)
	}
	return d
}

// Plane is the control plane of the subscription, read through no API.
func (e *Env) Plane() controlplane.Plane {
	e.T.Helper()
	p, err := e.Cluster.PlaneFor(nil, e.Desired())
	require.NoError(e.T, err, "the subscription's plane")
	return p
}

// ByRole is the servers of the subscription in role r that the Cloud fake holds.
func (e *Env) ByRole(r controlplane.Role) []controlplane.Server {
	return e.Cloud.Selected(e.T, e.Plane().RoleSelector(r))
}

// Ensure sends one subscribe, keeping the own secrets and resources an answer that does not fail carries.
func (e *Env) Ensure() error {
	return e.ensure(context.Background())
}

func (e *Env) ensure(ctx context.Context) error {
	created, own, err := e.Cluster.EnsureResourcesOwning(ctx, e.Desired())
	if err == nil || Waiting(err) {
		if e.Own == nil {
			e.Own = map[string]string{}
		}
		maps.Copy(e.Own, own)
		e.Created = created
	}
	return err
}

// Waiting is whether err asks the platform to call again.
func Waiting(err error) bool {
	var w *handler.Waiting
	return errors.As(err, &w)
}

// Observe reads the cluster, failing the test on an error.
func (e *Env) Observe() contract.Observation {
	e.T.Helper()
	obs, err := e.Cluster.Observe(context.Background(), e.Desired())
	require.NoError(e.T, err, "the observe")
	return obs
}

// ObservePresent observes the cluster and requires it to read present.
func (e *Env) ObservePresent(when string) contract.Observation {
	e.T.Helper()
	obs := e.Observe()
	require.Equal(e.T, contract.Present, obs.State, "the cluster %s: %s", when, obs.StatusDetail)
	return obs
}

// Settle sends a subscribe a minute as the fakes progress, until a refusal or the cluster reads present.
func (e *Env) Settle() (contract.Observation, error) {
	e.T.Helper()
	for range rounds {
		if err := e.Ensure(); err != nil && !Waiting(err) {
			return e.Observe(), err
		}
		e.Now = e.Now.Add(time.Minute)
		e.Progress()
		if obs := e.Observe(); obs.State == contract.Present {
			return obs, nil
		}
	}
	e.T.Fatalf("the cluster read present after none of %d subscribes: %s", rounds, e.Observe().StatusDetail)
	return contract.Observation{}, nil
}

// SettlePresent is Settle of a cluster that must read present without a refusal.
func (e *Env) SettlePresent() contract.Observation {
	e.T.Helper()
	obs, err := e.Settle()
	require.NoError(e.T, err, "the subscribes to present: %s", obs.StatusDetail)
	return obs
}

// Progress plays what the builders, the install, Argo CD, Robot and the nodes do while the platform waits.
func (e *Env) Progress() {
	e.Cloud.Advance(10*time.Minute, 3*time.Minute)
	e.Robot.Settle()
	e.listNetworksOnVSwitches()
	if e.WorkerBuildHangs {
		for _, builder := range e.ByRole(controlplane.RoleWorkerBuilder) {
			e.Cloud.Servers[builder.ID].Status = controlplane.ServerRunning
		}
	}
	if e.gatewayHolds() {
		e.PlayHelpers()
	}
	if _, held := e.GitHub.RepoFiles(e.Repo())[robotcluster.OpenBaoInitFile]; e.Params[robotcluster.ParamHostsPlatform] == "true" && e.GitHub.Exists(e.Repo()) && !held && !e.NoOpenBaoInit {
		e.GitHub.Plant(e.Repo(), robotcluster.OpenBaoInitFile, "-----BEGIN PGP MESSAGE-----\n\n-----END PGP MESSAGE-----\n")
	}
	e.syncArgo()
	if _, held := e.GitHub.RepoFiles(e.Repo())[TalosSecretsFile]; e.holdsTalosSecretsCronJobs() && !held && !e.NoTalosSecrets {
		e.GitHub.Plant(e.Repo(), TalosSecretsFile, TalosSecretsMessage)
	}
	if !e.Unenrolled && len(e.ByRole(controlplane.RoleNode)) == len(e.Plane().NodeLocations()) {
		e.reportDue()
	}
}

// listNetworksOnVSwitches has Robot list each Cloud network on the vSwitch the network has a subnet for.
func (e *Env) listNetworksOnVSwitches() {
	for _, v := range e.VSwitches() {
		for id, n := range e.Cloud.Networks {
			if _, coupled := n.VSwitchSubnets[v.ID]; coupled && !slices.Contains(v.CloudNetworks, id) {
				e.Robot.CoupleVSwitch(v.ID, id)
			}
		}
	}
}

// holdsTalosSecretsCronJobs is whether Argo CD holds both Talos secrets CronJobs, which commit the Talos secrets file.
func (e *Env) holdsTalosSecretsCronJobs() bool {
	for _, name := range []string{talossecrets.SealName, talossecrets.PushName} {
		if e.Argo.Object(testutil.ObjectRef{Group: "batch", Kind: "CronJob", Namespace: components.DeployKeyNamespace, Name: name}) == nil {
			return false
		}
	}
	return e.GitHub.Exists(e.Repo())
}

func (e *Env) gatewayHolds() bool {
	gw := controlplane.ServersIn(e.ByRole(controlplane.RoleGateway), controlplane.GatewayLocation)
	networks, err := e.Cloud.ListNetworks(context.Background(), e.Plane().Selector())
	return err == nil && len(gw) == 1 && len(networks) == 1 && gw[0].Holds(networks[0].ID, controlplane.GatewayAddress)
}

func (e *Env) card() string { return cmp.Or(e.WorkerCard, WorkerCardDefault) }

var (
	helperArgsRe = regexp.MustCompile(`bash -s -- ([^<\n]*) <`)
	helperURLRe  = regexp.MustCompile(`'(https?://[^']+)'`)
)

// PlayHelpers runs the step of each helper standing that has not run, depositing what the rescue script would print in
// its mailbox, as the helper's cloud-init does; a helper with no user data, which a test made itself, runs nothing, and
// one that the server has not let in ten minutes after its creation deposits the failed login.
func (e *Env) PlayHelpers() {
	e.T.Helper()
	for _, h := range e.Helpers() {
		if e.played[h.ID] {
			continue
		}
		userData := e.Cloud.UserData[h.ID]
		if e.HelperSilent || userData == "" {
			e.played[h.ID] = true
			continue
		}
		letIn := e.letsIn(h)
		if !letIn && e.Now.Before(h.Created.Add(10*time.Minute)) {
			continue
		}
		e.played[h.ID] = true
		args := helperArgsRe.FindStringSubmatch(userData)
		urls := helperURLRe.FindAllStringSubmatch(userData, -1)
		require.NotNil(e.T, args, "helper %d's user data runs no rescue step", h.ID)
		require.NotEmpty(e.T, urls, "helper %d's user data names no upload address", h.ID)
		upload := urls[len(urls)-1][1]
		box := upload[strings.LastIndex(upload, "/")+1:]
		answer := "exit 255\nssh: connect to host port 22: Connection timed out\n"
		if letIn {
			answer = e.runStep(h, strings.Fields(args[1]))
		}
		require.NoError(e.T, e.Mail.Deposit(box, []byte(answer)), "helper %d's deposit", h.ID)
	}
}

func (e *Env) letsIn(h controlplane.Server) bool {
	server := e.helped()
	return e.Robot.State(server).Booted == "rescue" && slices.ContainsFunc(e.Robot.Firewall(server).Input, func(r robot.Rule) bool {
		return r.SrcIP == h.PublicIPv4+"/32" && r.DstPort == "22" && r.Action == "accept"
	})
}

// helped is the dedicated server a helper works on, which the network still records once an Update names none.
func (e *Env) helped() int64 {
	server, err := strconv.ParseInt(cmp.Or(e.Params[robotcluster.ParamRobotServer], e.Network().Labels[robotcluster.KeyWorkerServer]), 10, 64)
	require.NoError(e.T, err, "the dedicated server a helper works on")
	return server
}

// Helpers are the helper Cloud servers of the subscription that stand.
func (e *Env) Helpers() []controlplane.Server {
	return e.Cloud.Selected(e.T, robotcluster.HelperSelector(e.Config.Block, e.Sub))
}

// LeaveHelper stands a helper of subscription sub behind its firewall, as a lost call leaves one, and is its server.
func (e *Env) LeaveHelper(sub string) int64 {
	e.T.Helper()
	labels := map[string]string{controlplane.KeyBlock: e.Config.Block, robotcluster.KeyHelperOf: sub, controlplane.KeyRole: string(robotcluster.RoleHelper)}
	fw, err := e.Cloud.CreateFirewall(context.Background(), controlplane.FirewallSpec{Name: sub + "-helper", Labels: labels})
	require.NoError(e.T, err)
	servers, err := e.Cloud.CreateServers(context.Background(), controlplane.ServerSpec{Name: sub + "-helper", ServerType: "cx23", Location: "hel1",
		Image: robotcluster.HelperImage, FirewallIDs: []int64{fw.ID}, PublicIPv4: true, Labels: labels})
	require.NoError(e.T, err)
	return servers[0].ID
}

// runStep is what the rescue script prints, after its exit status, for args run from helper h.
func (e *Env) runStep(h controlplane.Server, args []string) string {
	if args[0] == "read" {
		with(&e.mu, func() { e.reads, e.readsSinceInstall = e.reads+1, e.readsSinceInstall+1 })
		if e.WorkerReadFails != "" {
			return "exit 1\nrescue: " + e.WorkerReadFails + "\n"
		}
		efi := "yes"
		if e.LegacyBIOS {
			efi = "no"
		}
		return "exit 0\nefi " + efi + "\nmac " + e.card() + "\ndisk nvme0n1 S000TESTDISK1 512110190592\n"
	}
	require.Len(e.T, args, 8, "the write's arguments")
	with(&e.mu, func() {
		e.installs, e.readsSinceInstall = append(e.installs, InstallCall{Args: args, ImageServer: args[4]}), 0
	})
	switch {
	case !strings.EqualFold(args[7], e.card()):
		return fmt.Sprintf("exit 65\nrescue: the server's card reads %s now and %s when the image was built for it\n", e.card(), args[7])
	case e.ImageServerSilent:
		return "exit 75\nrescue: https://" + args[4] + ":" + args[5] + "/image.raw gave no answer, so no disk was touched\n"
	case e.InstallFails != nil:
		return "exit 1\nrescue: " + e.InstallFails.Error() + "\n"
	}
	server := e.helped()
	with(&e.mu, func() { e.workerZone, e.written = h.Location, server })
	return "exit 0\nrescue: wrote the image to /dev/nvme0n1\n"
}

// Installed counts the installs of the dedicated server.
func (e *Env) Installed() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.installs)
}

// Reads counts the hardware reads of the dedicated server.
func (e *Env) Reads() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.reads
}

// workerWritten is whether an install wrote the dedicated server's worker and it has booted its disk, so it runs as a node.
func (e *Env) workerWritten() bool {
	e.mu.Lock()
	server, booted := e.written, !e.Now.Before(e.joinsAt)
	e.mu.Unlock()
	return server != 0 && booted && e.Robot.State(server).Booted == "disk"
}

// WorkerJoinsIn has the written worker boot for d from now, as a server does after its write, so no report before then
// lists it.
func (e *Env) WorkerJoinsIn(d time.Duration) {
	with(&e.mu, func() { e.joinsAt = e.Now.Add(d) })
}

// LoseWrite leaves the dedicated server's worker unwritten, as a write that died before its image reached the disk
// does, so no later node report lists it.
func (e *Env) LoseWrite() {
	with(&e.mu, func() { e.written = 0 })
}

// Restart builds the cluster again from its Config, as the operator's process restarting does.
func (e *Env) Restart() {
	e.Cluster, e.hooks = robotcluster.New(e.Config), nil
}

// BuildSuccessor creates a running successor to the gateway old, joined at the first standby address, as a succession
// builds one while old keeps serving.
func (e *Env) BuildSuccessor(old controlplane.Server) controlplane.Server {
	e.T.Helper()
	labels := maps.Clone(old.Labels)
	labels[controlplane.KeyGatewaySucceeds] = fmt.Sprint(old.ID)
	created, err := e.Cloud.CreateServers(context.Background(), controlplane.ServerSpec{
		Name: old.Name + "-next", ServerType: old.ServerType, Location: old.Location, Labels: labels,
		FirewallIDs: old.FirewallIDs, PublicIPv4: true,
	})
	require.NoError(e.T, err)
	require.NoError(e.T, e.Cloud.AttachServerToNetwork(context.Background(), created[0].ID, e.Network().ID, controlplane.GatewayStandbys[0]))
	e.Cloud.Servers[created[0].ID].Status = controlplane.ServerRunning
	return created[0]
}

// MoveGatewayAddress detaches the gateway old from the network and gives successor old's gateway address as an alias,
// as a succession moves it once a node report reads the successor serving.
func (e *Env) MoveGatewayAddress(old, successor controlplane.Server) {
	e.T.Helper()
	network := e.Network().ID
	require.NoError(e.T, e.Cloud.DetachServerFromNetwork(context.Background(), old.ID, network))
	require.NoError(e.T, e.Cloud.SetAliasIPs(context.Background(), successor.ID, network, []string{controlplane.GatewayAddresses[old.Location]}))
}

// SyncArgo syncs Argo CD to the cluster repository's main and plays the Jobs it creates, as Argo CD does while the
// platform waits.
func (e *Env) SyncArgo() { e.syncArgo() }

func (e *Env) syncArgo() {
	if e.rootAddress == "" {
		e.rootArgo()
	}
	if e.ArgoBehind {
		return
	}
	files := map[string][]byte{}
	for _, name := range e.Argo.Files() {
		files[name] = nil
	}
	for name, content := range e.GitHub.RepoFiles(e.Repo()) {
		files[name] = []byte(content)
	}
	e.Argo.Commit(files)
	e.Argo.Sync()
	e.boot()
	held := map[string]bool{}
	var ran []string
	for zone, nodes := range e.zones() {
		name := noderollout.JobName(e.Release(), zone)
		if e.Argo.Object(testutil.ObjectRef{Group: "batch", Kind: "Job", Namespace: nodeconfig.TalosAPINamespace, Name: name}) == nil {
			continue
		}
		held[name] = true
		if e.jobsHeld[name] || e.RolloutRefuses != "" || e.RolloutPastDeadline {
			continue
		}
		for _, node := range nodes {
			delete(e.Earlier, node)
			delete(e.EarlierTalos, node)
			delete(e.Kubelets, node)
			delete(e.HeldBack, node)
		}
		ran = append(ran, zone)
	}
	e.jobsHeld = held
	for _, zone := range controlplane.Locations {
		if slices.Contains(ran, zone) {
			with(&e.mu, func() { e.zonesRun = append(e.zonesRun, zone) })
			if e.OnZoneRan != nil {
				e.OnZoneRan(zone)
			}
		}
	}
	e.runWorkerImageJobs(files)
	e.playMembers(files)
	e.holdDrains(files)
	for path, content := range files {
		if !pools.IsRemovalPath(path) || !strings.Contains(path, "remove-node") {
			continue
		}
		for _, job := range testutil.Kind(testutil.Documents(e.T, content), "Job") {
			env := containerEnv(testutil.Field(e.T, job, "spec", "template", "spec").(map[string]any), "containers")
			e.removeNodeObject(env["NODE"], env["LISTED_AT"])
		}
	}
}

// removeNodeObject deletes the Node object of each Cloud worker server called name that stands now, and leaves a
// running one, whose kubelet reports now, when its removal Job names an earlier time in listedAt.
func (e *Env) removeNodeObject(name, listedAt string) {
	for _, s := range e.ByRole(pools.RoleCloudWorker) {
		if s.Name != name || e.nodesRemoved[s.ID] {
			continue
		}
		if listedAt != "" && s.Status == controlplane.ServerRunning && e.Now.UTC().Format(time.RFC3339) > listedAt {
			continue
		}
		if e.nodesRemoved == nil {
			e.nodesRemoved = map[int64]bool{}
		}
		e.nodesRemoved[s.ID] = true
		e.removedRunning = e.removedRunning || s.Status == controlplane.ServerRunning
	}
}

// runWorkerImageJobs runs each worker image Job Argo CD holds once, as Argo CD creates it: it reads the control plane's
// configuration, renders the builder's user data and orders the builder, as the Job's containers do, unless
// WorkerImageRefuses fails it.
func (e *Env) runWorkerImageJobs(files map[string][]byte) {
	held := map[string]bool{}
	for path, content := range files {
		dedicated := workerimage.IsDedicatedPath(path)
		if !workerimage.IsPath(path) && !dedicated || content == nil {
			continue
		}
		docs := testutil.Documents(e.T, content)
		name := testutil.Field(e.T, testutil.Kind(docs, "Job")[0], "metadata", "name").(string)
		if e.Argo.Object(testutil.ObjectRef{Group: "batch", Kind: "Job", Namespace: nodeconfig.TalosAPINamespace, Name: name}) == nil {
			continue
		}
		held[name] = e.workerImageJobs[name]
		if held[name] || e.WorkerImageRefuses != "" {
			continue
		}
		pod := testutil.Field(e.T, testutil.Kind(docs, "Job")[0], "spec", "template", "spec").(map[string]any)
		render, create := containerEnv(pod, "initContainers"), containerEnv(pod, "containers")
		if dedicated {
			e.recordImageServerRun(render)
			userData, pin, err := workerimage.RenderDedicated(e.controlPlaneConfiguration(), workerimage.DedicatedImage{
				Release: render["RELEASE"], Profile: render["PROFILE"], Box: render["BOX"], Extensions: strings.Fields(render["EXTENSIONS"]),
			}, e.Now)
			require.NoError(e.T, err, "the image server Job's render")
			_, err = workerimage.CreateImageServer(context.Background(), e.Cloud, create["ORDER"], userData, pin)
			require.NoError(e.T, err, "the image server Job's create")
			held[name] = true
			continue
		}
		userData, err := workerimage.Render(e.controlPlaneConfiguration(), render["CONFIG_NAME"], render["PROFILE"])
		require.NoError(e.T, err, "the worker image Job's render")
		_, err = workerimage.Create(context.Background(), e.Cloud, create["ORDER"], userData)
		require.NoError(e.T, err, "the worker image Job's create")
		held[name] = true
	}
	e.workerImageJobs = held
}

// containerEnv is each environment variable set by value of the first container of list in pod, by its name.
func containerEnv(pod map[string]any, list string) map[string]string {
	env := map[string]string{}
	containers, _ := pod[list].([]any)
	if len(containers) == 0 {
		return env
	}
	entries, _ := containers[0].(map[string]any)["env"].([]any)
	for _, v := range entries {
		entry := v.(map[string]any)
		if value, ok := entry["value"].(string); ok {
			env[entry["name"].(string)] = value
		}
	}
	return env
}

// controlPlaneConfiguration is the configuration the control-plane nodes run, which the first builder imaged was given,
// or the first one created while none is.
func (e *Env) controlPlaneConfiguration() []byte {
	e.T.Helper()
	for _, snapshot := range slices.Sorted(maps.Keys(e.Cloud.ImagedFrom)) {
		if from := e.Cloud.ImagedFrom[snapshot]; from.Labels[controlplane.KeyRole] == string(controlplane.RoleBuilder) {
			return e.builderConfiguration(e.Cloud.UserData[from.ID])
		}
	}
	return e.builderConfiguration(e.Cloud.SpecFor(e.T, controlplane.RoleBuilder).UserData)
}

// builderConfiguration is the machine configuration that the user data of a builder has its image embed.
func (e *Env) builderConfiguration(data string) []byte {
	e.T.Helper()
	var userData struct {
		WriteFiles []struct {
			Path     string `yaml:"path"`
			Content  string `yaml:"content"`
			Encoding string `yaml:"encoding"`
		} `yaml:"write_files"`
	}
	require.NoError(e.T, yaml.Unmarshal([]byte(data), &userData))
	for _, f := range userData.WriteFiles {
		if f.Path != controlplane.BuilderConfigPath {
			continue
		}
		zipped, err := base64.StdEncoding.DecodeString(f.Content)
		require.NoError(e.T, err, "the base64 of the builder's configuration")
		r, err := gzip.NewReader(bytes.NewReader(zipped))
		require.NoError(e.T, err, "the gzip of the builder's configuration")
		config, err := io.ReadAll(r)
		require.NoError(e.T, err, "the gzip of the builder's configuration")
		return config
	}
	require.FailNow(e.T, "the builder's user data holds no machine configuration")
	return nil
}

// zones is the running nodes of each zone, by the location of the server each runs on, the Robot worker once installed.
func (e *Env) zones() map[string][]string {
	zones := map[string][]string{}
	for _, s := range append(e.ByRole(controlplane.RoleNode), e.ByRole(controlplane.RoleCloudWorker)...) {
		if s.Status == controlplane.ServerRunning {
			zones[s.Location] = append(zones[s.Location], s.Name)
		}
	}
	if e.workerWritten() {
		zones[e.workerZone] = append(zones[e.workerZone], e.Plane().Name("worker"))
	}
	return zones
}

// rootArgo builds Argo CD again from the hosting policies and the manifest of the cluster's own Applications the builder's
// configuration carries, once the plane has created a builder, so Argo CD opens only the address the build gives it.
func (e *Env) rootArgo() {
	manifest := e.builtApplications()
	if manifest == nil {
		return
	}
	e.Argo = testutil.BuildCluster(e.T, components.HostingPolicies()[0].Bytes, manifest)
	for _, app := range testutil.Kind(testutil.Documents(e.T, manifest), "Application") {
		address, _ := testutil.Field(e.T, app, "spec", "source", "repoURL").(string)
		require.NotEmpty(e.T, address, "the address the build's Application %v reads", testutil.Field(e.T, app, "metadata", "name"))
		require.Contains(e.T, []string{"", address}, e.rootAddress, "the addresses the build's Applications read")
		e.rootAddress = address
	}
}

// RootAddress is the address the cluster's own Applications read the cluster repository at, as the build renders them,
// set at the first Argo CD sync after the plane creates a builder.
func (e *Env) RootAddress() string { return e.rootAddress }

// builtApplications is the inline manifest of the builder's configuration that holds Applications, read from the
// builder's create request, or nil before the plane creates a builder.
func (e *Env) builtApplications() []byte {
	i := slices.IndexFunc(e.Cloud.ServerSpecs, func(s controlplane.ServerSpec) bool {
		return controlplane.Role(s.Labels[controlplane.KeyRole]) == controlplane.RoleBuilder
	})
	if i < 0 {
		return nil
	}
	var held [][]byte
	for _, inline := range testutil.Kind(builderConfiguration(e.T, e.Cloud.ServerSpecs[i].UserData), "KubeInlineManifestConfig") {
		manifest := []byte(testutil.Field(e.T, inline, "manifest").(string))
		if len(testutil.Kind(testutil.Documents(e.T, manifest), "Application")) > 0 {
			held = append(held, manifest)
		}
	}
	require.Len(e.T, held, 1, "the inline manifests of the builder's configuration that hold an Application")
	return held[0]
}

// BuiltManifests is each inline manifest of the builder's configuration, read from the builder's create request.
func (e *Env) BuiltManifests() [][]byte {
	spec := e.Cloud.SpecFor(e.T, controlplane.RoleBuilder)
	var manifests [][]byte
	for _, inline := range testutil.Kind(builderConfiguration(e.T, spec.UserData), "KubeInlineManifestConfig") {
		manifests = append(manifests, []byte(testutil.Field(e.T, inline, "manifest").(string)))
	}
	return manifests
}

// builderConfiguration is the documents of the file the builder's cloud-config writes with the inline manifests,
// decompressed as cloud-init does.
func builderConfiguration(t *testing.T, userData string) []map[string]any {
	t.Helper()
	for _, written := range testutil.Field(t, testutil.Documents(t, []byte(userData))[0], "write_files").([]any) {
		file, _ := written.(map[string]any)
		text, ok := file["content"].(string)
		if !ok {
			continue
		}
		content := []byte(text)
		if file["encoding"] == serve.GzipBase64 {
			content = gunzipped(t, content)
		}
		if bytes.Contains(content, []byte("kind: KubeInlineManifestConfig")) {
			return testutil.Documents(t, content)
		}
	}
	require.FailNow(t, "the builder's cloud-config writes no file of inline manifests")
	return nil
}

func gunzipped(t *testing.T, encoded []byte) []byte {
	t.Helper()
	zipped, err := base64.StdEncoding.DecodeString(string(encoded))
	require.NoError(t, err, "the base64 of a gzipped file")
	r, err := gzip.NewReader(bytes.NewReader(zipped))
	require.NoError(t, err, "the gzip of a gzipped file")
	plain, err := io.ReadAll(r)
	require.NoError(t, err, "the gzip of a gzipped file")
	return plain
}

// GatewayCloudConfig is the kit's cloud-config in a gateway's user data, decompressed as cloud-init does.
func GatewayCloudConfig(t *testing.T, userData string) string {
	t.Helper()
	msg, err := mail.ReadMessage(strings.NewReader(userData))
	require.NoError(t, err, "the gateway's user data as a MIME message")
	_, params, err := mime.ParseMediaType(msg.Header.Get("Content-Type"))
	require.NoError(t, err, "the user data's content type")
	part, err := multipart.NewReader(msg.Body, params["boundary"]).NextPart()
	require.NoError(t, err, "the user data's first part")
	require.Equal(t, "application/gzip", part.Header.Get("Content-Type"), "the kit part's content type")
	encoded, err := io.ReadAll(part)
	require.NoError(t, err, "the kit part")
	return string(gunzipped(t, encoded))
}

// boot gives each Cloud server the harness has not seen yet the machine configuration Boots names.
func (e *Env) boot() {
	if e.booted == nil {
		e.booted = map[int64]bool{}
	}
	for _, s := range append(e.ByRole(controlplane.RoleNode), e.ByRole(controlplane.RoleCloudWorker)...) {
		if !e.booted[s.ID] && e.Boots != "" {
			if e.Earlier == nil {
				e.Earlier = map[string]string{}
			}
			e.Earlier[s.Name] = e.Boots
		}
		e.booted[s.ID] = true
	}
}

// ReportNodes sends a report naming each node and Cloud worker Ready once running, the Robot worker once installed,
// each with the release its machine configuration names, each node's etcd member, and each gateway passing once it
// runs at its address.
func (e *Env) ReportNodes() {
	e.T.Helper()
	e.SendReport(e.Report())
}

// workerExtensions are the Talos extensions worker name runs: crun, which an install gives each worker of runners that
// isolate their jobs, or none.
func (e *Env) workerExtensions(name string) []string {
	e.T.Helper()
	runners := e.Plane().Runners
	if runners == nil || !runners.IsolateJobs || e.WithoutCrun[name] {
		return []string{}
	}
	return []string{"crun"}
}

// Report is the body ReportNodes sends now, for a test to change before SendReport sends it.
func (e *Env) Report() map[string]any {
	e.T.Helper()
	e.boot()
	e.playMembers(nil)
	var nodes, members []map[string]any
	add := func(name, zone string, ready bool) {
		node := map[string]any{"name": name, "ready": ready && !slices.Contains(e.NotReady, name), "machineConfig": e.machineConfigOf(name), "zone": zone,
			"talosVersion": cmp.Or(e.EarlierTalos[name], tools.Pin("TALOS_VERSION")), "kubeletVersion": cmp.Or(e.Kubelets[name], tools.Pin("KUBERNETES_VERSION"))}
		if e.HeldBack[name] {
			node["taints"] = []map[string]any{{"key": nodeconfig.JobIsolationHold, "effect": "NoSchedule"}}
		}
		nodes = append(nodes, node)
	}
	if e.TrackMembers {
		members = e.trackedNodes(add)
	}
	for _, s := range e.ByRole(controlplane.RoleNode) {
		if !e.TrackMembers {
			add(s.Name, s.Location, s.Status == controlplane.ServerRunning)
			members = append(members, map[string]any{"id": testutil.NodeHolder{Server: s.ID}.MemberID(), "hostname": s.Name, "healthy": s.Status == controlplane.ServerRunning && s.Name != e.EtcdDown})
		}
	}
	for _, node := range nodes {
		node["controlPlane"], node["extensions"] = true, []string{}
	}
	controlPlane := len(nodes)
	serving := len(slices.DeleteFunc(slices.Clone(members), func(m map[string]any) bool { return m["healthy"] != true }))
	if !e.servingRead || serving < e.fewestServing {
		e.fewestServing, e.servingRead = serving, true
	}
	for _, s := range e.ByRole(controlplane.RoleCloudWorker) {
		if !e.nodesRemoved[s.ID] {
			add(s.Name, s.Location, s.Status == controlplane.ServerRunning)
		}
	}
	if e.workerWritten() {
		add(e.Plane().Name("worker"), e.workerZone, true)
	}
	for _, node := range nodes[controlPlane:] {
		node["extensions"] = e.workerExtensions(node["name"].(string))
	}
	var gateways []map[string]any
	var probed []string
	for _, loc := range e.Plane().NodeLocations() {
		probed = append(probed, controlplane.GatewayAddresses[loc])
	}
	if e.ProbesStandbys {
		probed = append(probed, controlplane.GatewayStandbys[:]...)
	}
	for _, addr := range probed {
		gateways = append(gateways, map[string]any{"address": addr, "passed": e.gatewayServes(addr), "reason": "no answer within 5s", "probedAt": e.Now.UTC().Format(time.RFC3339Nano)})
	}
	openBao := []map[string]any{}
	if e.Params[robotcluster.ParamHostsPlatform] == "true" {
		for i := range 3 {
			name := fmt.Sprintf("openbao-%d", i)
			openBao = append(openBao, map[string]any{"name": name, "initialized": true, "sealed": name == e.Sealed})
		}
	}
	report := map[string]any{"subscriptionId": e.Sub, "nodes": nodes, "etcd": map[string]any{"members": members},
		"openbao": map[string]any{"members": openBao}, "gateways": gateways, "images": []map[string]any{}}
	if e.Images != nil {
		report["images"] = e.Images
	}
	if (e.Config.Autoscaler || e.readsSealingCertificate()) && !e.NoSealingCert {
		report["sealingCertificate"] = string(e.SealingCertPEM)
	}
	pods := e.WaitingPods
	if e.RolloutRefuses != "" && len(e.jobsHeld) > 0 {
		node := e.ByRole(controlplane.RoleNode)[0].Name
		pods = slices.Clone(pods)
		for _, job := range slices.Sorted(maps.Keys(e.jobsHeld)) {
			pods = append(pods, map[string]any{
				"namespace": nodeconfig.TalosAPINamespace, "name": job + "-r7k2q", "node": node,
				"phase": "Failed", "containers": []map[string]any{{"message": e.RolloutRefuses}},
			})
		}
	}
	if e.WorkerImageRefuses != "" && len(e.workerImageJobs) > 0 {
		node := e.ByRole(controlplane.RoleNode)[0].Name
		pods = slices.Clone(pods)
		for _, job := range slices.Sorted(maps.Keys(e.workerImageJobs)) {
			pods = append(pods, map[string]any{
				"namespace": nodeconfig.TalosAPINamespace, "name": job + "-w4p9x", "node": node,
				"phase": "Failed", "containers": []map[string]any{{"message": e.WorkerImageRefuses}},
			})
		}
	}
	if nodes := e.ByRole(controlplane.RoleNode); len(e.drains) > 0 && len(nodes) > 0 {
		if failed := e.failedDrainPods(nodes[0].Name); len(failed) > 0 {
			pods = append(slices.Clone(pods), failed...)
		}
	}
	if pods != nil {
		report["pods"] = pods
	}
	e.playInstances(report)
	if e.EditReport != nil {
		e.EditReport(report)
	}
	return report
}

// readsSealingCertificate is whether Argo CD holds a node report that asks for the Sealed Secrets certificate.
func (e *Env) readsSealingCertificate() bool {
	for _, content := range e.GitHub.RepoFiles(e.Repo()) {
		if strings.Contains(content, "READ_SEALING_CERTIFICATE") {
			return true
		}
	}
	return false
}

// isWorkerImageJob is whether Argo CD holds the worker image Job called name.
func (e *Env) isWorkerImageJob(name string) bool {
	_, held := e.workerImageJobs[name]
	return held
}

// SendReport adds report to the node reports the cluster reads, received now and, unless the cluster reports at each
// Progress, carrying what Argo CD holds now, so nothing that happens later is read from it.
func (e *Env) SendReport(report map[string]any) {
	e.T.Helper()
	if e.Reporting != ReportsEachProgress {
		argocd, err := e.argoCD()
		require.NoError(e.T, err)
		report["argocd"] = argocd
	}
	body, err := json.Marshal(report)
	require.NoError(e.T, err)
	e.Reports = append(e.Reports, observe.NodeReport{ReceivedAt: e.Now, Body: body})
}

// Facts are a cluster's newest facts by name, answered as the platform answers them.
type Facts map[string]contract.Fact

func (f Facts) Fact(_ context.Context, ask observe.FactAsk) (contract.Fact, error) {
	fact, stated := f[ask.Name]
	switch {
	case !stated:
		return contract.Fact{}, &observe.FactNotReadError{Source: ask.Source, Name: ask.Name, Reason: observe.FactNeverStated}
	case fact.At.Before(ask.NotBefore):
		return contract.Fact{}, &observe.FactNotReadError{Source: ask.Source, Name: ask.Name, Reason: observe.FactTooOld, At: fact.At}
	}
	return fact, nil
}

// State has the cluster state value as its fact called name, read now.
func (e *Env) State(name string, value any) {
	e.T.Helper()
	raw, err := json.Marshal(value)
	require.NoError(e.T, err)
	e.Facts[name] = contract.Fact{Name: name, Value: raw, At: e.Now}
}

// Release is what a node's machine configuration names once it runs this kit release's.
func (e *Env) Release() string {
	e.T.Helper()
	release, err := noderollout.Release(tools.Image)
	require.NoError(e.T, err)
	return release
}

// machineConfigOf is the release node name runs: the earlier one it was set to until Argo CD runs the rollout Job.
func (e *Env) machineConfigOf(name string) string {
	if earlier, ok := e.Earlier[name]; ok {
		return earlier
	}
	return e.Release()
}

// enrolledAt reads a cluster as enrolled when its first node report arrived, as the report's credentials come from the
// enrolment.
func (e *Env) enrolledAt(context.Context, contract.Desired, string) (*time.Time, error) {
	if len(e.Reports) == 0 {
		return nil, nil
	}
	at := e.Reports[0].ReceivedAt
	return &at, nil
}

func (e *Env) nodeReports(context.Context, contract.Desired, string) ([]observe.NodeReport, error) {
	argocd, err := e.argoCD()
	if err != nil {
		return nil, err
	}
	kept := e.Reports[max(0, len(e.Reports)-ReportsKept):]
	out := make([]observe.NodeReport, 0, len(kept))
	for _, r := range kept {
		var body map[string]json.RawMessage
		if err := json.Unmarshal(r.Body, &body); err != nil {
			return nil, err
		}
		if body["argocd"] == nil {
			body["argocd"] = argocd
		}
		r.Body, _ = json.Marshal(body)
		out = append(out, r)
	}
	return out, nil
}

// argoCD is Argo CD's state with the health it keeps of each object an Application applied, a Job completed, since the
// harness runs a Job as Argo CD creates it, unless RolloutRefuses fails it or NoJobHealth leaves its health out.
func (e *Env) argoCD() (json.RawMessage, error) {
	var state struct {
		ArgoCD struct {
			Applications []map[string]any `json:"applications"`
		} `json:"argocd"`
	}
	if err := json.Unmarshal(e.Argo.Report(), &state); err != nil {
		return nil, err
	}
	head := ""
	if e.GitHub.Exists(e.Repo()) {
		head = e.GitHub.Head(e.Repo())
	}
	for _, app := range state.ArgoCD.Applications {
		if health, ok := e.AppHealth[fmt.Sprint(app["name"])]; ok {
			app["health"] = health
		}
		app["revision"] = cmp.Or(e.AppRevision[fmt.Sprint(app["name"])], head)
		if s, ok := e.Apps[fmt.Sprint(app["name"])]; ok {
			app["health"], app["sync"] = s.Health, s.Sync
			if s.LastSync != "" {
				app["operation"] = map[string]any{"phase": s.LastSync}
			}
		}
		resources, _ := app["resources"].([]any)
		for _, r := range resources {
			object, _ := r.(map[string]any)
			object["health"] = nil
			e.readWaiting(app, object)
			if object["kind"] == "Job" {
				object["health"] = report.JobCompleted
			}
			if name, _ := object["name"].(string); object["kind"] == "Job" && e.RolloutRefuses != "" && e.jobsHeld[name] {
				object["health"] = report.JobFailed
				object["message"] = "Job has reached the specified backoff limit"
			}
			if name, _ := object["name"].(string); object["kind"] == "Job" && e.WorkerImageRefuses != "" && e.isWorkerImageJob(name) {
				object["health"] = report.JobFailed
				object["message"] = "Job has reached the specified backoff limit"
			}
			if name, _ := object["name"].(string); object["kind"] == "Job" && e.RolloutPastDeadline && e.jobsHeld[name] {
				object["health"] = report.JobFailed
				object["message"] = "Job was active longer than specified deadline"
			}
			if name, _ := object["name"].(string); object["kind"] == "Job" {
				if health, held := e.drainHealth(name); held {
					object["health"] = health
				}
			}
			if e.NoJobHealth {
				delete(object, "health")
			}
		}
	}
	for _, name := range slices.Sorted(maps.Keys(e.Apps)) {
		if !slices.ContainsFunc(state.ArgoCD.Applications, func(app map[string]any) bool { return app["name"] == name }) {
			state.ArgoCD.Applications = append(state.ArgoCD.Applications,
				map[string]any{"name": name, "health": e.Apps[name].Health, "sync": e.Apps[name].Sync, "revision": head, "resources": []any{}})
		}
	}
	return json.Marshal(state.ArgoCD)
}

// Repo is the owner and name of the cluster repository.
func (e *Env) Repo() string { return Owner + "/" + App + "-cluster" }

// Delete sends an unsubscribe, and sends it again while one waits on Robot applying a change, as the platform does.
func (e *Env) Delete() error {
	for range rounds {
		_, err := e.Cluster.Delete(context.Background(), e.Desired())
		if !Waiting(err) {
			return err
		}
		e.Now = e.Now.Add(time.Minute)
	}
	e.T.Fatalf("the unsubscribe still waited after %d calls", rounds)
	return nil
}

// EventsSoFar is every progress detail the cluster emitted.
func (e *Env) EventsSoFar() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.events)
}

// StepLog collects from the log each step a call took, without how long it took.
type StepLog struct {
	mu  sync.Mutex
	buf strings.Builder
}

func (l *StepLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

// String is all the log said since CaptureSteps.
func (l *StepLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

var tookStep = regexp.MustCompile(`the step to (.*) (took|failed after) \S+$`)

// CaptureSteps sends the log to a StepLog until the test ends.
func CaptureSteps(t *testing.T) *StepLog {
	l := &StepLog{}
	out, flags := log.Writer(), log.Flags()
	log.SetOutput(l)
	log.SetFlags(0)
	t.Cleanup(func() { log.SetOutput(out); log.SetFlags(flags) })
	return l
}

// Steps is each step taken, with whether it took or failed.
func (l *StepLog) Steps() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var steps []string
	for _, line := range strings.Split(l.buf.String(), "\n") {
		if m := tookStep.FindStringSubmatch(line); m != nil {
			steps = append(steps, m[1]+" ("+m[2]+")")
		}
	}
	return steps
}

// GitHub answers the repository, topics, contents, git and deploy key calls a cluster repository's handling makes.
type GitHub struct {
	t      *testing.T
	server *httptest.Server
	// gitTest is the handle each git fake registers its cleanup on.
	gitTest *ownedCleanups

	mu      sync.Mutex
	repos   map[string][]string
	files   map[string]string
	keys    map[string][]robotcluster.DeployKey
	nextKey int64
	git     map[string]*landingtest.Fake
	commits map[string][]Commit
	// RefuseRefUpdates counts the next moves of a main that find a commit to MeanwhileFile landed first.
	RefuseRefUpdates int
	// OnCommit, when set, is called as each commit moves a main, and its answer kept as the commit's Noted.
	OnCommit func() []string
	// TreeListing, when set, answers every tree listing in place of the git fake.
	TreeListing string
	// RefuseRead, when set, is the path whose content every read fails on.
	RefuseRead string
	// writes counts the calls that are no read.
	writes int
	// moves are the files each repository's main takes just before the next read of one of them.
	moves map[string]map[string]string
	// renamed and descriptions are the new name of each repository RenameUnfinished moved, and what GitHub says of it.
	renamed, descriptions map[string]string
	// now, planted and stamped are the harness clock, the last plant on each main, and each git fake commit's time.
	now     func() time.Time
	planted map[string]time.Time
	stamped map[string]time.Time
}

// MoveMainOnRead writes files to repository repo's main just before the next read of any of them, as a commit landing
// between a block's reads.
func (gh *GitHub) MoveMainOnRead(repo string, files map[string]string) {
	with(&gh.mu, func() {
		if gh.moves == nil {
			gh.moves = map[string]map[string]string{}
		}
		gh.moves[repo] = maps.Clone(files)
	})
}

// RenameUnfinished leaves repository repo as its create for subscription subID left it, with no commit, under another
// name to which GitHub sends every call for repo.
func (gh *GitHub) RenameUnfinished(repo, subID string) {
	with(&gh.mu, func() {
		now := repo + "-renamed"
		delete(gh.repos, repo)
		gh.repos[now], gh.renamed[repo], gh.descriptions[now] = []string{}, now, ghapi.CreationDescription(subID)
	})
}

// nameNow is path under the name its repository has now.
func (gh *GitHub) nameNow(path string) string {
	for old, now := range gh.renamed {
		if rest, ok := strings.CutPrefix(path+"/", old+"/"); ok {
			return strings.TrimSuffix(now+"/"+rest, "/")
		}
	}
	return path
}

func newGitHub(t *testing.T, now func() time.Time) *GitHub {
	gitTest := &ownedCleanups{TB: t}
	gh := &GitHub{t: t, gitTest: gitTest, repos: map[string][]string{}, files: map[string]string{},
		keys: map[string][]robotcluster.DeployKey{}, nextKey: 100, git: map[string]*landingtest.Fake{}, commits: map[string][]Commit{},
		renamed: map[string]string{}, descriptions: map[string]string{}, now: now, planted: map[string]time.Time{}, stamped: map[string]time.Time{}}
	server := httptest.NewServer(http.HandlerFunc(gh.serve))
	gh.server = server
	// The kept cleanup reaches the fake only through the server's handler and the git fakes' cleanups.
	t.Cleanup(func() { server.Close(); server.Config.Handler = nil; gitTest.run() })
	return gh
}

// ownedCleanups is a test handle whose cleanups its owner runs and then drops, so a fake that registers one does not
// outlive the test that made it.
type ownedCleanups struct {
	testing.TB
	mu    sync.Mutex
	funcs []func()
}

func (o *ownedCleanups) Cleanup(f func()) { with(&o.mu, func() { o.funcs = append(o.funcs, f) }) }

// run calls each cleanup, the last registered first, as the testing package does.
func (o *ownedCleanups) run() {
	var funcs []func()
	with(&o.mu, func() { funcs, o.funcs = o.funcs, nil })
	for _, f := range slices.Backward(funcs) {
		f()
	}
}

func (gh *GitHub) serve(w http.ResponseWriter, r *http.Request) {
	gh.mu.Lock()
	defer gh.mu.Unlock()
	path := gh.nameNow(strings.TrimPrefix(r.URL.Path, "/repos/"))
	if r.Method != http.MethodGet {
		gh.writes++
	}
	switch {
	case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/orgs/"):
		var body struct{ Name, Description string }
		_ = json.NewDecoder(r.Body).Decode(&body)
		created := strings.Split(r.URL.Path, "/")[2] + "/" + body.Name
		if _, stands := gh.repos[created]; stands {
			w.WriteHeader(http.StatusUnprocessableEntity)
			_, _ = io.WriteString(w, `{"message":"Repository creation failed.","errors":[{"message":"name already exists on this account"}]}`)
			return
		}
		gh.repos[created], gh.descriptions[created] = []string{}, body.Description
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]string{"full_name": created})
	case strings.Contains(path, "/git/"):
		repo, _, _ := strings.Cut(path, "/git/")
		gh.serveGit(w, r, repo)
	case strings.HasSuffix(path, "/topics"):
		gh.serveTopics(w, r, strings.TrimSuffix(path, "/topics"))
	case strings.Contains(path, "/contents/"):
		gh.serveContents(w, r, path)
	case strings.Contains(path, "/keys"):
		gh.serveKeys(w, r, path)
	case strings.HasSuffix(path, "/branches") && gh.descriptions[strings.TrimSuffix(path, "/branches")] != "":
		if len(gh.contentsOf(strings.TrimSuffix(path, "/branches"))) > 0 {
			_, _ = io.WriteString(w, `[{"name":"main"}]`)
			return
		}
		_, _ = io.WriteString(w, "[]")
	case strings.HasSuffix(path, "/commits"):
		_, _ = io.WriteString(w, `[{"commit":{"message":"a commit GitHub did not write"}}]`)
	case r.Method == http.MethodDelete:
		delete(gh.repos, path)
		delete(gh.descriptions, path)
		delete(gh.keys, path)
		maps.DeleteFunc(gh.files, func(file, _ string) bool { return strings.HasPrefix(file, path+"/") })
		w.WriteHeader(http.StatusNoContent)
	default:
		if _, ok := gh.repos[path]; !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"full_name": path, "default_branch": "main", "description": gh.descriptions[path]})
	}
}

func (gh *GitHub) serveTopics(w http.ResponseWriter, r *http.Request, repo string) {
	if _, ok := gh.repos[repo]; !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	if r.Method == http.MethodPut {
		var body struct{ Names []string }
		_ = json.NewDecoder(r.Body).Decode(&body)
		gh.repos[repo] = body.Names
	}
	_ = json.NewEncoder(w).Encode(map[string][]string{"names": gh.repos[repo]})
}

// serveContents refuses a write over an existing file that does not name its sha, as GitHub does, and answers a read
// naming a ref from that commit of the git fake.
func (gh *GitHub) serveContents(w http.ResponseWriter, r *http.Request, path string) {
	repo, file, _ := strings.Cut(path, "/contents/")
	if r.Method == http.MethodGet && file == gh.RefuseRead {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	if moved := gh.moves[repo]; r.Method == http.MethodGet && moved != nil {
		if _, moves := moved[file]; moves {
			delete(gh.moves, repo)
			for name, content := range moved {
				gh.files[repo+"/contents/"+name] = content
			}
		}
	}
	if r.Method == http.MethodGet && r.URL.Query().Get("ref") != "" {
		gh.serveContentsAtRef(w, r, repo)
		return
	}
	content, ok := gh.files[path]
	if r.Method == http.MethodPut {
		var body struct{ Content, SHA, Message string }
		_ = json.NewDecoder(r.Body).Decode(&body)
		if ok && body.SHA != landing.BlobHash([]byte(content)) {
			w.WriteHeader(http.StatusConflict)
			return
		}
		decoded, _ := base64.StdEncoding.DecodeString(body.Content)
		gh.files[path] = string(decoded)
		gh.landed(repo, Commit{Message: body.Message, Written: []string{file}, Content: map[string]string{file: string(decoded)}})
		w.WriteHeader(http.StatusCreated)
		return
	}
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	if wantsRaw(r) {
		_, _ = w.Write([]byte(content))
		return
	}
	answer := map[string]string{"type": "file", "encoding": "base64",
		"content": base64.StdEncoding.EncodeToString([]byte(content)), "sha": landing.BlobHash([]byte(content))}
	if len(content) > ContentsLimit {
		answer["encoding"], answer["content"] = "none", ""
	}
	_ = json.NewEncoder(w).Encode(answer)
}

// ContentsLimit is the largest file whose content GitHub's contents API answers with.
const ContentsLimit = 1 << 20

func wantsRaw(r *http.Request) bool {
	return strings.HasPrefix(r.Header.Get("Accept"), "application/vnd.github.raw")
}

// serveContentsAtRef answers a read at a commit from the git fake, which answers only GitHub's default media type.
func (gh *GitHub) serveContentsAtRef(w http.ResponseWriter, r *http.Request, repo string) {
	if !wantsRaw(r) {
		gh.serveGit(w, r, repo)
		return
	}
	rec := httptest.NewRecorder()
	gh.serveGit(rec, r, repo)
	if rec.Code != http.StatusOK {
		w.WriteHeader(rec.Code)
		_, _ = w.Write(rec.Body.Bytes())
		return
	}
	var file struct{ Content string }
	require.NoError(gh.t, json.Unmarshal(rec.Body.Bytes(), &file))
	content, err := base64.StdEncoding.DecodeString(file.Content)
	require.NoError(gh.t, err)
	_, _ = w.Write(content)
}

// landed records c as the newest commit to repository repo; the caller holds gh.mu.
func (gh *GitHub) landed(repo string, c Commit) {
	if gh.OnCommit != nil {
		c.Noted = gh.OnCommit()
	}
	gh.commits[repo] = append(gh.commits[repo], c)
}

// Plant writes content at path on repository repo's main, as a commit the cluster did not make.
func (gh *GitHub) Plant(repo, path, content string) {
	with(&gh.mu, func() {
		gh.files[repo+"/contents/"+path] = content
		gh.planted[repo] = gh.now()
	})
}

// RepoFiles is each file of repository repo by its path.
func (gh *GitHub) RepoFiles(repo string) map[string]string {
	gh.mu.Lock()
	defer gh.mu.Unlock()
	return gh.contentsOf(repo)
}

// Files is every file the fake holds, keyed by its repository and path.
func (gh *GitHub) Files() map[string]string {
	gh.mu.Lock()
	defer gh.mu.Unlock()
	out := map[string]string{}
	for key, content := range gh.files {
		if repo, path, ok := strings.Cut(key, "/contents/"); ok {
			out[repo+"/"+path] = content
		}
	}
	return out
}

func (gh *GitHub) contentsOf(repo string) map[string]string {
	out := map[string]string{}
	for path, content := range gh.files {
		if name, ok := strings.CutPrefix(path, repo+"/contents/"); ok {
			out[name] = content
		}
	}
	return out
}

// Head is repository repo's main as its git routes answer it, which Argo CD syncs.
func (gh *GitHub) Head(repo string) string {
	gh.mu.Lock()
	defer gh.mu.Unlock()
	return gh.seeded(repo).Head()
}

// seeded is repository repo's git fake holding the files main holds; the caller holds gh.mu.
func (gh *GitHub) seeded(repo string) *landingtest.Fake {
	f, ok := gh.git[repo]
	if !ok {
		f = landingtest.New(gh.gitTest, repo)
		f.BeforeWrite(func(method, _ string) error {
			if method == http.MethodPatch && gh.RefuseRefUpdates > 0 {
				gh.RefuseRefUpdates--
				f.Seed(map[string]string{MeanwhileFile: MeanwhileContent})
				gh.files[repo+"/contents/"+MeanwhileFile] = MeanwhileContent
			}
			return nil
		})
		gh.git[repo] = f
	}
	files, main := gh.contentsOf(repo), f.Main()
	if f.Head() == "" || !maps.Equal(files, main) {
		f.Remove(slices.DeleteFunc(slices.Collect(maps.Keys(main)), func(path string) bool { _, kept := files[path]; return kept })...)
		f.Seed(files)
		gh.stamp(f.Head(), cmp.Or(gh.planted[repo], gh.now()))
	}
	return f
}

// serveGit keeps the git fake's main and the contents routes' files the same tree, both ways.
func (gh *GitHub) serveGit(w http.ResponseWriter, r *http.Request, repo string) {
	if gh.TreeListing != "" && strings.Contains(r.URL.Path, "/git/trees/") {
		_, _ = w.Write([]byte(gh.TreeListing))
		return
	}
	f := gh.seeded(repo)
	files := gh.contentsOf(repo)
	rec := httptest.NewRecorder()
	f.Config.Handler.ServeHTTP(rec, r)
	if r.Method == http.MethodPatch && rec.Code == http.StatusOK {
		gh.stamp(f.Head(), gh.now())
		moved := commitOf(f.Message("main"), files, f.Main())
		moved.SHA = f.Head()
		gh.landed(repo, moved)
		maps.DeleteFunc(gh.files, func(path, _ string) bool { return strings.HasPrefix(path, repo+"/contents/") })
		for path, content := range f.Main() {
			gh.files[repo+"/contents/"+path] = content
		}
	}
	body := rec.Body.Bytes()
	if r.Method == http.MethodGet && rec.Code == http.StatusOK && strings.Contains(r.URL.Path, "/git/commits/") {
		body = gh.restamped(body)
	}
	w.WriteHeader(rec.Code)
	_, _ = w.Write(body)
}

// stamp records at as when commit sha was made, keeping the first time recorded.
func (gh *GitHub) stamp(sha string, at time.Time) {
	if _, ok := gh.stamped[sha]; !ok && sha != "" {
		gh.stamped[sha] = at
	}
}

// restamped is the git fake's commit answer giving as the committer's date the time the harness clock stamped.
func (gh *GitHub) restamped(body []byte) []byte {
	var commit map[string]any
	if err := json.Unmarshal(body, &commit); err != nil {
		return body
	}
	at, ok := gh.stamped[fmt.Sprint(commit["sha"])]
	if !ok {
		return body
	}
	commit["committer"] = map[string]any{"date": at.UTC().Format(time.RFC3339)}
	out, err := json.Marshal(commit)
	require.NoError(gh.t, err)
	return out
}

// Landed is the paths each write the cluster made to repository repo's main changed, but for report.AskFile, oldest
// first, whether it moved the ref through the git routes or wrote one file through the contents route.
func (gh *GitHub) Landed(repo string) (landed [][]string) {
	for _, c := range gh.Commits(repo) {
		landed = append(landed, slices.Sorted(slices.Values(slices.Concat(c.Written, c.TakenOut))))
	}
	return landed
}

func (gh *GitHub) serveKeys(w http.ResponseWriter, r *http.Request, path string) {
	repo, id, _ := strings.Cut(strings.TrimSuffix(strings.Split(path, "?")[0], "/"), "/keys")
	if _, ok := gh.repos[repo]; !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	switch r.Method {
	case http.MethodPost:
		var k robotcluster.DeployKey
		_ = json.NewDecoder(r.Body).Decode(&k)
		gh.nextKey++
		k.ID = gh.nextKey
		gh.keys[repo] = append(gh.keys[repo], k)
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(k)
	case http.MethodDelete:
		before := len(gh.keys[repo])
		gh.keys[repo] = slices.DeleteFunc(gh.keys[repo], func(k robotcluster.DeployKey) bool { return "/"+fmt.Sprint(k.ID) == id })
		if len(gh.keys[repo]) == before {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		_ = json.NewEncoder(w).Encode(append([]robotcluster.DeployKey{}, gh.keys[repo]...))
	}
}

// Exists is whether repository repo exists.
func (gh *GitHub) Exists(repo string) bool {
	gh.mu.Lock()
	defer gh.mu.Unlock()
	_, ok := gh.repos[repo]
	return ok
}

// LabellerBurstNodes is the burst nodes the labeller in the cluster repository names.
func (e *Env) LabellerBurstNodes() string {
	for path, content := range e.GitHub.RepoFiles(e.Repo()) {
		if !strings.Contains(path, "/mitstack-node-topology/") {
			continue
		}
		_, after, found := strings.Cut(content, "- name: TOPOLOGY_BURST_NODES\n")
		if !found {
			return ""
		}
		value, _, _ := strings.Cut(strings.TrimSpace(after), "\n")
		return value
	}
	e.T.Fatalf("the cluster repository holds no labeller")
	return ""
}

// EnsureOrWait subscribes once and fails the test on any error but a wait for the cluster.
func (e *Env) EnsureOrWait(call string) {
	e.T.Helper()
	if err := e.Ensure(); err != nil {
		require.True(e.T, Waiting(err), "%s: %v", call, err)
	}
}
