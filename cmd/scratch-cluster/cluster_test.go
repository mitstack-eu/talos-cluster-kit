// The run asks the kit's robot cluster module for a Cloud-only cluster that hosts the platform, with Harbor or the autoscaler on when asked.
package main

import (
	"context"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net/netip"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/block-kit/helpers/events"
	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/mitstack-eu/talos-cluster-kit/pools"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testToolsImage = "ghcr.io/mitstack-eu/talos-cluster-kit-tools:mit7286.bb5dd48190a0@sha256:a2337af9d3fc2a76595681ab6f3dfef2cbaa8fab681dc751ab52f27f60199897"

// testIngress is the cluster's ingress load balancer, by the id and the public address Hetzner gave it.
var testIngress = ingressBalancer{id: 4711, address: netip.MustParseAddr("203.0.113.10")}

const testHarborHost = "harbor-4711.203-0-113-10.sslip.io"

func scratchInputs(harbor bool) inputs {
	return inputs{label: label, harbor: harbor, hetznerToken: "hetzner-token", githubOwner: "scratch-owner", githubToken: "github-token",
		scaleway: scalewayKeys{access: "a", secret: "s"}}
}

func TestScratchRequest_AsksForACloudOnlyClusterThatHostsThePlatformInTheTestOrganisation(t *testing.T) {
	in := scratchInputs(false)

	d := scratchRequest(in, []byte("recipient"), map[string]string{"gatewayCA": "kept"}, testIngress)

	assert.Equal(t, "sub_mit7286", d.SubscriptionID, "the subscription the kit labels every resource with")
	assert.Equal(t, "mit7286", d.Params["appName"], "the app name, which names the repository mit7286-cluster")
	assert.Equal(t, "true", d.Params[robotcluster.ParamHostsPlatform], "the cluster hosts the platform, so OpenBao's setup runs")
	assert.Equal(t, "recipient", d.Params[robotcluster.ParamRecipient], "the key the recovery files are encrypted to")
	assert.Empty(t, d.Params[robotcluster.ParamRobotServer], "the cluster has no dedicated server")
	assert.Equal(t, "3", d.Params["controlPlaneSize"], "three control-plane nodes, the size the kit runs a cluster that hosts the platform on")
	assert.Equal(t, "cx33,cpx32", d.Params["serverType"], "the kit's default type, then one of its size Hetzner sells while the default is out of stock")
	assert.Equal(t, "scratch-owner", d.Secrets["github"]["owner"], "the repository's owner")
	assert.Equal(t, "github-token", d.Secrets["github"]["token"], "the GitHub token")
	assert.Equal(t, "hetzner-token", d.Secrets["hetzner"]["api_token"], "the Hetzner token")
	assert.Equal(t, map[string]string{"gatewayCA": "kept"}, d.OwnSecrets, "the secrets an earlier call kept")
	assert.Empty(t, d.Params["harbor"], "Harbor is off")
	assert.Empty(t, d.Bindings, "no bucket is bound")
}

func TestScratchRequest_KeepsOneWorkerInEachLocationOnlyWhenAsked(t *testing.T) {
	one, spread := scratchInputs(false), scratchInputs(false)
	spread.everyLocation = true
	for name, c := range map[string]struct {
		in        inputs
		locations []string
	}{
		"a run with -every-location": {in: spread, locations: []string{"fsn1", "nbg1", "hel1"}},
		"a run without it":           {in: one, locations: []string{"fsn1"}},
	} {
		t.Run(name, func(t *testing.T) {
			asked, err := pools.Parse(scratchRequest(c.in, []byte("recipient"), nil, testIngress).Params)

			require.NoError(t, err, "the pool the run asks the kit for")
			assert.ElementsMatch(t, c.locations, asked.Cloud.Locations, "the workers' locations")
			assert.Equal(t, len(c.locations), asked.Cloud.Min, "the workers the pool keeps")
			assert.Equal(t, len(c.locations), asked.Cloud.Max, "the most workers the pool holds")
		})
	}
}

func TestScratchRequest_AsksForTheRouteKeeperOnlyWhenTheRunDoes(t *testing.T) {
	keeping := scratchInputs(false)
	keeping.routeKeeper = true

	on := scratchRequest(keeping, []byte("recipient"), nil, testIngress).Params
	off := scratchRequest(scratchInputs(false), []byte("recipient"), nil, testIngress).Params

	assert.Equal(t, "true", on[robotcluster.ParamRouteKeeper], "the setting in a run with -route-keeper")
	assert.NotContains(t, off, robotcluster.ParamRouteKeeper, "the settings of a run without it")
}

func TestScratchRequest_IsOneTheKitsEnsureTakesWithEachSwitchOnOrAllOff(t *testing.T) {
	withAutoscaler, spread, onDisk := scratchInputs(false), scratchInputs(false), scratchInputs(true)
	withAutoscaler.autoscaler, spread.everyLocation, onDisk.harborOnDisk = true, true, true
	keeping := spread
	keeping.routeKeeper = true
	shipping := scratchInputs(false)
	shipping.telemetry, shipping.platform = true, "https://198.51.100.20"
	for name, in := range map[string]inputs{
		"telemetry on":               shipping,
		"Harbor on":                  scratchInputs(true),
		"Harbor on its disks":        onDisk,
		"Harbor off":                 scratchInputs(false),
		"the autoscaler on":          withAutoscaler,
		"a worker in every location": spread,
		"the route keeper on":        keeping,
	} {
		t.Run(name, func(t *testing.T) {
			recipient, err := keptRecipient(t.TempDir())
			require.NoError(t, err, "the run's recovery key")
			d := scratchRequest(in, recipient, nil, testIngress)
			env := robotclustertest.New(t, d.SubscriptionID,
				robotclustertest.WithOperator(scratchConfig(in, testToolsImage)), robotclustertest.WithParams(d.Params))
			env.Bindings, env.NoRobotLogin = d.Bindings, true

			err = env.Ensure()

			if err != nil && !robotclustertest.Waiting(err) {
				t.Fatalf("the kit's Ensure on the run's request = %v; want it to build or ask again", err)
			}
		})
	}
}

func TestScratchCluster_ShipsItsTelemetryToTheStandInOnlyWhenAskedAndBesideHarborsBucket(t *testing.T) {
	on, beside := scratchInputs(false), scratchInputs(true)
	for _, in := range []*inputs{&on, &beside} {
		in.telemetry, in.platform = true, "https://198.51.100.20"
	}
	sent := map[string]string{"otlpTokenHeader": pushTokenHeader,
		"otlpMetricsEndpoint": "https://198.51.100.20/otlp/v1/metrics", "otlpLogsEndpoint": "https://198.51.100.20/otlp/v1/logs"}
	for name, c := range map[string]struct {
		in     inputs
		want   map[string]string
		bucket string
	}{
		"-telemetry":              {in: on, want: sent},
		"-telemetry and -harbor":  {in: beside, want: sent, bucket: "mit7286-harbor"},
		"-harbor alone":           {in: scratchInputs(true), bucket: "mit7286-harbor"},
		"neither ships telemetry": {in: scratchInputs(false)},
	} {
		t.Run(name, func(t *testing.T) {
			d := scratchRequest(c.in, []byte("recipient"), nil, testIngress)

			assert.Equal(t, c.want, d.Bindings["scaleway.cockpit"], "where the cluster ships its telemetry")
			assert.Equal(t, c.bucket, d.Bindings[harborRequirement]["bucket"], "Harbor's bucket")
		})
	}
}

func TestAskOperation_UpgradesOnlyTheFirstCallToAClusterTheKitAlreadyReads(t *testing.T) {
	for name, c := range map[string]struct {
		first bool
		read  contract.State
		want  string
	}{
		"the first call to no cluster":             {first: true, read: contract.Absent, want: operationSubscribe},
		"the first call to a cluster part built":   {first: true, read: contract.Unknown, want: robotcluster.OperationUpgrade},
		"the first call to a cluster that stands":  {first: true, read: contract.Present, want: robotcluster.OperationUpgrade},
		"a later call to a cluster part built":     {first: false, read: contract.Unknown, want: operationSubscribe},
		"a later call to a cluster that stands":    {first: false, read: contract.Present, want: operationSubscribe},
		"a later call to a cluster the run builds": {first: false, read: contract.Absent, want: operationSubscribe},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, c.want, askOperation(c.first, c.read))
		})
	}
}

func TestBuildDeadline_GivesTheKitsBoundForEveryGatewayAndANewClustersWaitToARunThatMayReplaceEachOrKeepsAWorkerInEachLocation(t *testing.T) {
	const ofANewCluster = 90 * time.Minute
	replacing := controlplane.GatewayUpgradeBound + ofANewCluster
	for name, c := range map[string]struct {
		everyLocation bool
		read          contract.State
		want          time.Duration
	}{
		"a new cluster": {read: contract.Absent, want: ofANewCluster},
		"a new cluster with a worker in each location": {everyLocation: true, read: contract.Absent, want: replacing},
		"a cluster that stands":                        {read: contract.Present, want: replacing},
		"a cluster an earlier run left part built":     {read: contract.Unknown, want: replacing},
	} {
		t.Run(name, func(t *testing.T) {
			in := scratchInputs(false)
			in.everyLocation = c.everyLocation

			assert.Equal(t, c.want, buildDeadline(in, c.read))
		})
	}
}

func TestNeverPresent_SaysThatNoCheckOfTheRunProvesTheCommit(t *testing.T) {
	assert.EqualError(t, neverPresent(4*time.Hour, "0123abc"), "the kit never read the cluster present within 4h0m0s, so each check "+
		"reads what still runs, which may be the release before 0123abc, and a pass proves nothing about 0123abc")
}

func TestWithOperation_SetsTheOperationTheKitReadsAndKeepsTheCallback(t *testing.T) {
	in := scratchInputs(false)
	in.platform = "https://198.51.100.20"
	run := scratchContext(context.Background(), in)
	before, _ := events.EnvelopeFrom(run)

	env, ok := events.EnvelopeFrom(withOperation(run, robotcluster.OperationUpgrade))

	require.True(t, ok, "the call carries an envelope")
	assert.Equal(t, robotcluster.OperationUpgrade, env.Operation, "the kit replaces gateways only on a call whose operation is an upgrade")
	assert.Equal(t, before.Callback, env.Callback, "the call keeps the run's callback and its token")
	assert.Equal(t, "sub_mit7286", env.SubscriptionID)
}

func TestScratchCluster_RendersHarborOnTheRunsBucketWhenHarborIsOn(t *testing.T) {
	in := scratchInputs(true)
	cluster := robotcluster.New(scratchConfig(in, testToolsImage))

	plane, err := cluster.PlaneFor(nil, scratchRequest(in, []byte("recipient"), nil, testIngress))

	require.NoError(t, err, "the plane of the run's request")
	require.NotNil(t, plane.Harbor, "the plane runs Harbor")
	assert.Equal(t, testHarborHost, plane.Harbor.Host, "Harbor's host is the name that resolves to the ingress load balancer")
	assert.Equal(t, "mit7286-harbor", plane.Harbor.Bucket, "Harbor's bucket is the one the run asks Scaleway for")
	assert.Equal(t, scalewayEndpoint, plane.Harbor.Endpoint, "Harbor's bucket endpoint")
	assert.Equal(t, scalewayRegion, plane.Harbor.Region, "Harbor's bucket region")
	assert.Equal(t, []components.HarborPusher{{Repository: "999999999999999999", Project: "mit7286"}}, plane.Harbor.Pushers,
		"one listed repository, without which the engine account Job holds no account")
}

func TestScratchCluster_RendersHarborOnTheClustersDisksWhenTheRunBindsNoBucket(t *testing.T) {
	in := scratchInputs(true)
	in.harborOnDisk = true
	cluster := robotcluster.New(scratchConfig(in, testToolsImage))
	d := scratchRequest(in, []byte("recipient"), nil, testIngress)

	plane, err := cluster.PlaneFor(nil, d)

	require.NoError(t, err, "the plane of the run's request")
	assert.Equal(t, "true", d.Params["harbor"], "Harbor is on")
	assert.Empty(t, d.Bindings, "no bucket is bound")
	require.NotNil(t, plane.Harbor, "the plane runs Harbor")
	assert.Empty(t, plane.Harbor.Bucket, "Harbor keeps its layers on the cluster's disks")
	assert.Equal(t, testHarborHost, plane.Harbor.Host, "Harbor's host is the name that resolves to the ingress load balancer")
}

func TestHarborHost_IsANameSslipIOResolvesToTheIngressLoadBalancersAddress(t *testing.T) {
	host := harborHost(testIngress)

	assert.Equal(t, testHarborHost, host, "harborHost(%v)", testIngress)
	assert.NoError(t, components.CheckHarborHost(host), "the kit takes %q as Harbor's host", host)
}

func TestHarborHost_IsAnotherNameForANewClusterThatGetsAnEarlierOnesAddress(t *testing.T) {
	rebuilt := testIngress
	rebuilt.id = 4712

	assert.NotEqual(t, harborHost(testIngress), harborHost(rebuilt), "Let's Encrypt limits the certificates of one exact name")
}

func TestScratchRequest_SwitchesHarborOnOnlyOnceTheIngressLoadBalancerHasAnAddress(t *testing.T) {
	onDisk := scratchInputs(true)
	onDisk.harborOnDisk = true
	for name, c := range map[string]struct {
		in      inputs
		ingress ingressBalancer
		host    string
	}{
		"-harbor before the kit made the load balancer runs no Harbor yet":         {in: scratchInputs(true)},
		"-harbor-on-disk before the kit made the load balancer runs no Harbor yet": {in: onDisk},
		"-harbor once the load balancer has an address runs Harbor at its name":    {in: scratchInputs(true), ingress: testIngress, host: testHarborHost},
		"-harbor-on-disk once the load balancer has an address runs Harbor at its name": {in: onDisk, ingress: testIngress,
			host: testHarborHost},
	} {
		t.Run(name, func(t *testing.T) {
			cluster := robotcluster.New(scratchConfig(c.in, testToolsImage))
			d := scratchRequest(c.in, []byte("recipient"), nil, c.ingress)

			plane, err := cluster.PlaneFor(nil, d)

			require.NoError(t, err, "the plane of the run's request")
			if c.host == "" {
				assert.Nil(t, plane.Harbor, "the plane runs no Harbor while the run knows no address to name it by")
				assert.Empty(t, d.Params["harbor"], "Harbor is off in the request")
				assert.Empty(t, d.Bindings, "no bucket is bound while Harbor is off")
				return
			}
			require.NotNil(t, plane.Harbor, "the plane runs Harbor")
			assert.Equal(t, c.host, plane.Harbor.Host, "Harbor's host")
		})
	}
}

func TestScratchCluster_RunsTheAutoscalerOnAPoolThatMayGrowByOneServerOnlyWhenItIsOn(t *testing.T) {
	on := scratchInputs(false)
	on.autoscaler = true
	for name, c := range map[string]struct {
		in   inputs
		want *components.AutoscalerPool
	}{
		"the autoscaler on keeps one worker and may order a second": {in: on,
			want: &components.AutoscalerPool{Min: 1, Max: 2, ServerTypes: []string{poolServerType}, Locations: []string{poolLocation}, IdleMinutes: 15}},
		"the autoscaler off runs none": {in: scratchInputs(false)},
	} {
		t.Run(name, func(t *testing.T) {
			cluster := robotcluster.New(scratchConfig(c.in, testToolsImage))

			plane, err := cluster.PlaneFor(nil, scratchRequest(c.in, []byte("recipient"), nil, testIngress))

			require.NoError(t, err, "the plane of the run's request")
			assert.Equal(t, c.want, plane.Autoscaler, "the autoscaler's pool")
		})
	}
}

func TestScratchCluster_HandsTheGatewaysTheEgressPortsTheRunNamesAndNoneOtherwise(t *testing.T) {
	for name, ports := range map[string][]int{
		"a run naming port 80 opens it beside 443": {80},
		"a run naming no port leaves 443 alone":    nil,
	} {
		t.Run(name, func(t *testing.T) {
			in := scratchInputs(false)
			in.gatewayEgressPorts = ports
			cluster := robotcluster.New(scratchConfig(in, testToolsImage))

			plane, err := cluster.PlaneFor(nil, scratchRequest(in, []byte("recipient"), nil, testIngress))

			require.NoError(t, err, "the plane of the run's request")
			assert.Equal(t, ports, plane.GatewayEgressPorts, "the ports each gateway forwards beside 443")
		})
	}
}

func TestAskDelay_AsksAtOnceForAStepTheKitHasReadyAndOtherwiseAtItsLookAgainAtOrAGrowingWait(t *testing.T) {
	inAnHour := time.Now().Add(time.Hour)
	for name, c := range map[string]struct {
		err        error
		redrive    bool
		unanswered int
		want       time.Duration
	}{
		"a step the kit reads ready is asked for at once, however long the run has waited": {redrive: true, unanswered: 20, want: 0},
		"a wait naming when to look again is asked again then":                             {err: &handler.Waiting{LookAgainAt: inAnHour}, unanswered: 20, want: time.Hour},
		"the first ask with no step ready waits the first interval":                        {want: firstAsk},
		"a later ask with no step ready waits at most the longest interval":                {unanswered: 20, want: longestAsk},
	} {
		t.Run(name, func(t *testing.T) {
			got := askDelay(c.err, c.redrive, c.unanswered, 0)

			assert.InDelta(t, c.want, got, float64(time.Second), "askDelay(%v, %t, %d, 0) = %s; want %s", c.err, c.redrive, c.unanswered, got, c.want)
		})
	}
}

func TestAskDelay_SpacesTheAsksOnceTheKitReadsAStepReadyTooManyTimesInARow(t *testing.T) {
	for name, c := range map[string]struct {
		atOnce int
		want   time.Duration
	}{
		"the last ask at once the run allows in a row":        {atOnce: redrivesAtOnce - 1, want: 0},
		"the first ask past them waits the first interval":    {atOnce: redrivesAtOnce, want: firstAsk},
		"an ask long past them waits at most the longest one": {atOnce: redrivesAtOnce + 20, want: longestAsk},
	} {
		t.Run(name, func(t *testing.T) {
			got := askDelay(nil, true, 0, c.atOnce)

			assert.InDelta(t, c.want, got, float64(time.Second), "askDelay(nil, true, 0, %d) = %s; want %s", c.atOnce, got, c.want)
		})
	}
}

func TestSameReadingInARow_CountsOnlyTheAsksOnWhichTheKitReadTheClusterTheSame(t *testing.T) {
	for name, c := range map[string]struct {
		count     int
		last, now string
		want      int
	}{
		"the first ask reads something new":                       {count: 0, last: "", now: "the gateway is off", want: 0},
		"a step that moves the cluster on starts the count again": {count: redrivesAtOnce + 5, last: "the gateway is off", now: "the builder is off", want: 0},
		"the same reading again adds one":                         {count: 0, last: "the gateway is off", now: "the gateway is off", want: 1},
		"the same reading past the cap keeps counting":            {count: redrivesAtOnce, last: "the gateway is off", now: "the gateway is off", want: redrivesAtOnce + 1},
	} {
		t.Run(name, func(t *testing.T) {
			got := sameReadingInARow(c.count, c.last, c.now)

			assert.Equal(t, c.want, got, "sameReadingInARow(%d, %q, %q)", c.count, c.last, c.now)
		})
	}
}

func TestSameReadingInARow_LetsAKitThatMovesTheClusterOnEachAskRedriveAtOnceThroughout(t *testing.T) {
	count, last := 0, ""
	for step := range 20 {
		now := fmt.Sprintf("step %d is left", step)
		count, last = sameReadingInARow(count, last, now), now

		assert.Zero(t, askDelay(nil, true, 0, count), "the ask after step %d waits", step)
	}
}

func TestScratchCluster_RendersNoHarborWhenHarborIsOff(t *testing.T) {
	in := scratchInputs(false)
	cluster := robotcluster.New(scratchConfig(in, testToolsImage))

	plane, err := cluster.PlaneFor(nil, scratchRequest(in, []byte("recipient"), nil, testIngress))

	require.NoError(t, err, "the plane of the run's request")
	assert.Nil(t, plane.Harbor, "the plane runs no Harbor")
}

type kubeconfig struct {
	Clusters []struct {
		Cluster struct {
			Server        string `json:"server"`
			TLSServerName string `json:"tls-server-name"`
			CA            string `json:"certificate-authority-data"`
		} `json:"cluster"`
	} `json:"clusters"`
	Users []struct {
		User struct {
			Cert string `json:"client-certificate-data"`
			Key  string `json:"client-key-data"`
		} `json:"user"`
	} `json:"users"`
}

func TestAdminKubeconfig_SignsAnAdminCertificateTheClustersCATrusts(t *testing.T) {
	now := time.Date(2026, 12, 8, 2, 0, 0, 0, time.UTC)
	secrets, err := nodeconfig.NewSecrets(now)
	require.NoError(t, err, "minting the cluster's secrets")
	bundle, err := secrets.Bytes()
	require.NoError(t, err, "the secrets bundle")

	raw, err := adminKubeconfig(bundle, "https://127.0.0.1:16443", "10.0.0.5", now)

	require.NoError(t, err, "the admin kubeconfig")
	var cfg kubeconfig
	require.NoError(t, json.Unmarshal(raw, &cfg), "the kubeconfig is JSON kubectl reads")
	require.Len(t, cfg.Clusters, 1, "one cluster")
	require.Len(t, cfg.Users, 1, "one user")
	assert.Equal(t, "https://127.0.0.1:16443", cfg.Clusters[0].Cluster.Server, "the tunnel's address")
	assert.Equal(t, "10.0.0.5", cfg.Clusters[0].Cluster.TLSServerName, "the name the API server's certificate is checked for")
	ca := parseCertificate(t, cfg.Clusters[0].Cluster.CA)
	cert := parseCertificate(t, cfg.Users[0].User.Cert)
	_, err = cert.Verify(x509.VerifyOptions{Roots: poolOf(ca), CurrentTime: now.Add(time.Minute), KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}})
	assert.NoError(t, err, "the client certificate verifies against the cluster's CA")
	assert.Equal(t, []string{"system:masters"}, cert.Subject.Organization, "the certificate's group")
	assert.LessOrEqual(t, cert.NotAfter.Sub(now), adminCertificateLifetime, "the certificate's lifetime")
	assert.NotEmpty(t, cfg.Users[0].User.Key, "the client key")
}

func TestAdminKubeconfig_RefusesABundleWithNoKubernetesCA(t *testing.T) {
	_, err := adminKubeconfig([]byte("certs: {}\n"), "https://127.0.0.1:16443", "10.0.0.5", time.Now())

	assert.Error(t, err, "a bundle with no Kubernetes CA")
}

func parseCertificate(t *testing.T, data string) *x509.Certificate {
	t.Helper()
	raw, err := base64.StdEncoding.DecodeString(data)
	require.NoError(t, err, "the certificate's base64")
	block, _ := pem.Decode(raw)
	require.NotNil(t, block, "the certificate's PEM")
	cert, err := x509.ParseCertificate(block.Bytes)
	require.NoError(t, err, "the certificate")
	return cert
}

func poolOf(cert *x509.Certificate) *x509.CertPool {
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return pool
}
