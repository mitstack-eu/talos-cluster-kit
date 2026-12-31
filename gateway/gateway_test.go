package gateway_test

import (
	"crypto"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/gateway"
	"github.com/mitstack-eu/talos-cluster-kit/mirror"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
)

func inputs(t *testing.T) gateway.Inputs {
	t.Helper()
	tools, err := components.ParseImage(testutil.ToolsImage)
	require.NoError(t, err)
	list, err := gateway.NewList(components.Default(), tools)
	require.NoError(t, err)
	return gateway.Inputs{
		Address: netip.MustParseAddr("10.0.0.2"),
		Network: netip.MustParsePrefix("10.0.0.0/16"),
		Ingress: []netip.Addr{netip.MustParseAddr("198.51.100.7"), netip.MustParseAddr("203.0.113.8")},
		TLS:     testutil.GatewayTLS(t),
		List:    list,
		Tools:   tools,
	}
}

func hostingInputs(t *testing.T) gateway.Inputs {
	t.Helper()
	in := inputs(t)
	var err error
	in.List, err = gateway.NewList(components.HostingServed(), in.Tools)
	require.NoError(t, err)
	return in
}

func TestList_KeepingMirrorsEachKeptImageOnceAndLeavesTheDigestTheReleaseListsAlone(t *testing.T) {
	in := inputs(t)
	release := in.List.Digest()
	kept, err := components.ParseImage("ghcr.io/acme/nightly-export:v2.1.0@sha256:2a3b62b53ddb9f167b63d22202a360811ba78df015021f704d01ee9abad4169c")
	require.NoError(t, err)

	in.List = in.List.Keeping([]components.Image{kept, in.Tools, kept})
	images := writtenFileOf(t, in, "/etc/mitstack-gateway/images.txt")

	assert.Equal(t, release, in.List.Digest(), "a kept image never marks a gateway stale")
	assert.Equal(t, []components.Image{kept}, in.List.Kept(), "an image the release lists is not kept again")
	assert.Equal(t, 1, strings.Count(images, kept.Ref()+"\n"), "images.txt names the kept image once")
	assert.Equal(t, 1, strings.Count(images, in.Tools.Ref()+"\n"), "images.txt names the release's image once")
}

func TestList_MarkChangesOnlyWithTheListOrTheEgressPortsBeyondHTTPS(t *testing.T) {
	list, other := inputs(t).List, hostingInputs(t).List

	opened := list.Mark([]int{80, 443})

	unset := list.Mark(nil)
	for name, ports := range map[string][]int{"empty": {}, "443 alone": {443, 443}} {
		assert.Equal(t, unset, list.Mark(ports), "a gateway forwarding %s keeps the mark of one with no port set", name)
	}
	assert.NotEqual(t, list.Digest(), unset, "a gateway marked with the list's digest alone passes no call on to Hetzner's API, so it is stale")
	assert.NotEqual(t, unset, opened, "opening port 80 marks the gateway stale")
	assert.Equal(t, opened, list.Mark([]int{443, 80, 80}), "the same ports reordered or repeated keep the mark")
	assert.NotEqual(t, opened, list.Mark([]int{80, 443, 8080}), "adding 8080 marks the gateway stale")
	assert.NotEqual(t, opened, other.Mark([]int{80, 443}), "another list with the same ports marks the gateway stale")
	assert.Len(t, opened, len(list.Digest()), "the mark is as long as the digest the label holds today")
}

func TestRender_RefusesACloudConfigPastHetznersLimitUnlessItTravelsGzipped(t *testing.T) {
	in, images := inputs(t), []components.Image{}
	for i := range 300 {
		images = append(images, components.Image{Name: "ghcr.io/example-org/service-" + strconv.Itoa(i), Tag: "v1", Digest: "sha256:" + strings.Repeat("a", 64)})
	}
	in.List = in.List.Keeping(images)

	_, err := gateway.Render(in)
	assert.ErrorContains(t, err, "over Hetzner's", "a cloud-config its caller sends as text")
	in.Gzipped = true
	_, err = gateway.Render(in)
	assert.NoError(t, err, "a cloud-config its caller gzips and judges once compressed")
}

func TestRender_MirrorsAndServesTheListItIsGiven(t *testing.T) {
	set := components.HostingServed()
	in := hostingInputs(t)

	got, err := gateway.Render(in)

	require.NoError(t, err)
	images, err := mirror.List(set, in.Tools)
	require.NoError(t, err)
	for _, image := range images {
		assert.Contains(t, string(got), image.Ref()+"\n", "the gateway mirrors %s", image.Ref())
	}
	for _, m := range set.Served {
		assert.Contains(t, string(got), m.TalosName()+".yaml "+m.SHA256()+" "+tools.ManifestPath(m.Path), "the gateway serves %s", m.Name)
	}
}

func TestRender_WithNoEgressPortBeyondHTTPSMatchesTheGoldenCloudConfigWithinHetznersUserDataLimit(t *testing.T) {
	for name, ports := range map[string][]int{"unset": nil, "empty": {}, "443 alone": {443}} {
		t.Run(name, func(t *testing.T) {
			in := inputs(t)
			in.EgressPorts = ports

			got, err := gateway.Render(in)

			require.NoError(t, err)
			assert.LessOrEqual(t, len(got), gateway.UserDataLimit)
			require.Len(t, testutil.Documents(t, got), 1, "the cloud-config is not one YAML document")
			testutil.Golden(t, filepath.Join("testdata", "golden", "cloud-config.yaml"), got)
		})
	}
}

func TestRender_ForwardsTheEgressPortsToEveryOutsideAddressBesideHTTPSAndNamesThemInTheHeader(t *testing.T) {
	unset, err := gateway.Render(inputs(t))
	require.NoError(t, err)
	unsetHeader, _, _ := strings.Cut(string(unset), "\npackage_update:")
	for _, tc := range []struct {
		name   string
		ports  []int
		want   []string
		header string
	}{
		{"8080 joins 80 in ascending order", []int{443, 8080, 80}, []string{"443", "80", "8080"}, "80, 8080"},
		{"a repeated port is forwarded once", []int{80, 4317, 80}, []string{"443", "80", "4317"}, "80, 4317"},
		{"the lowest and highest ports are accepted", []int{65535, 1}, []string{"443", "1", "65535"}, "1, 65535"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := inputs(t)
			in.EgressPorts = tc.ports

			got, err := gateway.Render(in)

			require.NoError(t, err)
			header, _, _ := strings.Cut(string(got), "\npackage_update:")
			prose := strings.ReplaceAll(header, "\n# ", " ")
			assert.Contains(t, prose, "HTTPS, TCP "+tc.header+" to every outside address", "the header names the forwarded ports")
			assert.NotContains(t, prose, "load balancers alone", "the header")
			wantRule := "tcp dport { " + strings.Join(tc.want, ", ") + " } accept"
			want := strings.Replace(strings.Replace(string(unset), "tcp dport { 443 } accept", wantRule, 1), unsetHeader, header, 1)
			assert.Equal(t, want, string(got), "the cloud-config forwarding %v to every outside address", tc.ports)
		})
	}
}

func TestRender_DropsEveryPacketToALinkLocalAddressBeforeAnyRuleForwardsANewFlow(t *testing.T) {
	for _, ports := range [][]int{{443}, {443, 80}} {
		in := inputs(t)
		in.EgressPorts = ports

		_, chain, _ := strings.Cut(writtenFileOf(t, in, "/etc/nftables.conf"), "chain forward {\n")
		firstRules := strings.Split(chain, "\n")[:3]

		assert.Equal(t, []string{
			"    type filter hook forward priority filter; policy drop;",
			"    ct state established,related accept",
			"    ip daddr 169.254.0.0/16 drop",
		}, firstRules, "the forward chain's first rules in order with egress ports %v", ports)
	}
}

func TestRender_ResetsAConnectionTheGatewayNeverSawBeginBeforeAnyRuleForwardsIt(t *testing.T) {
	for _, ports := range [][]int{{443}, {443, 80}} {
		in := inputs(t)
		in.EgressPorts = ports

		_, chain, _ := strings.Cut(writtenFileOf(t, in, "/etc/nftables.conf"), "chain forward {\n")
		rules := strings.Split(chain, "\n")

		reset := slices.Index(rules, "    ip saddr 10.0.0.0/16 ct state new tcp flags & (fin | syn | rst | ack) != syn reject with tcp reset")
		firstForwarded := slices.IndexFunc(rules, func(rule string) bool { return strings.HasPrefix(rule, "    ip saddr ") && strings.HasSuffix(rule, " accept") })
		require.NotEqual(t, -1, reset, "the reset rule with egress ports %v", ports)
		assert.Less(t, reset, firstForwarded, "the reset comes before the first rule that forwards a new flow with egress ports %v", ports)
	}
}

func TestRender_ForwardsPort80ToEachIngressLoadBalancerAloneAndNowhereWithoutOne(t *testing.T) {
	const toIngress = "          ip saddr 10.0.0.0/16 ip daddr { 198.51.100.7, 203.0.113.8 } tcp dport 80 accept\n"
	in := inputs(t)
	in.Ingress = nil
	withIngress, err := gateway.Render(inputs(t))
	require.NoError(t, err)

	got, err := gateway.Render(in)

	require.NoError(t, err)
	require.Contains(t, string(withIngress), toIngress, "cert-manager's HTTP-01 self-check to an app's hostname")
	assert.Len(t, regexp.MustCompile(`\b80\b`).FindAllString(writtenFile(t, "/etc/nftables.conf"), -1), 1, "the firewall's rules naming port 80")
	assert.Equal(t, strings.Replace(string(withIngress), toIngress, "", 1), string(got))
}

func TestRender_RefusesInputsItCannotServe(t *testing.T) {
	valid := inputs(t)
	for want, change := range map[string]func(*gateway.Inputs){
		"ingress address 10.0.0.4 is inside network 10.0.0.0/16": func(in *gateway.Inputs) { in.Ingress = append(in.Ingress, netip.MustParseAddr("10.0.0.4")) },
		"ingress address invalid IP names no host":               func(in *gateway.Inputs) { in.Ingress = []netip.Addr{{}} },
		"192.168.0.2 is not inside network 10.0.0.0/16":          func(in *gateway.Inputs) { in.Address = netip.MustParseAddr("192.168.0.2") },
		"the gateway has no list; build one with NewList":        func(in *gateway.Inputs) { in.List = gateway.List{} },
		"the list does not mirror the tools image":               func(in *gateway.Inputs) { in.Tools.Digest = "sha256:" + strings.Repeat("f", 64) },
		"egress port 0 is outside 1 to 65535":                    func(in *gateway.Inputs) { in.EgressPorts = []int{80, 0} },
		"egress port 70000 is outside 1 to 65535":                func(in *gateway.Inputs) { in.EgressPorts = []int{70000, 443} },
		"standby address 192.168.0.240 is not inside network":    func(in *gateway.Inputs) { in.Standby = netip.MustParseAddr("192.168.0.240") },
		"standby address 10.0.0.2 is the gateway's own address":  func(in *gateway.Inputs) { in.Standby = in.Address },
	} {
		in := valid
		change(&in)
		_, err := gateway.Render(in)
		assert.ErrorContains(t, err, want)
	}
}

func standbyInputs(t *testing.T) (in gateway.Inputs) {
	in, in.Standby = inputs(t), netip.MustParseAddr("10.0.0.240")
	return in
}

func TestRender_AGatewayAtAStandbyAddressHoldsTheRoutedAddressOnItsLoopbackBeforeCaddyStarts(t *testing.T) {
	held := writtenFileOf(t, standbyInputs(t), "/etc/systemd/system/mitstack-gateway-address.service")

	assert.Contains(t, held, "\nExecStart=ip addr replace 10.0.0.2/32 dev lo\n", "the address Hetzner routes here as an alias")
	assert.Equal(t, 1, strings.Count(held, "\nExecStart="), "the unit's commands, of which one that fails first would leave the address unset")
	assert.Contains(t, held, "Before=mitstack-caddy.service", "the unit runs before the TLS server binds the address")
	assert.Contains(t, enabledUnits(t, standbyInputs(t)), "mitstack-gateway-address", "the units enabled, so it runs on every boot")
}

func enabledUnits(t *testing.T, in gateway.Inputs) (units []any) {
	rendered, err := gateway.Render(in)
	require.NoError(t, err)
	for _, c := range testutil.Field(t, testutil.Documents(t, rendered)[0], "runcmd").([]any) {
		if cmd := c.([]any); len(cmd) > 2 && cmd[0] == "systemctl" && cmd[1] == "enable" {
			units = append(units, cmd[2:]...)
		}
	}
	return units
}

func TestRender_AGatewayAtAStandbyAddressServesTheMirrorAtTheRoutedAddressAndTheStandbyAlike(t *testing.T) {
	assert.Contains(t, writtenFileOf(t, standbyInputs(t), "/etc/mitstack-gateway/Caddyfile"), "bind 10.0.0.2 10.0.0.240\n", "the TLS server's addresses")
	assert.Contains(t, writtenFileOf(t, standbyInputs(t), "/etc/mitstack-gateway/Caddyfile"), "  default_sni 10.0.0.2\n", "a call dialled at the standby names no server, so Caddy would seek a certificate for the standby")
	assert.Contains(t, writtenFileOf(t, standbyInputs(t), "/etc/nftables.conf"), "ip daddr { 10.0.0.2, 10.0.0.240 } tcp dport 443 accept", "the mirror's rule")
}

func TestRender_PassesTheCloudAPIPortOfEachOfItsAddressesToHetznersCloudAPIAloneFromTheClustersNetworkAlone(t *testing.T) {
	socket := writtenFileOf(t, standbyInputs(t), "/etc/systemd/system/mitstack-cloud-api.socket")
	rules := writtenFileOf(t, standbyInputs(t), "/etc/nftables.conf")

	assert.Equal(t, []string{"ListenStream=10.0.0.2:8443", "ListenStream=10.0.0.240:8443"},
		regexp.MustCompile(`(?m)^ListenStream=.*$`).FindAllString(socket, -1), "the addresses the gateway listens at")
	assert.Contains(t, socket, "\nFreeBind=true\n", "the socket listens before the network has given the gateway its address")
	assert.Equal(t, []string{"ip saddr 10.0.0.0/16 ip daddr { 10.0.0.2, 10.0.0.240 } tcp dport 8443 accept"},
		regexp.MustCompile(`(?m)\S.*\b8443\b.*$`).FindAllString(rules, -1), "the firewall's rules naming the port")
	assert.Equal(t, "/usr/lib/systemd/systemd-socket-proxyd api.hetzner.cloud:443", unit(t, "mitstack-cloud-api.service")["ExecStart"],
		"the proxy is given a name, which it looks up for each connection")
	enabled := enabledUnits(t, standbyInputs(t))
	assert.Less(t, slices.Index(enabled, any("nftables")), slices.Index(enabled, any("mitstack-cloud-api.socket")), "the port opens once the firewall stands")
}

func TestRender_LeavesTheFirewallToNftablesAndRunsEveryContainerOnTheHostNetwork(t *testing.T) {
	var daemon map[string]any
	require.NoError(t, json.Unmarshal([]byte(writtenFile(t, "/etc/docker/daemon.json")), &daemon))
	assert.Equal(t, map[string]any{"iptables": false, "ip6tables": false, "bridge": "none"}, daemon,
		"Docker writes iptables rules, which the gateway's flush ruleset deletes")
	assert.True(t, strings.HasPrefix(writtenFile(t, "/etc/nftables.conf"), "#!/usr/sbin/nft -f\nflush ruleset\n"))

	for _, name := range []string{"mitstack-registry", "mitstack-caddy"} {
		start := unit(t, name+".service")["ExecStart"]
		assert.Contains(t, start, " --network host ", "%s runs off the host network", name)
		assert.NotRegexp(t, `\s(-p|--publish)\s`, start, "%s publishes a port, which needs Docker's rules", name)
	}
	assert.Contains(t, unit(t, "mitstack-registry.service")["ExecStart"],
		" -e REGISTRY_HTTP_ADDR=127.0.0.1:5000 ", "on the host network the registry must be told to bind 127.0.0.1:5000 alone")
}

func TestRender_SendsMirrorPullsToTheRegistryAndRefusesEveryOtherMethod(t *testing.T) {
	caddyfile := writtenFile(t, "/etc/mitstack-gateway/Caddyfile")

	assert.Contains(t, caddyfile, "@pull method GET HEAD\n")
	assert.NotContains(t, caddyfile, "handle /v2/*", "a handle block runs respond before reverse_proxy, so every pull answers 405")
	assert.Regexp(t, `route /v2/\* \{\s+reverse_proxy @pull 127\.0\.0\.1:5000\s+respond 405\s+\}`, caddyfile,
		"the /v2/ route does not try the registry for a pull before refusing")
}

func writtenFile(t *testing.T, path string) string {
	t.Helper()
	return writtenFileOf(t, inputs(t), path)
}

func writtenFileOf(t *testing.T, in gateway.Inputs, path string) string {
	t.Helper()
	rendered, err := gateway.Render(in)
	require.NoError(t, err)
	for _, f := range testutil.Field(t, testutil.Documents(t, rendered)[0], "write_files").([]any) {
		if file := f.(map[string]any); file["path"] == path {
			return file["content"].(string)
		}
	}
	require.Fail(t, "the cloud-config writes no "+path)
	return ""
}

var caGateways = []netip.Addr{netip.MustParseAddr("10.0.0.2"), netip.MustParseAddr("10.0.0.248"), netip.MustParseAddr("10.0.0.249")}

func TestCAIssue_ServesEachGatewaysAddressUnderTheClustersOneCA(t *testing.T) {
	now := time.Date(2026, 10, 21, 0, 0, 0, 0, time.UTC)
	ca, err := gateway.NewCA(now, 10*365*24*time.Hour, caGateways)
	require.NoError(t, err)

	for _, address := range caGateways {
		tls, err := ca.Issue(address, now, 24*time.Hour)

		require.NoError(t, err)
		assert.Equal(t, ca.Cert, tls.CA)
		cert, err := tls.Leaf()
		require.NoError(t, err)
		require.NoError(t, verify(ca, cert, address.String(), now), "the certificate for %s under the CA", address)
		assert.Equal(t, []net.IP{address.AsSlice()}, cert.IPAddresses)
		assert.Equal(t, now.Add(24*time.Hour), cert.NotAfter.UTC())
		dir := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(dir, "ca.pem"), ca.Cert, 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(dir, "leaf.pem"), tls.Cert, 0o600))
		out, err := exec.Command("openssl", "verify", "-attime", strconv.FormatInt(now.Add(time.Minute).Unix(), 10), "-CAfile", filepath.Join(dir, "ca.pem"),
			"-verify_ip", address.String(), filepath.Join(dir, "leaf.pem")).CombinedOutput()
		require.NoError(t, err, "openssl refuses the certificate for %s: %s", address, out)
	}
}

func TestNewCA_RefusesACertificateForAnyOtherAddressOrAHostNameUnderCriticalNameConstraints(t *testing.T) {
	now := time.Date(2026, 10, 21, 0, 0, 0, 0, time.UTC)
	ca, err := gateway.NewCA(now, time.Hour, caGateways)
	require.NoError(t, err)
	caCert, caKey := parseCA(t, ca)
	constraints := slices.IndexFunc(caCert.Extensions, func(e pkix.Extension) bool { return e.Id.Equal(asn1.ObjectIdentifier{2, 5, 29, 30}) })
	require.GreaterOrEqual(t, constraints, 0, "the CA carries no name constraints")
	assert.True(t, caCert.Extensions[constraints].Critical, "the CA's name constraints are not critical")

	other, err := ca.Issue(netip.MustParseAddr("10.0.0.7"), now, time.Hour)
	require.NoError(t, err)
	leaf, err := other.Leaf()
	require.NoError(t, err)
	assert.Error(t, verify(ca, leaf, "10.0.0.7", now), "a certificate for an address that is no gateway's")
	template := &x509.Certificate{SerialNumber: big.NewInt(7), DNSNames: []string{"registry.example.com"}, NotBefore: now, NotAfter: now.Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, template, caCert, caKey.Public(), caKey)
	require.NoError(t, err)
	named, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	assert.Error(t, verify(ca, named, "registry.example.com", now), "a certificate for a host name")
}

func verify(ca gateway.CA, cert *x509.Certificate, name string, now time.Time) error {
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(ca.Cert)
	_, err := cert.Verify(x509.VerifyOptions{Roots: roots, CurrentTime: now.Add(time.Minute), DNSName: name})
	return err
}

func parseCA(t *testing.T, ca gateway.CA) (*x509.Certificate, crypto.Signer) {
	t.Helper()
	certBlock, _ := pem.Decode(ca.Cert)
	keyBlock, _ := pem.Decode(ca.Key)
	require.NotNil(t, certBlock)
	require.NotNil(t, keyBlock)
	cert, err := x509.ParseCertificate(certBlock.Bytes)
	require.NoError(t, err)
	key, err := x509.ParseECPrivateKey(keyBlock.Bytes)
	require.NoError(t, err)
	return cert, key
}

const refusingCurl = `echo "curl: (7) Failed to connect: the test refuses $*" >&2; exit 7`

// toolsImageDocker copies a file out of the tools container as tools/Dockerfile builds the image: a manifest from the
// repository, and any other file as "bytes of <path>", so a test knows its sha256.
const toolsImageDocker = `
if [ "$1" = cp ]; then
  case ${2#*:} in
    ` + tools.ScriptDir + `/*) cp "$REPOSITORY/${2#*:` + tools.ScriptDir + `/}" "$3" ;;
    *) printf 'bytes of %s' "${2#*:}" > "$3" ;;
  esac
fi
`

func sha256Of(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

// prepareRun is one run of the prepare script the rendered cloud-config carries, against fake curl, docker and skopeo.
type prepareRun struct {
	tools *testutil.Tools
	dir   string
	out   string
	err   error
	took  time.Duration // the script's own run, without the render that sets it up
}

const cilium = "quay.io/cilium/cilium:v1.19.9@sha256:f3014d42121a04272cb4a5f4f96dbe7836c9a7919990f17e9b6838e8fd4aa33a"

func runPrepare(t *testing.T, manifestSHA256 string) prepareRun {
	t.Helper()
	return prepareWith(t, nil, map[string]string{"skopeo": "", "docker": ""}, manifestSHA256, cilium, testutil.ToolsImage)
}

// prepareWith runs the rendered prepare script over images with systemctl, the fakes given and a refusing curl when
// they hold none. Its tools.env pins the tools image's talosctl and kubectl, then every other line of the gateway's
// own, then settings, which win. The console and the issue file sit in the run's own directory.
func prepareWith(t *testing.T, settings []string, fakes map[string]string, manifestSHA256 string, images ...string) prepareRun {
	t.Helper()
	return prepareManifests(t, settings, fakes, "argocd.yaml "+manifestSHA256+" /stub/argocd.yaml\n", images...)
}

// prepareManifests is prepareWith over manifests, the whole of manifests.txt, with a docker fake answering each copy
// out of the tools container once its own body has run.
func prepareManifests(t *testing.T, settings []string, fakes map[string]string, manifests string, images ...string) prepareRun {
	t.Helper()
	script := writtenFile(t, "/usr/local/bin/mitstack-gateway-prepare")
	if _, ok := fakes["curl"]; !ok {
		fakes["curl"] = refusingCurl
	}
	if body, ok := fakes["docker"]; ok {
		fakes["docker"] = body + "\n" + toolsImageDocker
	}
	fakes["systemctl"] = ""
	run := prepareRun{tools: testutil.NewTools(t, fakes), dir: t.TempDir()}
	settings = append([]string{"GATEWAY_CONSOLE=" + run.console(), "GATEWAY_ISSUE=" + run.issue()}, settings...)
	write := func(name, content string) string {
		path := filepath.Join(run.dir, name)
		require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
		return path
	}
	env := "TALOSCTL_SHA256=" + sha256Of("bytes of /usr/local/bin/talosctl") + "\nKUBECTL_SHA256=" + sha256Of("bytes of /usr/local/bin/kubectl") + "\n"
	for line := range strings.Lines(writtenFile(t, "/etc/mitstack-gateway/tools.env")) {
		if !strings.HasPrefix(line, "TALOS") && !strings.HasPrefix(line, "KUBE") {
			env += line
		}
	}
	toolsEnv := write("tools.env", env+strings.Join(settings, "\n")+"\n")
	imageList := write("images.txt", strings.Join(images, "\n")+"\n")
	manifestList := write("manifests.txt", manifests)
	require.NoError(t, os.Mkdir(filepath.Join(run.dir, "bin"), 0o755))

	began := time.Now()
	run.out, run.err = testutil.RunBash(t, script, run.tools.Env("PREPARE_BIN_DIR="+filepath.Join(run.dir, "bin"), "REPOSITORY=.."),
		toolsEnv, imageList, manifestList, filepath.Join(run.dir, "manifests"), run.completionFile())
	run.took = time.Since(began)
	return run
}

func skopeoImage(t *testing.T) string {
	t.Helper()
	ref := keyValues(t, "/etc/mitstack-gateway/tools.env")["SKOPEO_IMAGE"]
	_, err := components.ParseImage(ref)
	require.NoError(t, err, "the gateway's tools.env pins no SKOPEO_IMAGE by its digest")
	return ref
}

func (r prepareRun) completionFile() string {
	return filepath.Join(r.dir, "state", "mirror-complete")
}

// console stands in for the VGA console, and issue for the login prompt's issue file.
func (r prepareRun) console() string { return filepath.Join(r.dir, "tty1") }
func (r prepareRun) issue() string   { return filepath.Join(r.dir, "issue.d", "mitstack-gateway.issue") }

// The cloud-config's own path for the file prepare writes last, which Caddy waits for.
const mirrorComplete = "/var/lib/mitstack-gateway/mirror-complete"

func TestRender_ServesNoMirrorRequestBeforePrepareHasFinished(t *testing.T) {
	rendered, err := gateway.Render(inputs(t))
	require.NoError(t, err)
	var runcmd []string
	for _, c := range testutil.Field(t, testutil.Documents(t, rendered)[0], "runcmd").([]any) {
		var args []string
		for _, a := range c.([]any) {
			args = append(args, a.(string))
		}
		runcmd = append(runcmd, strings.Join(args, " "))
	}

	assert.Contains(t, writtenFile(t, "/etc/systemd/system/mitstack-caddy.service"), "\nConditionPathExists="+mirrorComplete+"\n",
		"Caddy can start, at the first boot or any later one, before prepare has filled the mirror")
	prepare := slices.Index(runcmd, "systemctl start mitstack-gateway-prepare")
	require.GreaterOrEqual(t, prepare, 0, "the cloud-config runs no prepare: %v", runcmd)
	execStart := strings.Fields(unit(t, "mitstack-gateway-prepare.service")["ExecStart"])
	assert.Equal(t, "/usr/local/bin/mitstack-gateway-prepare", execStart[0])
	assert.Equal(t, mirrorComplete, execStart[len(execStart)-1], "the file prepare writes once it has finished")
	start := slices.Index(runcmd, "systemctl start mitstack-caddy")
	assert.Greater(t, start, prepare, "Caddy is not started once prepare has finished: %v", runcmd)
	serve := slices.Index(runcmd, "systemctl start mitstack-gateway-serve")
	assert.Greater(t, serve, start, "the TLS server's start is not watched once Caddy starts: %v", runcmd)
}

func keyValues(t *testing.T, path string) map[string]string {
	t.Helper()
	keys := map[string]string{}
	for line := range strings.Lines(writtenFile(t, path)) {
		if key, value, ok := strings.Cut(strings.TrimSpace(line), "="); ok {
			require.NotContains(t, keys, key, "%s sets %s twice", path, key)
			keys[key] = value
		}
	}
	return keys
}

func unit(t *testing.T, name string) map[string]string {
	return keyValues(t, "/etc/systemd/system/"+name)
}

func bound(t *testing.T, seconds string) time.Duration {
	t.Helper()
	n, err := strconv.Atoi(seconds)
	require.NoError(t, err)
	require.Positive(t, n)
	return time.Duration(n) * time.Second
}

func TestRender_RunsThePreparationAndTheTLSServersStartEachWithinItsBoundAndPowersOffOnEitherFailing(t *testing.T) {
	prepareUnit, serveUnit := unit(t, "mitstack-gateway-prepare.service"), unit(t, "mitstack-gateway-serve.service")
	env := keyValues(t, "/etc/mitstack-gateway/tools.env")

	for name, u := range map[string]map[string]string{"prepare": prepareUnit, "serve": serveUnit} {
		assert.Equal(t, "poweroff", u["FailureAction"], "the %s unit's failure or overrun leaves the gateway running", name)
		assert.Equal(t, "oneshot", u["Type"], "the %s unit is started before it has finished", name)
	}
	assert.Less(t, bound(t, env["EXTRACT_SECONDS"]), bound(t, prepareUnit["TimeoutStartSec"]), "one copy out of the tools image may take the whole preparation")
	assert.Less(t, bound(t, env["COPY_SECONDS"]), bound(t, prepareUnit["TimeoutStartSec"]), "one copy may take the whole preparation")
	assert.Equal(t, mirrorComplete, serveUnit["ConditionPathExists"], "the TLS server's start is watched before the mirror is complete")
	assert.Contains(t, serveUnit["ExecStart"], "https://10.0.0.2/v2/", "the start is watched where the nodes pull")
	assert.Greater(t, gateway.Deadline, bound(t, prepareUnit["TimeoutStartSec"])+bound(t, serveUnit["TimeoutStartSec"]),
		"the plane's deadline leaves the boot no time before the preparation starts")
}

// stopPost runs a unit's ExecStopPost as systemd would after the unit ended with result, with the console and the
// issue file moved into dir, and returns what each holds.
func stopPost(t *testing.T, name, result, dir string, replace ...string) (console, issue string) {
	t.Helper()
	replace = append(replace, "$$", "$", "/dev/tty1", filepath.Join(dir, "tty1"), "/etc/issue.d/mitstack-gateway.issue", filepath.Join(dir, "issue"))
	command := strings.NewReplacer(replace...).Replace(unit(t, name)["ExecStopPost"])
	fields := strings.SplitN(command, " ", 3)
	require.Equal(t, []string{"/bin/sh", "-c"}, fields[:2], "the unit's ExecStopPost")
	cmd := exec.Command("sh", "-c", strings.Trim(fields[2], "'"))
	cmd.Env = []string{"SERVICE_RESULT=" + result, "PATH=" + os.Getenv("PATH")}
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, string(out))
	read := func(name string) string { b, _ := os.ReadFile(filepath.Join(dir, name)); return string(b) }
	return read("tty1"), read("issue")
}

func unfolded(message string) string { return strings.ReplaceAll(message, "\n", "") }

// assertOnOneScreen fails a console message that does not lead with what failed, or would not fit one 80 by 25 screen
// beside its login prompt.
func assertOnOneScreen(t *testing.T, message, stage string) {
	t.Helper()
	lines := strings.Split(strings.TrimSuffix(message, "\n"), "\n")
	assert.True(t, strings.HasPrefix(lines[0], "mitstack gateway: "), "the console's first line: %q", lines[0])
	assert.Contains(t, unfolded(message), stage, "the stage the console names")
	assert.Contains(t, unfolded(message), "powers itself off")
	assert.LessOrEqual(t, len(lines), 20, "lines on the console: %q", message)
	for _, line := range lines {
		assert.LessOrEqual(t, len(line), 80, "a console line: %q", line)
	}
}

func TestRender_ATLSServerThatDoesNotStartWritesTheStageAndCurlsErrorToTheVGAConsoleAndTheIssueFile(t *testing.T) {
	dir := t.TempDir()
	closed, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	require.NoError(t, closed.Close())
	serveUnit := unit(t, "mitstack-gateway-serve.service")
	start := strings.NewReplacer("$$", "$", "10.0.0.2", closed.Addr().String(), "/etc/mitstack-gateway/ca.crt", "/dev/null",
		"/run/mitstack-gateway-serve.err", filepath.Join(dir, "serve.err")).Replace(serveUnit["ExecStart"])
	fields := strings.SplitN(start, " ", 3)
	require.Equal(t, []string{"/bin/sh", "-c"}, fields[:2], "the unit's ExecStart")
	began := time.Now()

	err = exec.Command("timeout", "3", "sh", "-c", strings.Trim(fields[2], "'")).Run()

	assert.Error(t, err, "the start of a TLS server that never answers ended")
	assert.Less(t, time.Since(began), 10*time.Second, "systemd's TimeoutStartSec, which timeout stands in for, could not end the wait")
	console, issue := stopPost(t, "mitstack-gateway-serve.service", "timeout", dir, "/run/mitstack-gateway-serve.err", filepath.Join(dir, "serve.err"))
	assertOnOneScreen(t, console, "the TLS server start")
	assert.Contains(t, unfolded(console), "within "+serveUnit["TimeoutStartSec"]+"s (timeout)")
	assert.Contains(t, unfolded(console), "curl: (7)", "the console names curl's last error")
	assert.Equal(t, console, issue, "the login prompt's issue file shows the failure again on every later boot")
	console, _ = stopPost(t, "mitstack-gateway-serve.service", "success", t.TempDir())
	assert.Empty(t, console, "a TLS server that started writes nothing to the console")
	prepared := t.TempDir()
	console, issue = stopPost(t, "mitstack-gateway-prepare.service", "timeout", prepared)
	assertOnOneScreen(t, console, "the preparation ended with timeout")
	assert.Equal(t, console, issue)
	again, issueAgain := stopPost(t, "mitstack-gateway-prepare.service", "exit-code", prepared)
	assert.Equal(t, []string{console, issue}, []string{again, issueAgain}, "a message already on the screen, as the script's is, stays the only one")
}

func TestRender_NamesTheVGAConsoleAndTheIssueFileAsWhereABuildFailureIsWritten(t *testing.T) {
	env := keyValues(t, "/etc/mitstack-gateway/tools.env")

	assert.Equal(t, []string{"/dev/tty1", "/etc/issue.d/mitstack-gateway.issue"}, []string{env["GATEWAY_CONSOLE"], env["GATEWAY_ISSUE"]})
	rendered, err := gateway.Render(inputs(t))
	require.NoError(t, err)
	for key := range testutil.Documents(t, rendered)[0] {
		assert.NotContains(t, []string{"users", "ssh_authorized_keys", "chpasswd", "password", "ssh_pwauth"}, key,
			"the console is the gateway's only screen, and it holds no login")
	}
}

func TestPrepareScript_InstallsTalosctlAndKubectlFromTheToolsImageWithTheirPinsWhileEveryOutsideURLIsRefused(t *testing.T) {
	run := runPrepare(t, sha256Of("bytes of /stub/argocd.yaml"))

	require.NoError(t, run.err, run.out)
	for _, tool := range []string{"talosctl", "kubectl"} {
		installed, err := os.ReadFile(filepath.Join(run.dir, "bin", tool))
		require.NoError(t, err, "prepare installed no %s", tool)
		assert.Equal(t, sha256Of("bytes of /usr/local/bin/"+tool), sha256Of(string(installed)), "the sha256 of the %s installed", tool)
	}
	assert.FileExists(t, filepath.Join(run.dir, "manifests", "argocd.yaml"))
	assert.FileExists(t, run.completionFile(), "a prepare that filled the mirror and fetched every manifest")
	calls := run.tools.Calls(t)
	assert.Contains(t, calls, "docker run --rm --network host "+skopeoImage(t)+
		" copy --all --preserve-digests --retry-times 3 --dest-tls-verify=false "+
		"docker://ghcr.io/mitstack-eu/talos-cluster-kit-images@sha256:f3014d42121a04272cb4a5f4f96dbe7836c9a7919990f17e9b6838e8fd4aa33a "+
		"docker://127.0.0.1:5000/quay.io/cilium/cilium:v1.19.9", "an image of another registry comes from its copy on GitHub and keeps its own name in the mirror")
	assert.False(t, slices.ContainsFunc(calls, func(c string) bool { return strings.HasPrefix(c, "skopeo ") }),
		"prepare ran the host's own skopeo, which no pin names: %v", calls)
	mirrored := slices.Index(calls, "docker run --rm --network host "+skopeoImage(t)+" copy --all --preserve-digests --retry-times 3 --dest-tls-verify=false "+
		"docker://ghcr.io/mitstack-eu/talos-tools@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef docker://127.0.0.1:5000/ghcr.io/mitstack-eu/talos-tools:v0.1.0")
	read := slices.Index(calls, "docker create --network none --name mitstack-gateway-tools 127.0.0.1:5000/ghcr.io/mitstack-eu/talos-tools@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
	assert.True(t, mirrored >= 0 && read > mirrored, "the tools image is read from the mirror by its digest once the mirror holds it: %v", calls)
}

func TestPrepareScript_TakesAnImageWithNoCopyFromItsOwnRegistryOnlyWhenTheReleaseDoesNotPinIt(t *testing.T) {
	const digest = "sha256:f3014d42121a04272cb4a5f4f96dbe7836c9a7919990f17e9b6838e8fd4aa33a"
	uncopied := "UNCOPIED_DIGESTS='sha256:" + strings.Repeat("a", 64) + " " + digest + "'"
	noCopy := `case "$*" in *"docker://ghcr.io/mitstack-eu/talos-cluster-kit-images@"*) echo 'manifest unknown' >&2; exit 1 ;; esac`
	for name, c := range map[string]struct {
		settings       []string
		docker         string
		fetched, built bool
	}{
		"a pinned image with no copy":              {nil, noCopy, false, false},
		"an unpinned image with no copy":           {[]string{uncopied}, noCopy, true, true},
		"an unpinned image with a copy":            {[]string{uncopied}, "", false, true},
		"an unpinned image whose copy hangs":       {[]string{uncopied, "COPY_SECONDS=1"}, `case "$*" in *" copy "*) exec sleep 60 ;; esac`, false, false},
		"an unpinned image neither registry holds": {[]string{uncopied}, `case "$*" in *" copy "*) echo 'manifest unknown' >&2; exit 1 ;; esac`, true, false},
	} {
		t.Run(name, func(t *testing.T) {
			run := prepareWith(t, c.settings, map[string]string{"docker": c.docker}, sha256Of("bytes of /stub/argocd.yaml"), cilium)

			calls := strings.Join(run.tools.Calls(t), "\n")
			assert.Contains(t, calls, "docker://ghcr.io/mitstack-eu/talos-cluster-kit-images@"+digest+" docker://127.0.0.1:5000/quay.io/cilium/cilium:v1.19.9", "the copy on GitHub is asked first")
			assert.Equal(t, c.fetched, strings.Contains(calls, "docker://quay.io/cilium/cilium@"+digest+" docker://127.0.0.1:5000/quay.io/cilium/cilium:v1.19.9"), "asked the image's own registry: %s", calls)
			if c.built {
				require.NoError(t, run.err, run.out)
				assert.FileExists(t, run.completionFile())
				return
			}
			require.Error(t, run.err, run.out)
			assert.NoFileExists(t, run.completionFile())
			assert.Contains(t, calls, "systemctl poweroff")
		})
	}
}

func TestRender_StartsTheGatewaysOwnContainersFromTheirCopiesOnGitHub(t *testing.T) {
	registry, caddy := unit(t, "mitstack-registry.service")["ExecStart"], unit(t, "mitstack-caddy.service")["ExecStart"]
	var copies []string
	for _, image := range gateway.StartImages() {
		assert.NotEqual(t, "ghcr.io", image.Registry(), "%s keeps the name its project publishes it under", image.Ref())
		copies = append(copies, mirror.Source(image))
	}

	assert.ElementsMatch(t, copies, []string{registry[strings.LastIndex(registry, " ")+1:], regexp.MustCompile(`ghcr\.io/\S+`).FindString(caddy), skopeoImage(t)},
		"a gateway pulls its registry, its TLS server and its copier before its own mirror holds anything")
	assert.Equal(t, mirror.Copies, keyValues(t, "/etc/mitstack-gateway/tools.env")["IMAGE_COPIES"])
}

func TestRender_NamesTheDigestOfEachImageOfAnotherRegistryThatTheReleaseDoesNotPin(t *testing.T) {
	image := func(name, hex string) components.Image {
		return components.Image{Name: name, Tag: "v1", Digest: "sha256:" + strings.Repeat(hex, 64)}
	}
	callers, kept, onGitHub := image("docker.io/library/docker", "a"), image("quay.io/acme/shop", "b"), image("ghcr.io/acme/shop", "c")
	in := inputs(t)
	assert.NotContains(t, writtenFileOf(t, in, "/etc/mitstack-gateway/tools.env"), "UNCOPIED_DIGESTS", "a gateway of the release's own images alone")
	release := in.List.Digest()

	in.List = in.List.Supplied([]components.Image{callers, onGitHub}).Keeping([]components.Image{kept, onGitHub})

	assert.Contains(t, writtenFileOf(t, in, "/etc/mitstack-gateway/tools.env"), "UNCOPIED_DIGESTS='"+callers.Digest+" "+kept.Digest+"'\n",
		"the kit's CI copies neither the image its caller chose nor one an earlier release left running")
	assert.Equal(t, release, in.List.Digest(), "where an image comes from never marks a gateway stale")
}

func TestPrepareScript_CopiesEveryManifestTheDefaultAndTheHostingSetServeOutOfTheToolsImageWithItsListedSHA256(t *testing.T) {
	require.Subset(t, components.HostingServed().Served, components.Default().Served, "the hosting set serves every manifest the default set does")

	run := prepareManifests(t, nil, map[string]string{"docker": ""}, writtenFileOf(t, hostingInputs(t), "/etc/mitstack-gateway/manifests.txt"), cilium)

	require.NoError(t, run.err, run.out)
	for _, m := range components.HostingServed().Served {
		served, err := os.ReadFile(filepath.Join(run.dir, "manifests", m.TalosName()+".yaml"))
		require.NoError(t, err, "the gateway serves no %s", m.Name)
		assert.Equal(t, m.SHA256(), sha256Of(string(served)), "the sha256 of the %s the gateway serves", m.Name)
	}
}

func TestPrepareScript_PowersTheGatewayOffAndLeavesTheMirrorIncompleteWhenACopyFails(t *testing.T) {
	failTools := `case "$*" in *"copy "*talos-tools*) echo 'Instructed to preserve digests' >&2; exit 1 ;; esac`

	run := prepareWith(t, nil, map[string]string{"docker": failTools}, sha256Of("bytes of /stub/argocd.yaml"), cilium, testutil.ToolsImage)

	require.Error(t, run.err)
	assert.NoFileExists(t, run.completionFile(), "a prepare whose copy failed marked the mirror complete")
	assert.Contains(t, run.tools.Calls(t), "systemctl poweroff", "the gateway stays up with its mirror incomplete")
	assert.Contains(t, run.out, testutil.ToolsImage)
	for _, file := range []string{"bin/talosctl", "bin/kubectl", "manifests/argocd.yaml"} {
		assert.NoFileExists(t, filepath.Join(run.dir, file), "a prepare whose tools image did not copy installed a file")
	}
}

func TestPrepareScript_RefusesAManifestWhoseBytesDifferFromItsPin(t *testing.T) {
	run := runPrepare(t, sha256Of("other bytes"))

	require.Error(t, run.err)
	assert.Contains(t, run.out, "/stub/argocd.yaml in the tools image does not have sha256 "+sha256Of("other bytes"))
	assert.NoFileExists(t, filepath.Join(run.dir, "manifests", "argocd.yaml"))
	assert.NoFileExists(t, run.completionFile(), "a prepare that refused a manifest marked the mirror complete")
}

const scriptAllowance = 5 * time.Second // what the script's own steps around a stage may add to its bound when loaded

// assertPoweredOff fails a run that did not stop at stage within bound, power the gateway off and write why to the
// console and the issue file.
func assertPoweredOff(t *testing.T, run prepareRun, took, bound time.Duration, stage, why string) {
	t.Helper()
	require.Error(t, run.err, run.out)
	assert.Less(t, took, bound, "the stage ran past its bound: %s", run.out)
	assert.Contains(t, run.tools.Calls(t), "systemctl poweroff", "the gateway stays up with its build stopped")
	assert.NoFileExists(t, run.completionFile())
	console, err := os.ReadFile(run.console())
	require.NoError(t, err, "nothing reached the console: %s", run.out)
	assertOnOneScreen(t, string(console), stage)
	assert.Contains(t, unfolded(string(console)), why, "the console names the stage's error")
	issue, err := os.ReadFile(run.issue())
	require.NoError(t, err)
	assert.Equal(t, string(console), string(issue), "the login prompt's issue file shows the failure again on every later boot")
}

func TestPrepareScript_PowersTheGatewayOffNamingTheStageThatFailedOrHungAndWhy(t *testing.T) {
	read, talosctl := "the read of "+testutil.ToolsImage+" from the gateway's image mirror", "the copy of /usr/local/bin/talosctl out of the tools image"
	for name, c := range map[string]struct{ settings, docker, stage, why string }{
		"another talosctl": {"", `case "$*" in "cp mitstack-gateway-tools:/usr/local/bin/talosctl "*) printf 'another talosctl' > "$3"; exit ;; esac`, talosctl, "/usr/local/bin/talosctl in the tools image does not have sha256 " + sha256Of("bytes of /usr/local/bin/talosctl")},
		"a hung talosctl":  {"EXTRACT_SECONDS=1", `case "$*" in "cp mitstack-gateway-tools:/usr/local/bin/talosctl "*) exec sleep 60 ;; esac`, talosctl, "did not copy out of the tools image within 1s"},
		"no manifest":      {"", `case "$*" in *argocd.yaml*) echo 'Error response from daemon: Could not find the file /stub/argocd.yaml in container' >&2; exit 1 ;; esac`, "the copy of /stub/argocd.yaml out of the tools image", "Could not find the file /stub/argocd.yaml"},
		"a hung image":     {"COPY_SECONDS=1", "exec sleep 60", "the copy of " + cilium, "did not copy into the gateway's image mirror within 1s"},
		"no tools image":   {"TOOLS_IMAGE=", "", "its start", "tools.env names no tools image"},
		"a failed read":    {"", `case $1 in create) echo 'Error response from daemon: manifest unknown' >&2; exit 1 ;; esac`, read, "manifest unknown"},
		"a hung read":      {"EXTRACT_SECONDS=1", `case $1 in create) exec sleep 60 ;; esac`, read, "did not read from the gateway's image mirror within 1s"},
		"a failed removal": {"", `case $1 in rm) echo 'Error response from daemon: removal in progress' >&2; exit 1 ;; esac`, "the removal of the tools container", "the tools container did not go"},
	} {
		t.Run(name, func(t *testing.T) {
			run := prepareWith(t, []string{c.settings}, map[string]string{"docker": c.docker}, sha256Of("bytes of /stub/argocd.yaml"), cilium)

			assertPoweredOff(t, run, run.took, time.Second+scriptAllowance, c.stage, c.why)
			if c.stage == talosctl {
				assert.NoFileExists(t, filepath.Join(run.dir, "bin", "talosctl"))
			}
		})
	}
}

func TestPrepareScript_FinishesALargeListCopiedSlowlyButSteadilyWithinEachCopysBound(t *testing.T) {
	const trustManager = "quay.io/jetstack/trust-manager:v0.25.0@sha256:0521921c2a46d14d0417336b20bcde69215ef3164f2977cc939d53c6e5224a17"
	images := []string{cilium, trustManager, cilium, trustManager, cilium}

	run := prepareWith(t, []string{"COPY_SECONDS=2"}, map[string]string{"docker": "sleep 0.6"},
		sha256Of("bytes of /stub/argocd.yaml"), images...)

	require.NoError(t, run.err, run.out)
	assert.FileExists(t, run.completionFile(), "a build whose every copy finished inside its bound, though all of them took longer than one")
	assert.NotContains(t, run.tools.Calls(t), "systemctl poweroff")
	assert.NoFileExists(t, run.console(), "a build that finished wrote to the console")
}
