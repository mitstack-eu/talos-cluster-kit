package testutil

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/siderolabs/talos/pkg/machinery/constants"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"

	"github.com/mitstack-eu/talos-cluster-kit/components"
)

// Update rewrites every golden file a test compares against, when go test runs with -update.
var Update = flag.Bool("update", false, "rewrite the golden files from the current render")

// Golden compares got with the golden file at path, or rewrites the file under -update.
func Golden(t *testing.T, path string, got []byte) {
	t.Helper()
	if *Update {
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, got, 0o644))
	}
	want, err := os.ReadFile(path)
	require.NoError(t, err, "no golden file at %s; run go test with -update to record it", path)
	require.Equal(t, string(want), string(got), "the render differs from %s; run go test with -update to record it on purpose", path)
}

// Reply answers a fake server's call with status and body.
func Reply(w http.ResponseWriter, status int, body string) {
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}

// PolicyCovers matches path as an OpenBao policy path does, a trailing * standing for any rest and a + for one segment.
func PolicyCovers(glob, path string) bool {
	return regexp.MustCompile("^" + strings.NewReplacer(`/\+`, `/[^/]+`, `\*`, `.*`).Replace(regexp.QuoteMeta(glob)) + "$").MatchString(path)
}

// Tools is a directory of fake commands that each append their arguments to one calls log.
type Tools struct {
	Dir   string
	calls string
}

// NewTools writes each fake, a bash body run after its call is logged, into a new directory.
func NewTools(t *testing.T, fakes map[string]string) *Tools {
	t.Helper()
	tools := &Tools{Dir: t.TempDir()}
	tools.calls = filepath.Join(tools.Dir, "calls.log")
	for name, body := range fakes {
		script := "#!/usr/bin/env bash\nset -euo pipefail\nprintf '%s %s\\n' " + name + " \"$*\" >> " + shellQuote(tools.calls) + "\n" + body + "\n"
		require.NoError(t, os.WriteFile(filepath.Join(tools.Dir, name), []byte(script), 0o755))
	}
	return tools
}

// Calls returns each logged call as "<command> <arguments>", in the order they ran.
func (tools *Tools) Calls(t *testing.T) []string {
	t.Helper()
	data, err := os.ReadFile(tools.calls)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	require.NoError(t, err)
	return strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
}

// MemoryDiskGit is a fake git that runs the real one, then exits 128 without output once TMPDIR holds more than pod's
// memory-backed volume tmp may, as a full disk leaves git no room for its log.
func MemoryDiskGit(t *testing.T, pod any) string {
	t.Helper()
	volumes := Field(t, pod, "spec", "volumes").([]any)
	i := slices.IndexFunc(volumes, func(v any) bool { return Field(t, v, "name") == "tmp" })
	require.GreaterOrEqual(t, i, 0, "the pod has no volume tmp")
	mebibytes, ok := strings.CutSuffix(Field(t, volumes[i], "emptyDir", "sizeLimit").(string), "Mi")
	require.True(t, ok, "the volume tmp's size limit is not in Mi")
	return `"$(PATH=${PATH#*:} command -v git)" "$@" || exit
[ "$(du -sm "$TMPDIR" | cut -f1)" -le ` + mebibytes + ` ] || exit 128`
}

// LargeFiles commits two files no Job uses, whose content no compression shrinks, so no Job's memory disk holds both.
func LargeFiles(commit func(name, content string)) {
	for i := range byte(2) {
		content := make([]byte, 9<<20)
		_, _ = rand.NewChaCha8([32]byte{i}).Read(content)
		commit(fmt.Sprintf("large-%d.yaml", i), string(content))
	}
}

// RequireACloneFailureSays checks that run, whose every git call fails, says what that git printed or that it printed nothing.
func RequireACloneFailureSays(t *testing.T, run func(t *testing.T, git string) (string, error)) {
	t.Helper()
	for printed, want := range map[string]string{
		"":                               "git printed nothing",
		"fatal: No space left on device": "fatal: No space left on device",
	} {
		t.Run(want, func(t *testing.T) {
			out, err := run(t, fmt.Sprintf("printf '%%s' '%s' >&2; exit 128", printed))
			require.Error(t, err, "the Job exited 0 without a clone:\n%s", out)
			require.Contains(t, out, "cloning the cluster repository failed: "+want)
		})
	}
}

// Env returns an environment whose PATH finds the fakes before the system's own commands.
func (tools *Tools) Env(extra ...string) []string {
	return append([]string{"PATH=" + tools.Dir + ":" + os.Getenv("PATH"), "HOME=" + tools.Dir}, extra...)
}

// RunBash runs script with bash in env and returns its combined output and exit error.
func RunBash(t *testing.T, script string, env []string, args ...string) (string, error) {
	t.Helper()
	cmd := exec.Command("bash", append([]string{"-c", script, "script"}, args...)...)
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// StartGatewayRegistry runs the registry image the gateway's registry unit runs, named name, on 127.0.0.1:5000 as
// prepare expects, and waits for it to answer.
func StartGatewayRegistry(t *testing.T, unit, name string) {
	t.Helper()
	var start []string
	for line := range strings.Lines(unit) {
		if rest, ok := strings.CutPrefix(line, "ExecStart="); ok {
			start = strings.Fields(rest)
		}
	}
	require.NotEmpty(t, start, "the registry unit has no ExecStart")
	out, err := exec.Command("docker", "run", "-d", "--rm", "--name", name, "--network", "host",
		"-e", "REGISTRY_HTTP_ADDR=127.0.0.1:5000", Startable(t, start[len(start)-1])).CombinedOutput()
	require.NoError(t, err, string(out))
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", name).Run() })
	require.Eventually(t, func() bool {
		resp, err := http.Get("http://127.0.0.1:5000/v2/")
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, time.Minute, time.Second, "the gateway's registry never answered")
}

func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

func Documents(t *testing.T, data []byte) []map[string]any {
	t.Helper()
	var docs []map[string]any
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	for {
		var doc map[string]any
		err := decoder.Decode(&doc)
		if errors.Is(err, io.EOF) {
			return docs
		}
		require.NoError(t, err)
		if doc != nil {
			docs = append(docs, doc)
		}
	}
}

// Stream encodes docs as one YAML stream, each document opened by "---", the inverse of Documents.
func Stream(t *testing.T, docs ...map[string]any) []byte {
	t.Helper()
	var out bytes.Buffer
	for _, doc := range docs {
		data, err := yaml.Marshal(doc)
		require.NoError(t, err)
		out.WriteString("---\n")
		out.Write(data)
	}
	return out.Bytes()
}

// Kind returns the documents of one kind, in their order.
func Kind(docs []map[string]any, kind string) []map[string]any {
	var matching []map[string]any
	for _, doc := range docs {
		if doc["kind"] == kind {
			matching = append(matching, doc)
		}
	}
	return matching
}

// Named returns the one document of kind whose metadata names it name.
func Named(t *testing.T, docs []map[string]any, kind, name string) map[string]any {
	t.Helper()
	of := Kind(docs, kind)
	i := slices.IndexFunc(of, func(doc map[string]any) bool { return Field(t, doc, "metadata", "name") == name })
	require.GreaterOrEqual(t, i, 0, "no %s %s", kind, name)
	return of[i]
}

// ScrapeJobs is each Prometheus scrape job of the telemetry Collector's cluster copy in docs, by the job's name.
func ScrapeJobs(t *testing.T, docs []map[string]any) map[string]any {
	t.Helper()
	config := Documents(t, []byte(Field(t, Named(t, docs, "ConfigMap", "mitstack-telemetry-cluster"), "data", "config.yaml").(string)))[0]
	jobs := map[string]any{}
	for _, job := range Field(t, config, "receivers", "prometheus", "config", "scrape_configs").([]any) {
		jobs[Field(t, job, "job_name").(string)] = job
	}
	return jobs
}

// ScrapedAddress is the address the scrape job dials the pod named pod on, by the rule that rewrites its address, whose
// $$ the Collector reads as $.
func ScrapedAddress(t *testing.T, job any, pod string) string {
	t.Helper()
	rules := Field(t, job, "relabel_configs").([]any)
	i := slices.IndexFunc(rules, func(rule any) bool { return rule.(map[string]any)["target_label"] == "__address__" })
	require.GreaterOrEqual(t, i, 0, "the job rewrites no address: %v", rules)
	require.Equal(t, []any{"__meta_kubernetes_pod_name"}, Field(t, rules[i], "source_labels"))
	return strings.ReplaceAll(Field(t, rules[i], "replacement").(string), "$$1", pod)
}

func Manifest(t *testing.T, name string, lists ...[]components.Manifest) components.Manifest {
	t.Helper()
	manifests := slices.Concat(lists...)
	i := slices.IndexFunc(manifests, func(m components.Manifest) bool { return m.Name == name })
	require.GreaterOrEqual(t, i, 0, "no manifest %s", name)
	return manifests[i]
}

// Pausing is manifests as a release carries them, each part behind a Service serving on for a while once told to stop.
func Pausing(t *testing.T, manifests []components.Manifest) []components.Manifest {
	t.Helper()
	pausing, err := components.ServingWhileStopping(manifests)
	require.NoError(t, err)
	return pausing
}

// PublishedAddressArg is the Traefik argument that names the one address it writes into the status of each Ingress.
const PublishedAddressArg = "--providers.kubernetesingress.ingressendpoint.ip="

func IngressEndpointArgs(t *testing.T, traefik components.Manifest) []string {
	t.Helper()
	return TraefikArgs(t, traefik, ".ingressendpoint.")
}

// TraefikArgs are the arguments of Traefik's DaemonSet that hold part in any case, as Traefik reads their names.
func TraefikArgs(t *testing.T, traefik components.Manifest, part string) []string {
	t.Helper()
	var args []string
	for _, daemonSet := range Kind(Documents(t, traefik.Bytes), "DaemonSet") {
		for _, container := range Field(t, daemonSet, "spec", "template", "spec", "containers").([]any) {
			containerArgs, _ := container.(map[string]any)["args"].([]any)
			for _, arg := range containerArgs {
				if strings.Contains(strings.ToLower(arg.(string)), strings.ToLower(part)) {
					args = append(args, arg.(string))
				}
			}
		}
	}
	return args
}

// Field walks path through nested maps and lists, where a list step is its decimal index.
func Field(t *testing.T, doc any, path ...string) any {
	t.Helper()
	node := doc
	for _, step := range path {
		switch v := node.(type) {
		case map[string]any:
			node = v[step]
		case []any:
			i, err := strconv.Atoi(step)
			require.NoError(t, err, "step %q of %v indexes a list", step, path)
			require.Less(t, i, len(v), "index %s past a list of %d", step, len(v))
			node = v[i]
		default:
			require.Failf(t, "no such field", "step %q of %v reaches %T", step, path, node)
		}
	}
	return node
}

// SyncWave is the Argo CD sync wave doc applies in, 0 when it names none.
func SyncWave(t *testing.T, doc map[string]any) int {
	t.Helper()
	annotations, _ := Field(t, doc, "metadata").(map[string]any)["annotations"].(map[string]any)
	wave, ok := annotations["argocd.argoproj.io/sync-wave"].(string)
	if !ok {
		return 0
	}
	n, err := strconv.Atoi(wave)
	require.NoError(t, err)
	return n
}

// Item is the entry of the list at path in doc that name names, as a container, a volume or a mount is named.
func Item(t *testing.T, doc any, name string, path ...string) map[string]any {
	t.Helper()
	items, _ := Field(t, doc, path...).([]any)
	i := slices.IndexFunc(items, func(item any) bool { return Field(t, item, "name") == name })
	require.GreaterOrEqual(t, i, 0, "no %s in the %v of %v", name, path, doc)
	return items[i].(map[string]any)
}

// Labels are the labels at path in doc as strings, as a CiliumEndpoint takes them.
func Labels(t *testing.T, doc any, path ...string) map[string]string {
	t.Helper()
	out := map[string]string{}
	for k, v := range Field(t, doc, path...).(map[string]any) {
		out[k] = fmt.Sprint(v)
	}
	return out
}

// Flags are a container's --name=value arguments.
func Flags(container map[string]any) map[string]string {
	out := map[string]string{}
	args, _ := container["args"].([]any)
	for _, arg := range args {
		if name, value, ok := strings.Cut(fmt.Sprint(arg), "="); ok && strings.HasPrefix(name, "--") {
			out[strings.TrimPrefix(name, "--")] = value
		}
	}
	return out
}

func ContainerEnv(t *testing.T, container any) map[string]string {
	t.Helper()
	env := map[string]string{}
	for _, e := range Field(t, container, "env").([]any) {
		env[Field(t, e, "name").(string)] = fmt.Sprint(Field(t, e, "value"))
	}
	return env
}

// NodeHolder is the server whose etcd member and Node object stand under a node's name, and when its kubelet last wrote.
type NodeHolder struct {
	Server int64
	Heard  time.Time
}

// MemberID is the etcd member id a stand-in's node report gives the holder.
func (h NodeHolder) MemberID() string { return fmt.Sprintf("%016x", h.Server) }

// SparedBy is whether a removal Job run with env leaves the holder's member and Node object alone, as its script does when a holder that joined etcd is another member than the one env names, or its kubelet wrote after the report env names.
func (h NodeHolder) SparedBy(env map[string]string, joined bool) bool {
	reported, named := env["REPORTED_AT"]
	return named && (h.Heard.UTC().Format(time.RFC3339) > reported || joined && env["MEMBER_ID"] != h.MemberID())
}

// kubeletReference matches each $ the kubelet reads in a container's command, with the (NAME) or the character after it.
var kubeletReference = regexp.MustCompile(`(?s)\$(?:\([^)]*\)|.)`)

// KubeletCommand is container's command and arguments as the kubelet hands them over: each $(NAME) its environment
// gives a plain value filled in, every $(text) it names no variable for kept whole, and each $$ beyond those turned into $.
func KubeletCommand(t *testing.T, container any) []string {
	t.Helper()
	filled := map[string]string{"$$": "$"}
	for _, e := range ListOf(Field(t, container, "env")) {
		filled[fmt.Sprintf("$(%v)", Field(t, e, "name"))] = fmt.Sprint(Field(t, e, "value"))
	}
	var command []string
	for _, word := range slices.Concat(ListOf(Field(t, container, "command")), ListOf(Field(t, container, "args"))) {
		command = append(command, kubeletReference.ReplaceAllStringFunc(word.(string), func(reference string) string {
			if value, ok := filled[reference]; ok {
				return value
			}
			return reference
		}))
	}
	return command
}

// RunContainer runs container's shell script as the kubelet hands it over, in an environment whose PATH finds the fakes
// first and whose other variables are the container's, each replaced by the one of its name in env.
func (tools *Tools) RunContainer(t *testing.T, container any, env ...string) (string, error) {
	t.Helper()
	var given []string
	for name, value := range ContainerEnv(t, container) {
		given = append(given, name+"="+value)
	}
	return RunBash(t, KubeletCommand(t, container)[2], tools.Env(append(given, env...)...))
}

// FreePort is a TCP port on the loopback address that nothing listens on.
func FreePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

// Git runs git with args in dir as a test writer and returns what it prints, trimmed.
func Git(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-c", "user.name=test", "-c", "user.email=test@example.com"}, args...)...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "git %v: %s", args, out)
	return strings.TrimSpace(string(out))
}

// MountedFrom maps each path container mounts to the Secret or ConfigMap behind it in the pod spec, as "secret <name>".
func MountedFrom(t *testing.T, spec, container any) map[string]string {
	t.Helper()
	sources, mounted := map[string]string{}, map[string]string{}
	for _, v := range Field(t, spec, "volumes").([]any) {
		for kind, field := range map[string]string{"secret": "secretName", "configMap": "name"} {
			if source, ok := v.(map[string]any)[kind]; ok {
				sources[Field(t, v, "name").(string)] = kind + " " + Field(t, source, field).(string)
			}
		}
	}
	for _, m := range Field(t, container, "volumeMounts").([]any) {
		mounted[Field(t, m, "mountPath").(string)] = sources[Field(t, m, "name").(string)]
	}
	return mounted
}

// ToleratesControlPlane is whether the pod spec tolerates the NoSchedule taint Talos keeps on its control-plane nodes.
func ToleratesControlPlane(spec any) bool {
	tolerations, _ := spec.(map[string]any)["tolerations"].([]any)
	for _, raw := range tolerations {
		tol, _ := raw.(map[string]any)
		key, _ := tol["key"].(string)
		operator, _ := tol["operator"].(string)
		effect, _ := tol["effect"].(string)
		value, _ := tol["value"].(string)
		keyMatches := key == constants.LabelNodeRoleControlPlane || (key == "" && operator == "Exists")
		valueMatches := operator == "Exists" || value == ""
		if keyMatches && valueMatches && (effect == "" || effect == "NoSchedule") {
			return true
		}
	}
	return false
}
