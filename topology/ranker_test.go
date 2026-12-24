package topology_test

// The ranker orders the autoscaler's groups by Hetzner's stock, and writes the pool's order when it cannot read it.

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

// rankerKubectl's first watch sets the order to FAKE_REVERTED once the ranker has patched it, as Argo CD would.
const rankerKubectl = `
[[ " $* " != *" --request-timeout"* ]] || { echo 'The connection to the server localhost:8080 was refused - did you specify the right host or port?' >&2; exit 1; }
[[ " $* " == *" --watch-only "* || $(tr '\0' ' ' < "/proc/$PPID/cmdline") == "timeout 30s kubectl "* ]] || { echo "kubectl $* has no 30 s bound" >&2; exit 1; }
mkfifo "${fifo:=$HOME/patched.fifo}" 2>/dev/null || true
case "$*" in
  "get configmap "*" --watch-only --output name")
    n=$(( $(cat "$HOME/watches" 2>/dev/null || echo 0) + 1 )); echo "$n" > "$HOME/watches"
    if [ "$n" = 1 ] && [ -n "${FAKE_REVERTED-}" ]; then
      read -r -t 30 _ <> "$fifo" || exit 1
      printf '%s' "$FAKE_REVERTED" > "$HOME/live"
      echo "configmap/$3"
    fi
    read -r -a exits <<<"${FAKE_WATCH_EXITS:-1}"
    exit "${exits[$((n - 1))]:-1}" ;;
  "get configmap "*" --output jsonpath={.data.priorities}")
    [ "${FAKE_GET_EXIT:-0}" = 0 ] || exit "$FAKE_GET_EXIT"
    if [ -e "$HOME/live" ]; then cat "$HOME/live"; else printf '%s' "${FAKE_LIVE-}"; fi ;;
  "patch configmap "*)
    [ "${FAKE_PATCH_EXIT:-0}" = 0 ] || exit "$FAKE_PATCH_EXIT"
    jq -j '.data.priorities' <<<"${*: -1}" > "$HOME/live"
    if [ -n "${FAKE_REVERTED-}" ] && [ ! -e "$HOME/signalled" ]; then : > "$HOME/signalled"; echo > "$fifo"; fi ;;
  *) exit 1 ;;
esac
`

// rankerCurl prints FAKE_STOCK, then the --write-out with the status FAKE_STATUS and the rate limit's reset FAKE_RESET.
const rankerCurl = `
format="" previous=""
for arg in "$@"; do
  case "$arg" in /dev/fd/*|/proc/*) cat "$arg" >> "$HOME/curl-config" ;; esac
  [ "$previous" != --write-out ] || format=$arg
  previous=$arg
done
[ "${FAKE_CURL_EXIT:-0}" = 0 ] || exit "$FAKE_CURL_EXIT"
printf '%s' "$FAKE_STOCK"
format=${format//'%{http_code}'/${FAKE_STATUS:-200}}
printf "${format//'%header{ratelimit-reset}'/${FAKE_RESET-}}"
`

const (
	stockRead = "GET https://api.hetzner.cloud/v1/server_types?per_page=50"
	patch     = "kubectl patch configmap cluster-autoscaler-priority-expander --namespace kube-system "
	rankedAt  = 1796770000
)

// rankedPool prefers a type Hetzner often sells out of, lists a dedicated-vCPU one last and has burst groups.
func rankedPool() *components.AutoscalerInputs {
	return &components.AutoscalerInputs{
		Pool:       components.AutoscalerPool{Min: 1, Max: 20, ServerTypes: []string{"cx43", "cpx32", "cx53", "cpx42", "ccx23"}, Locations: []string{"fsn1", "nbg1", "hel1"}, IdleMinutes: 15},
		NamePrefix: "shop-sub-0123", SnapshotLabels: "mitstack.dev/role=worker-image", Network: "4711", Firewall: "4712",
		ServerLabels: map[string]string{"mitstack.dev/role": "cloud-worker"}, Region: "eu-central",
	}
}

// stock is Hetzner's list of server types: each "<type> in <location>" available but those unsold names, and none missing names.
func stock(unsold []string, missing ...string) string {
	var types []string
	for _, name := range []string{"cx43", "cpx32", "cx53", "cpx42", "ccx23", "cpx62"} {
		var locations []string
		for _, loc := range []string{"fsn1", "nbg1", "hel1", "sin"} {
			if at := name + " in " + loc; !slices.Contains(missing, at) {
				locations = append(locations, fmt.Sprintf(`{"name":%q,"available":%t}`, loc, !slices.Contains(unsold, at)))
			}
		}
		types = append(types, fmt.Sprintf(`{"name":%q,"locations":[%s]}`, name, strings.Join(locations, ",")))
	}
	return `{"server_types":[` + strings.Join(types, ",") + `],"meta":{"pagination":{"next_page":null}}}`
}

// order is the expander's priorities ranking the burst group of each "<type>-<location>" in turn, then each steady one.
func order(pairs ...string) string {
	var groups []string
	for _, kind := range []string{"steady", "burst"} {
		for _, p := range slices.Backward(pairs) {
			groups = append(groups, fmt.Sprintf("%d:\n    - ^shop-sub-0123-%s-%s$\n", 10*(len(groups)+1), kind, p))
		}
	}
	return strings.Join(groups, "")
}

// rendered is the priority ConfigMap's order as the kit renders it for the pool, which Argo CD creates it with.
func rendered(t *testing.T) string {
	t.Helper()
	_, manifests, err := components.Default().Autoscaler(rankedPool(), testutil.ToolsImage)
	require.NoError(t, err)
	docs := testutil.Documents(t, manifests[len(manifests)-1].Bytes)
	return testutil.Field(t, testutil.Named(t, docs, "ConfigMap", "cluster-autoscaler-priority-expander"), "data", "priorities").(string)
}

// runRanker runs the ranker until its watch fails, and returns its fakes, its output and the order it left, "" for none.
func runRanker(t *testing.T, env ...string) (*testutil.Tools, string, string) {
	t.Helper()
	fakes, out, err := runPoolScript(t, *rankedPool(), "ranker", "rank-groups.sh",
		map[string]string{"kubectl": rankerKubectl, "curl": rankerCurl, "date": workerDate}, append([]string{"FAKE_NOW=" + strconv.Itoa(rankedAt)}, env...)...)
	require.Error(t, err, "the ranker ends only on a failure, so the Deployment starts it again")
	written, _ := os.ReadFile(filepath.Join(fakes.Dir, "live"))
	return fakes, out, string(written)
}

func count(calls []string, prefix string) int {
	return len(slices.DeleteFunc(slices.Clone(calls), func(call string) bool { return !strings.HasPrefix(call, prefix) }))
}

func TestRankGroups_RanksEachGroupHetznerSellsNoneOfLastOfItsKindAndWritesThePoolsOrderWhenItCannotReadTheStock(t *testing.T) {
	unsold := []string{"cx43 in fsn1", "cx43 in nbg1", "cx43 in hel1", "cpx32 in fsn1", "cpx32 in nbg1", "cpx32 in hel1", "cx53 in fsn1", "cx53 in nbg1", "cx53 in hel1", "cpx42 in fsn1", "cpx42 in nbg1", "cpx42 in hel1"}
	fallback := "; the autoscaler tries the groups in the pool's order"
	for name, tc := range map[string]struct {
		env         []string
		order, says string
	}{
		"Hetzner sells no shared type anywhere, so the dedicated-vCPU type leads": {[]string{"FAKE_STOCK=" + stock(unsold)},
			order("ccx23-fsn1", "ccx23-nbg1", "ccx23-hel1", "cx43-fsn1", "cx43-nbg1", "cx43-hel1", "cpx32-fsn1", "cpx32-nbg1", "cpx32-hel1", "cx53-fsn1", "cx53-nbg1", "cx53-hel1", "cpx42-fsn1", "cpx42-nbg1", "cpx42-hel1"),
			"Hetzner sells none of cpx32 in fsn1, cpx32 in hel1, cpx32 in nbg1, cpx42 in fsn1, cpx42 in hel1, cpx42 in nbg1, cx43 in fsn1, cx43 in hel1, cx43 in nbg1, cx53 in fsn1, cx53 in hel1, cx53 in nbg1, so their groups rank last"},
		"Hetzner sells no cx43 in fsn1 and lists no cpx42 in hel1": {[]string{"FAKE_STOCK=" + stock(unsold[:1], "cpx42 in hel1")},
			order("cx43-nbg1", "cx43-hel1", "cpx32-fsn1", "cpx32-nbg1", "cpx32-hel1", "cx53-fsn1", "cx53-nbg1", "cx53-hel1", "cpx42-fsn1", "cpx42-nbg1", "ccx23-fsn1", "ccx23-nbg1", "ccx23-hel1", "cx43-fsn1", "cpx42-hel1"),
			"Hetzner sells none of cpx42 in hel1, cx43 in fsn1, so"},
		"Hetzner sells each type everywhere":   {[]string{"FAKE_STOCK=" + stock(nil)}, rendered(t), "Hetzner sells each of the pool's types in each of its locations"},
		"Hetzner cannot be reached":            {[]string{"FAKE_CURL_EXIT=7", "FAKE_STOCK=" + stock(unsold)}, rendered(t), "cannot reach Hetzner" + fallback},
		"Hetzner answers with an error":        {[]string{"FAKE_STATUS=503", `FAKE_STOCK={"error":{}}`}, rendered(t), "Hetzner answered 503" + fallback},
		"Hetzner's answer is no list":          {[]string{"FAKE_STOCK=<html>busy</html>"}, rendered(t), "cannot read Hetzner's server types" + fallback},
		"Hetzner lists the types on two pages": {[]string{"FAKE_STOCK=" + strings.Replace(stock(unsold), `"next_page":null`, `"next_page":2`, 1)}, rendered(t), "more than one page" + fallback},
	} {
		t.Run(name, func(t *testing.T) {
			fakes, out, written := runRanker(t, tc.env...)

			assert.Equal(t, tc.order, written, "every burst group ranks above every steady group, within each kind the groups Hetzner sells keep the "+
				"pool's order ahead of those it sells none of, and an unread stock writes the order the kit renders, never an empty one")
			assert.Contains(t, out, tc.says)
			assert.Equal(t, []string{stockRead}, slices.DeleteFunc(steps(t, fakes), func(s string) bool { return !strings.HasPrefix(s, "GET ") }))
			assert.Equal(t, 1, count(fakes.Calls(t), patch), "one write sets the order")
			assert.Empty(t, slices.DeleteFunc(fakes.Calls(t), regexp.MustCompile(`^curl .*--connect-timeout 5 --max-time 30 |^kubectl |^date `).MatchString),
				"each call but the watch ends within a bound, as rankerKubectl holds kubectl to, since one that hung would stop the ranker with nothing logged")
		})
	}
}

func TestRankGroups_WritesAChangedOrderAloneAgainAtOnceWhenTheConfigMapChangesAndReadsTheStockEachIntervalNotBeforeItsRateLimitResets(t *testing.T) {
	later := "FAKE_NOW_LATER=" + strconv.Itoa(rankedAt+int(components.StockReadEvery.Seconds())+1)
	for name, tc := range map[string]struct {
		env                     []string
		reads, patches, watches int
		written, says           string
	}{
		"the ConfigMap holds the order already": {[]string{"FAKE_LIVE=" + rendered(t)}, 1, 0, 1, "", ""},
		"Argo CD puts the rendered order back": {[]string{"FAKE_STOCK=" + stock([]string{"cx43 in fsn1"}), "FAKE_REVERTED=" + rendered(t)}, 1, 2, 1,
			order("cx43-nbg1", "cx43-hel1", "cpx32-fsn1", "cpx32-nbg1", "cpx32-hel1", "cx53-fsn1", "cx53-nbg1", "cx53-hel1", "cpx42-fsn1", "cpx42-nbg1", "cpx42-hel1", "ccx23-fsn1", "ccx23-nbg1", "ccx23-hel1", "cx43-fsn1"), ""},
		"the API server ends the watch twice":   {[]string{"FAKE_WATCH_EXITS=0 0 1"}, 1, 1, 3, rendered(t), "the watch of the ConfigMap cluster-autoscaler-priority-expander ended with status 1"},
		"the read of the ConfigMap is refused":  {[]string{"FAKE_GET_EXIT=1"}, 1, 0, 1, "", "cannot read the order of the ConfigMap cluster-autoscaler-priority-expander"},
		"the write to the ConfigMap is refused": {[]string{"FAKE_PATCH_EXIT=1"}, 1, 1, 1, "", "cannot write the order to the ConfigMap cluster-autoscaler-priority-expander"},
		"the interval has passed":               {[]string{later}, 2, 1, 1, rendered(t), ""},
		"Hetzner's rate limit holds": {[]string{"FAKE_STATUS=429", "FAKE_RESET=" + strconv.Itoa(rankedAt+600), later}, 1, 1, 1, rendered(t),
			"Hetzner answered 429 and allows the next read in 600 seconds; the autoscaler tries the groups in the pool's order"},
	} {
		t.Run(name, func(t *testing.T) {
			fakes, out, written := runRanker(t, append([]string{"FAKE_STOCK=" + stock(nil)}, tc.env...)...)

			assert.Equal(t, tc.reads, count(steps(t, fakes), stockRead), "a change to the ConfigMap needs no new read of the stock")
			assert.Equal(t, tc.patches, count(fakes.Calls(t), patch), "the ranker writes an order the ConfigMap does not hold, and again once the ConfigMap changes")
			assert.Equal(t, tc.watches, count(fakes.Calls(t), "kubectl get configmap cluster-autoscaler-priority-expander --namespace kube-system --watch-only"),
				"a watch the API server ends is opened again")
			assert.Equal(t, tc.written, written)
			assert.Contains(t, out, tc.says)
		})
	}
}
