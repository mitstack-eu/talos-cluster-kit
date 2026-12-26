package components_test

// A Redis server that is stopped while it takes the writes hands them to another one first, and its Sentinel stays until it has.

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const ownRedisAddress = "10.0.0.2"

func eachRedisSet(t *testing.T, check func(t *testing.T, group string, docs []map[string]any)) {
	t.Helper()
	for group, manifest := range map[string]components.Manifest{"argocd": argoCDOver(t, components.Default(), threeZones...), "harbor": harborOver(t, threeZones...)} {
		t.Run(group, func(t *testing.T) { check(t, group, testutil.Documents(t, manifest.Bytes)) })
	}
}

// stoppingServer is one server that is being stopped, on a clock only sleep moves.
type stoppingServer struct {
	*testutil.Tools
	grace int
	env   []string
	steps map[string][]string
}

// newStoppingServer writes the set's scripts and a Sentinel configuration that names writer, beside a redis-cli with body cli.
func newStoppingServer(t *testing.T, group string, docs []map[string]any, writer, cli string) stoppingServer {
	t.Helper()
	server := stoppingServer{steps: map[string][]string{}, Tools: testutil.NewTools(t, map[string]string{
		"redis-cli": cli,
		"date":      `cat "$HOME/clock"`,
		"sleep":     `echo $(($(cat "$HOME/clock") + $1)) > "$HOME/clock"`,
	})}
	testutil.WriteFile(t, filepath.Join(server.Dir, "clock"), "0")
	testutil.WriteFile(t, filepath.Join(server.Dir, "sentinel.conf"),
		fmt.Sprintf("sentinel myid 1\nsentinel monitor %s %s 6379 2\nsentinel announce-ip \"%s\"\n", group, writer, ownRedisAddress))
	config := testutil.Field(t, testutil.Named(t, docs, "ConfigMap", group+"-redis-ha-configmap"), "data").(map[string]any)
	testutil.WriteFile(t, filepath.Join(server.Dir, "trigger-failover-if-master.sh"), config["trigger-failover-if-master.sh"].(string))

	pod := testutil.Field(t, testutil.Named(t, docs, "StatefulSet", group+"-redis-ha-server"), "spec", "template", "spec")
	server.grace = testutil.Field(t, pod, "terminationGracePeriodSeconds").(int)
	if _, named := testutil.Item(t, pod, "redis", "containers")["env"]; named {
		server.env = []string{"AUTH=secret"}
	}
	for _, container := range []string{"redis", "sentinel"} {
		lifecycle, _ := testutil.Field(t, testutil.Item(t, pod, container, "containers"), "lifecycle").(map[string]any)
		if lifecycle["preStop"] == nil {
			continue
		}
		for _, arg := range testutil.Field(t, lifecycle, "preStop", "exec", "command").([]any) {
			server.steps[container] = append(server.steps[container],
				strings.NewReplacer("/bin/sh", "bash", "/readonly-config", server.Dir, "/data/conf", server.Dir).Replace(arg.(string)))
		}
	}
	return server
}

// stop runs the step container takes before it stops, if it has one, and returns how many seconds it took.
func (server stoppingServer) stop(t *testing.T, container string) (int, error) {
	t.Helper()
	out, err := testutil.RunBash(t, `"$@"`, server.Env(server.env...), server.steps[container]...)
	t.Logf("the step of %s printed:\n%s", container, out)
	clock, readErr := os.ReadFile(filepath.Join(server.Dir, "clock"))
	require.NoError(t, readErr)
	seconds, convErr := strconv.Atoi(strings.TrimSpace(string(clock)))
	require.NoError(t, convErr)
	return seconds, err
}

// handovers counts how often a Sentinel was asked to make another server write.
func (server stoppingServer) handovers(t *testing.T) int {
	t.Helper()
	return strings.Count(strings.Join(server.Calls(t), "\n"), "SENTINEL failover")
}

const givenUp = "given up later: "

// sentinelAnswering is a redis-cli whose Sentinel gives answers in turn, and hands over once it answers OK and does not give up.
func sentinelAnswering(answers ...string) string {
	return `case "$*" in
*"SENTINEL failover"*)
  answers=("` + strings.Join(answers, `" "`) + `")
  tried=$(grep -c "SENTINEL failover" "$HOME/calls.log")
  answer=${answers[$((tried <= ${#answers[@]} ? tried - 1 : ${#answers[@]} - 1))]}
  echo "${answer#` + givenUp + `}"
  if [ "$answer" = OK ]; then sed -i "s/^sentinel monitor \([a-z]*\) [0-9.]*/sentinel monitor \1 10.0.0.3/" "$HOME/sentinel.conf"; touch "$HOME/follows"; fi ;;
*info*) if [ -e "$HOME/follows" ]; then echo role:slave; else echo role:master; fi ;;
esac`
}

func TestRedis_AServerThatWritesAsksItsSentinelAgainUntilAnotherServerWrites(t *testing.T) {
	eachRedisSet(t, func(t *testing.T, group string, docs []map[string]any) {
		server := newStoppingServer(t, group, docs, ownRedisAddress,
			sentinelAnswering("Could not connect to Redis at localhost:26379: Connection refused", "NOGOODSLAVE No suitable replica to promote", givenUp+"OK", "OK"))

		seconds, err := server.stop(t, "redis")

		require.NoError(t, err)
		assert.Equal(t, 4, server.handovers(t), "a refusal, or a handover Sentinel gives up, ends the server while it still writes")
		assert.Less(t, seconds, 10)
	})
}

// A server that still takes writes while another is promoted loses them, though its clients read OK.
func TestRedis_AServerHoldsItsWritesBeforeEachHandoverItAsksFor(t *testing.T) {
	eachRedisSet(t, func(t *testing.T, group string, docs []map[string]any) {
		server := newStoppingServer(t, group, docs, ownRedisAddress, sentinelAnswering("INPROG Failover already in progress", "OK"))

		_, err := server.stop(t, "redis")

		require.NoError(t, err)
		hold := map[string]string{"argocd": "redis-cli -a secret --no-auth-warning -p 6379 CLIENT PAUSE 5000 WRITE", "harbor": "redis-cli --no-auth-warning -p 6379 CLIENT PAUSE 5000 WRITE"}[group]
		ask := "redis-cli -p 26379 SENTINEL failover " + group
		var asked []string
		for _, call := range server.Calls(t) {
			if strings.HasPrefix(call, "redis-cli") && !strings.HasSuffix(call, "ping") {
				asked = append(asked, call)
			}
		}
		assert.Equal(t, []string{hold, ask, hold, ask}, asked)
	})
}

func TestRedis_AServerWhoseSentinelIsGoneGoesOnTakingWritesUntilItStops(t *testing.T) {
	eachRedisSet(t, func(t *testing.T, group string, docs []map[string]any) {
		server := newStoppingServer(t, group, docs, ownRedisAddress, `case "$*" in *26379*) echo "Connection refused" >&2; exit 1 ;; esac`)

		seconds, err := server.stop(t, "redis")

		require.Error(t, err)
		assert.Greater(t, seconds, 10, "one call its Sentinel misses ends the server without a handover")
		assert.NotContains(t, strings.Join(server.Calls(t), "\n"), "PAUSE", "no Sentinel hands over while the writes are held")
	})
}

// The server that wrote reports itself as the writer for some seconds more, and a second handover would move the writes again.
func TestRedis_AServerWhoseSentinelNamesAnotherWriterAsksForNoHandover(t *testing.T) {
	eachRedisSet(t, func(t *testing.T, group string, docs []map[string]any) {
		server := newStoppingServer(t, group, docs, "10.0.0.3", sentinelAnswering("OK"))

		seconds, err := server.stop(t, "redis")

		require.NoError(t, err)
		assert.Zero(t, server.handovers(t))
		assert.Zero(t, seconds)
	})
}

// A Redis told to stop may wait 10 seconds more for a server that follows it, its shutdown-timeout.
func TestRedis_AServerNoOtherCanFollowStopsWithinThePodsTime(t *testing.T) {
	eachRedisSet(t, func(t *testing.T, group string, docs []map[string]any) {
		server := newStoppingServer(t, group, docs, ownRedisAddress, sentinelAnswering("NOGOODSLAVE No suitable replica to promote"))

		seconds, err := server.stop(t, "redis")

		require.Error(t, err, "the kubelet reports no failed handover")
		assert.Greater(t, server.handovers(t), 10)
		assert.Less(t, seconds+10, server.grace)
	})
}

// A Sentinel tells the others which server writes every two seconds, so three more seconds let them hear it.
func TestRedis_ASentinelStaysUntilTheServerBesideItHasEndedAndTheOthersKnowTheNewWriter(t *testing.T) {
	eachRedisSet(t, func(t *testing.T, group string, docs []map[string]any) {
		answersFor := func(pings int) string {
			return fmt.Sprintf(`[ "$(grep -c ping "$HOME/calls.log")" -le %d ] || { echo "Connection refused" >&2; exit 1; }; echo "NOAUTH Authentication required."`, pings)
		}
		ended := newStoppingServer(t, group, docs, ownRedisAddress, answersFor(14))
		seconds, err := ended.stop(t, "sentinel")
		require.NoError(t, err)
		assert.Equal(t, 14+3, seconds, "the server took 14 seconds to end")

		stuck := newStoppingServer(t, group, docs, ownRedisAddress, answersFor(1000))
		seconds, err = stuck.stop(t, "sentinel")
		require.NoError(t, err)
		assert.GreaterOrEqual(t, seconds, 50, "a Sentinel that leaves while its server still hands over")
		assert.Less(t, seconds, stuck.grace, "the kubelet kills a Sentinel that waits longer")
	})
}

func TestRedis_RetriesASplitVoteWithinSecondsAndLetsAFollowerJoinItsNewWriterAtOnce(t *testing.T) {
	eachRedisSet(t, func(t *testing.T, group string, docs []map[string]any) {
		config := testutil.Field(t, testutil.Named(t, docs, "ConfigMap", group+"-redis-ha-configmap"), "data").(map[string]any)

		assert.Contains(t, config["sentinel.conf"], "sentinel failover-timeout "+group+" 10000\n", "a Sentinel waits twice this long after a vote no one won")
		assert.Contains(t, config["redis.conf"], "repl-diskless-sync-delay 0\n", "a new writer refuses writes until one server follows it")
	})
}

// Argo CD's chart has each Sentinel forget the servers that went, 30 seconds after it starts.
func TestRedis_ArgoCDsSentinelsStillForgetTheServersThatWent(t *testing.T) {
	docs := testutil.Documents(t, argoCDOver(t, components.Default(), threeZones...).Bytes)
	pod := testutil.Field(t, testutil.Named(t, docs, "StatefulSet", "argocd-redis-ha-server"), "spec", "template", "spec")

	assert.Equal(t, []any{"/bin/sh", "-c", "sleep 30; redis-cli -p 26379 sentinel reset argocd"},
		testutil.Field(t, testutil.Item(t, pod, "sentinel", "containers"), "lifecycle", "postStart", "exec", "command"))
}
