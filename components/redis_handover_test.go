package components_test

// A Redis server that is stopped while it takes the writes hands them to another one first, and its Sentinel stays until it has.

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const (
	ownRedisAddress   = "10.0.0.2"
	otherRedisAddress = "10.0.0.3"
	goneRedisAddress  = "10.0.0.4"
)

func eachRedisSet(t *testing.T, check func(t *testing.T, group string, docs []map[string]any)) {
	t.Helper()
	for group, manifest := range map[string]components.Manifest{"argocd": argoCDOver(t, components.Default(), threeZones...), "harbor": harborOver(t, threeZones...)} {
		t.Run(group, func(t *testing.T) { check(t, group, testutil.Documents(t, manifest.Bytes)) })
	}
}

// silent is a call that no one answers. It lasts as long as its caller's timeout lets it, and longer than any pod without one.
const silent = `{ echo $(($(cat "$HOME/clock") + ${BOUND:-1000})) > "$HOME/clock"; exit 143; }`

// stoppingServer is one server that is being stopped, on a clock only sleep and a silent call move.
type stoppingServer struct {
	*testutil.Tools
	grace int
	env   []string
	steps map[string][]string
}

// newStoppingServer writes a Sentinel configuration that names writer, beside a redis-cli with body cli.
func newStoppingServer(t *testing.T, group string, docs []map[string]any, writer, cli string) stoppingServer {
	t.Helper()
	server := stoppingServer{steps: map[string][]string{}, Tools: testutil.NewTools(t, map[string]string{
		"redis-cli": cli,
		"sleep":     `echo $(($(cat "$HOME/clock") + $1)) > "$HOME/clock"`,
		"timeout":   `export BOUND="$1"; shift; exec "$@"`,
	})}
	testutil.WriteFile(t, filepath.Join(server.Dir, "clock"), "0")
	testutil.WriteFile(t, filepath.Join(server.Dir, "sentinel.conf"), fmt.Sprintf(`sentinel myid 1
sentinel monitor %[1]s %[2]s 6379 2
sentinel known-sentinel %[1]s %[3]s 26379 2
sentinel known-sentinel %[1]s %[4]s 26379 3
sentinel announce-ip "%[5]s"
`, group, writer, goneRedisAddress, otherRedisAddress, ownRedisAddress))

	pod := testutil.Field(t, testutil.Named(t, docs, "StatefulSet", group+"-redis-ha-server"), "spec", "template", "spec")
	server.grace = testutil.Field(t, pod, "terminationGracePeriodSeconds").(int)
	for _, name := range []string{"redis", "sentinel"} {
		container := testutil.Item(t, pod, name, "containers")
		if _, named := container["env"]; named {
			server.env = []string{"AUTH=secret"}
		}
		for event, handler := range testutil.Field(t, container, "lifecycle").(map[string]any) {
			for _, arg := range testutil.Field(t, handler, "exec", "command").([]any) {
				server.steps[name+" "+event] = append(server.steps[name+" "+event],
					strings.NewReplacer("/bin/sh", "bash", "/data/conf", server.Dir).Replace(arg.(string)))
			}
		}
	}
	return server
}

// run runs a container's step, and returns the seconds it slept or waited for an answer.
func (server stoppingServer) run(t *testing.T, step string) (int, error) {
	t.Helper()
	require.NotEmpty(t, server.steps[step])
	out, err := testutil.RunBash(t, `"$@"`, server.Env(server.env...), server.steps[step]...)
	t.Logf("the step %s printed:\n%s", step, out)
	clock, readErr := os.ReadFile(filepath.Join(server.Dir, "clock"))
	require.NoError(t, readErr)
	seconds, convErr := strconv.Atoi(strings.TrimSpace(string(clock)))
	require.NoError(t, convErr)
	return seconds, err
}

// asked returns the calls that hold the clients' writes, release them or ask for a handover, each without its options.
func (server stoppingServer) asked(t *testing.T) []string {
	t.Helper()
	var asked []string
	for _, call := range server.Calls(t) {
		for _, start := range []string{"CLIENT ", "SENTINEL failover "} {
			if i := strings.Index(call, start); i >= 0 && strings.HasPrefix(call, "redis-cli ") {
				asked = append(asked, call[i:])
			}
		}
	}
	return asked
}

const (
	noFollower = "NOGOODSLAVE No suitable replica to promote"
	inProgress = "INPROG Failover already in progress"
)

// answer is what a Sentinel answers to a request for a handover, and the event that follows it.
type answer struct{ says, event string }

// sentinelAnswering is a redis-cli whose Sentinel gives answers in turn, and closes each subscription after the last one.
func sentinelAnswering(answers ...answer) string {
	var says, events []string
	for _, a := range answers {
		says, events = append(says, a.says), append(events, a.event)
	}
	return `publish() { [ ! -p "$HOME/events" ] || { exec 3<>"$HOME/events"; echo "$1" >&3; }; }
case "$*" in
*" -p 6379 "*) ;;
*PSUBSCRIBE*)
  mkfifo "$HOME/events"
  exec 3<>"$HOME/events"
  printf '%s\n' psubscribe '*' 1
  while read -r event <&3; do
    [ "$event" != closed ] || { echo "Error: Server closed the connection" >&2; exit 1; }
    printf '%s\n' pmessage '*' "$event" "a payload"
  done ;;
*get-master-addr-by-name*) awk '$2 == "monitor" { print $4 "\n" $5 }' "$HOME/sentinel.conf" ;;
*"SENTINEL failover"*)
  says=("` + strings.Join(says, `" "`) + `")
  events=("` + strings.Join(events, `" "`) + `")
  i=$(($(grep -c "^redis-cli .*SENTINEL failover" "$HOME/calls.log") - 1))
  echo "${says[i]:-}"
  [ "${events[i]:-}" != +switch-master ] || sed -i 's/^\(sentinel monitor [a-z]*\) [0-9.]*/\1 ` + otherRedisAddress + `/' "$HOME/sentinel.conf"
  publish "${events[i]:-closed}" ;;
esac`
}

func TestRedis_AServerThatWritesAsksItsSentinelAgainUntilAnotherServerWrites(t *testing.T) {
	eachRedisSet(t, func(t *testing.T, group string, docs []map[string]any) {
		server := newStoppingServer(t, group, docs, ownRedisAddress, sentinelAnswering(
			answer{noFollower, "+slave"}, answer{"OK", "-failover-abort-slave-timeout"}, answer{inProgress, "-failover-abort-not-elected"}, answer{"OK", "+switch-master"}))

		seconds, err := server.run(t, "redis preStop")

		require.NoError(t, err)
		hold, ask, release := "CLIENT PAUSE 20000 WRITE", "SENTINEL failover "+group, "CLIENT UNPAUSE"
		assert.Equal(t, []string{hold, ask, release, hold, ask, hold, ask, hold, ask}, server.asked(t),
			"a write taken while another server is promoted is lost, and one that is held while none can be is held for nothing")
		assert.Zero(t, seconds, "the step waits by the clock and not for its Sentinel's word")
	})
}

func TestRedis_AServerHearsItsSentinelBeforeItAsksForAHandover(t *testing.T) {
	eachRedisSet(t, func(t *testing.T, group string, docs []map[string]any) {
		server := newStoppingServer(t, group, docs, ownRedisAddress, sentinelAnswering(answer{"OK", "+switch-master"}))

		_, err := server.run(t, "redis preStop")

		require.NoError(t, err)
		calls := strings.Join(server.Calls(t), "\n")
		heard, asked := strings.Index(calls, "redis-cli -p 26379 PSUBSCRIBE *"), strings.Index(calls, "SENTINEL failover "+group)
		require.GreaterOrEqual(t, heard, 0, "the server never listens to its Sentinel")
		assert.Less(t, heard, asked, "an event that comes before the subscription is never heard")
	})
}

func TestRedis_AServerSendsItsPasswordWhenItHoldsItsWrites(t *testing.T) {
	eachRedisSet(t, func(t *testing.T, group string, docs []map[string]any) {
		server := newStoppingServer(t, group, docs, ownRedisAddress, sentinelAnswering(answer{"OK", "+switch-master"}))

		_, err := server.run(t, "redis preStop")

		require.NoError(t, err)
		assert.Contains(t, server.Calls(t), map[string]string{
			"argocd": "redis-cli -a secret --no-auth-warning -p 6379 CLIENT PAUSE 20000 WRITE",
			"harbor": "redis-cli --no-auth-warning -p 6379 CLIENT PAUSE 20000 WRITE",
		}[group])
	})
}

func TestRedis_AServerNoOtherCanFollowTakesWritesUntilItStops(t *testing.T) {
	eachRedisSet(t, func(t *testing.T, group string, docs []map[string]any) {
		server := newStoppingServer(t, group, docs, ownRedisAddress, sentinelAnswering(answer{noFollower, "closed"}))

		seconds, err := server.run(t, "redis preStop")

		require.Error(t, err, "the kubelet reports no failed handover")
		assert.Equal(t, []string{"CLIENT PAUSE 20000 WRITE", "SENTINEL failover " + group, "CLIENT UNPAUSE"}, server.asked(t))
		assert.Zero(t, seconds)
	})
}

// The kubelet reports a step that fails, and says nothing of one that uses up the pod's time. A Redis told to stop may wait
// 10 seconds more for a server that follows it, its shutdown-timeout.
func TestRedis_AServerWaitsForItsSentinelsWordWithinThePodsTime(t *testing.T) {
	eachRedisSet(t, func(t *testing.T, group string, docs []map[string]any) {
		server := newStoppingServer(t, group, docs, ownRedisAddress, `case "$*" in *PSUBSCRIBE*) `+silent+` ;; esac`)

		seconds, err := server.run(t, "redis preStop")

		require.Error(t, err)
		assert.Empty(t, server.asked(t), "no Sentinel hands over while the writes are held")
		assert.Greater(t, seconds, 20, "a promotion can take this long")
		assert.Less(t, seconds+10, server.grace, "Redis has no time left to end by itself")
	})
}

func TestRedis_AServerWhoseSentinelFallsSilentWhileItIsAskedReleasesItsWritesAndReportsNoHandover(t *testing.T) {
	for call, asked := range map[string][]string{
		"get-master-addr-by-name": nil,
		"SENTINEL failover":       {"CLIENT PAUSE 20000 WRITE", "SENTINEL failover GROUP", "CLIENT UNPAUSE"},
	} {
		t.Run(call, func(t *testing.T) {
			eachRedisSet(t, func(t *testing.T, group string, docs []map[string]any) {
				server := newStoppingServer(t, group, docs, ownRedisAddress, `case "$*" in
*"`+call+`"*) `+silent+` ;;
*PSUBSCRIBE*) printf '%s\n' psubscribe '*' 1; exit 1 ;;
*get-master-addr-by-name*) printf '%s\n' `+ownRedisAddress+` 6379 ;;
esac`)

				seconds, err := server.run(t, "redis preStop")

				require.Error(t, err, "a Sentinel that names no server passes for one that names another writer")
				assert.Equal(t, strings.ReplaceAll(strings.Join(asked, "\n"), "GROUP", group), strings.Join(server.asked(t), "\n"))
				assert.Less(t, seconds, 5)
			})
		})
	}
}

func TestRedis_AServerWhoseSentinelGoesWhileItAnswersReleasesItsWrites(t *testing.T) {
	eachRedisSet(t, func(t *testing.T, group string, docs []map[string]any) {
		server := newStoppingServer(t, group, docs, ownRedisAddress, sentinelAnswering(answer{"", "closed"}))

		_, err := server.run(t, "redis preStop")

		require.Error(t, err)
		assert.Equal(t, []string{"CLIENT PAUSE 20000 WRITE", "SENTINEL failover " + group, "CLIENT UNPAUSE"}, server.asked(t))
	})
}

// Kubernetes restarts no container of a pod that ends, so a Sentinel that is gone stays gone.
func TestRedis_AServerWhoseSentinelIsGoneStopsAndNeverHoldsItsWrites(t *testing.T) {
	eachRedisSet(t, func(t *testing.T, group string, docs []map[string]any) {
		server := newStoppingServer(t, group, docs, ownRedisAddress, `case "$*" in *26379*) echo "Connection refused" >&2; exit 1 ;; esac`)

		seconds, err := server.run(t, "redis preStop")

		require.Error(t, err)
		assert.Empty(t, server.asked(t), "no Sentinel hands over while the writes are held")
		assert.Zero(t, seconds)
	})
}

// The server that wrote reports itself as the writer for some seconds more, and a second handover would move the writes again.
func TestRedis_AServerWhoseSentinelNamesAnotherWriterAsksForNoHandover(t *testing.T) {
	eachRedisSet(t, func(t *testing.T, group string, docs []map[string]any) {
		server := newStoppingServer(t, group, docs, otherRedisAddress, sentinelAnswering(answer{"OK", "+switch-master"}))

		seconds, err := server.run(t, "redis preStop")

		require.NoError(t, err)
		assert.Empty(t, server.asked(t))
		assert.Zero(t, seconds)
	})
}

func TestRedis_AServerThatFollowsStopsAtOnceWithoutItsSentinel(t *testing.T) {
	eachRedisSet(t, func(t *testing.T, group string, docs []map[string]any) {
		server := newStoppingServer(t, group, docs, otherRedisAddress, silent)

		seconds, err := server.run(t, "redis preStop")

		require.NoError(t, err)
		assert.Zero(t, seconds)
	})
}

// One of the two other Sentinels is gone, and the other one does not name the new writer when it is first asked.
func TestRedis_ASentinelStaysUntilTheServerBesideItHasEndedAndTheOthersKnowTheNewWriter(t *testing.T) {
	for name, first := range map[string]string{"the other names the server that stops": ownRedisAddress, "the other names none": ""} {
		t.Run(name, func(t *testing.T) {
			eachRedisSet(t, func(t *testing.T, group string, docs []map[string]any) {
				server := newStoppingServer(t, group, docs, otherRedisAddress, sentinelBesideAnEndingServer(first))

				seconds, err := server.run(t, "sentinel preStop")

				require.NoError(t, err)
				calls := strings.Join(server.Calls(t), "\n")
				before, after, ended := strings.Cut(calls, "its server ended")
				require.True(t, ended, "the Sentinel leaves while its server still hands over")
				assert.NotContains(t, before, otherRedisAddress)
				question := regexp.MustCompile(`(?m)^redis-cli .*` + otherRedisAddress + ` .*SENTINEL get-master-addr-by-name ` + group + `$`)
				assert.Len(t, question.FindAllString(after, -1), 2, "the Sentinel leaves before the other names the new writer, or asks it without an event")
				assert.Zero(t, seconds, "the step waits by the clock and not for the other Sentinels' word")
			})
		})
	}
}

func sentinelBesideAnEndingServer(first string) string {
	return `case "$*" in
*` + goneRedisAddress + `*) echo "Connection refused" >&2; exit 1 ;;
*"-p 6379 SUBSCRIBE"*)
  if [ -n "${AUTH:-}" ]; then case "$*" in *"-a $AUTH "*) ;; *) echo "NOAUTH Authentication required."; exit 0 ;; esac; fi
  printf '%s\n' subscribe a-channel 1
  echo "its server ended" >> "$HOME/calls.log"
  exit 1 ;;
*` + otherRedisAddress + `*SUBSCRIBE*)
  mkfifo "$HOME/events"
  exec 3<>"$HOME/events"
  printf '%s\n' subscribe +switch-master 1
  while read -r payload <&3; do printf '%s\n' message +switch-master "$payload"; done ;;
*` + otherRedisAddress + `*get-master-addr-by-name*)
  if [ -e "$HOME/told" ]; then printf '%s\n' ` + otherRedisAddress + ` 6379; else
    printf '%s\n' "` + first + `" 6379
    touch "$HOME/told"
    exec 3<>"$HOME/events"
    echo "a payload" >&3
  fi ;;
esac`
}

// A server told to stop can take 40 seconds to hand over and 10 more to end. No other Sentinel names a new writer when no
// server could take over.
func TestRedis_ASentinelOutlastsItsServersHandoverAndLeavesWithinThePodsTime(t *testing.T) {
	eachRedisSet(t, func(t *testing.T, group string, docs []map[string]any) {
		server := newStoppingServer(t, group, docs, ownRedisAddress, `case "$*" in *"-p 6379 SUBSCRIBE"*) `+silent+` ;; *) exit 1 ;; esac`)

		seconds, err := server.run(t, "sentinel preStop")

		require.NoError(t, err)
		assert.GreaterOrEqual(t, seconds, 50, "the Sentinel leaves while its server still hands over")

		server = newStoppingServer(t, group, docs, ownRedisAddress, `case "$*" in *SUBSCRIBE*) `+silent+` ;; esac`)

		seconds, err = server.run(t, "sentinel preStop")

		require.NoError(t, err)
		assert.Less(t, seconds, server.grace, "a wait for a Sentinel that names no new writer has no end of its own")
	})
}

func TestRedis_RetriesASplitVoteWithinSecondsAndLetsAFollowerJoinItsNewWriterAtOnce(t *testing.T) {
	eachRedisSet(t, func(t *testing.T, group string, docs []map[string]any) {
		config := testutil.Field(t, testutil.Named(t, docs, "ConfigMap", group+"-redis-ha-configmap"), "data").(map[string]any)

		assert.Contains(t, config["sentinel.conf"], "sentinel failover-timeout "+group+" 10000\n", "a Sentinel waits twice this long after a vote no one won")
		assert.Contains(t, config["redis.conf"], "repl-diskless-sync-delay 0\n", "a new writer refuses writes until one server follows it")
	})
}

func TestRedis_ArgoCDsSentinelsStillForgetTheServersThatWentHalfAMinuteAfterTheyStart(t *testing.T) {
	docs := testutil.Documents(t, argoCDOver(t, components.Default(), threeZones...).Bytes)
	server := newStoppingServer(t, "argocd", docs, ownRedisAddress, `echo "after $(cat "$HOME/clock") seconds" >> "$HOME/calls.log"`)

	_, err := server.run(t, "sentinel postStart")

	require.NoError(t, err)
	calls := server.Calls(t)
	assert.Equal(t, []string{"redis-cli -p 26379 sentinel reset argocd", "after 30 seconds"}, calls[len(calls)-2:])
}
