// The recovery practice marks both stores before and after it copies them, and judges a recovered cluster by reading those marks through every member, ordering and deleting no server.
package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const practiceState = `state() { if [ -e "$HOME/state-$1" ]; then cat "$HOME/state-$1"; else printf '%s' "$2"; fi; }
`

// practiceKubectl keeps each mark in a file, which every API server and OpenBao member reads unless a test sets what
// one of them reads.
const practiceKubectl = practiceState + `
[[ "$*" =~ (openbao-[0-2]|https://[0-9.]+) ]] && member=${BASH_REMATCH[1]#https://}
[[ "$*" =~ (recovery-practice-(before|after)) ]] && mark=${BASH_REMATCH[1]}
shown() { state "$1-$member" "$(cat "$HOME/$2-$mark" 2> /dev/null || true)"; }
case "$*" in
  *"apply -f -"*)
    applied=$(cat)
    [[ $applied =~ name:\ (recovery-practice-(before|after)) ]] && mark=${BASH_REMATCH[1]} || exit 0
    sed -n 's/.*mark: "\([0-9a-f]*\)".*/\1/p' <<<"$applied" > "$HOME/etcd-$mark" ;;
  *"get configmap"*) [ "$(state "broken-$member" "")" = "" ] || exit 1; shown "$mark" etcd ;;
  *"create token"*) echo jwt-value-61fe ;;
  *"auth/kubernetes/login"*) cat > /dev/null; echo token-value-7c10 ;;
  *"bao status"*) printf '{\n  "is_self": %s\n}\n' "$([ "$member" = openbao-1 ] && echo true || echo false)" ;;
  *"snapshot save"*) cat > /dev/null; printf 'openbao copy' | gzip | head -c "$(state copied 999)" | tee "$HOME/openbao-copy" ;;
  *"bao read"*) cat > /dev/null; value=$(shown "$mark" openbao)
    [ -n "$value" ] || { echo "No value found at kv/data/apps" >&2; exit 2; }
    printf '{\n  "data": {\n    "data": {\n      "mark": "%s"\n    }\n  }\n}\n' "$value" ;;
  *"bao write"*"kv/data"*) sed -n 's/.*"mark":"\([0-9a-f]*\)".*/\1/p' > "$HOME/openbao-$mark" ;;
esac
`

// newPractice stands for a cluster the run built, its jump host and the programs that host runs.
func newPractice(t *testing.T) *testutil.Tools {
	t.Helper()
	tools := testutil.NewTools(t, map[string]string{
		"ssh": practiceState + `[ -z "$(state ssh "")" ] || exit 255; exec bash -c "${!#}"`, "kubectl": practiceKubectl, "sha256sum": "cat > /dev/null",
		"talosctl": `[[ "$*" != *"etcd snapshot"* ]] || printf 'etcd copy' | tee "$HOME/etcd-copy" > "${!#}"`,
		"curl": practiceState + `url="${!#}"
while [ $# -gt 0 ]; do [ "$1" != --output ] || out=$2; shift; done
case $url in
  *talosctl-linux-amd64) cp "$HOME/talosctl" "$out" ;;
  */kubectl) cp "$HOME/kubectl" "$out" ;;
  *) host=${url#https://}; exit "$(state "curl-${host%%/*}" 60)" ;;
esac`})
	t.Setenv("PATH", tools.Dir+":"+os.Getenv("PATH"))
	t.Setenv("HOME", tools.Dir)
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
	require.NoError(t, os.MkdirAll(stateDir(label), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(stateDir(label), "talos-secrets.yaml"), testutil.ReadTestdata(t, "secrets.yaml"), 0o600))
	return tools
}

func practiceHetzner(jumpHost hetznerAnswer) *fakeHetzner {
	const control = `{"id":%,"name":"cp-%","labels":{},"private_net":[{"network":3,"ip":"10.0.0.9%"}]}`
	fake := newFakeHetzner()
	fake.on("GET /networks", listOf("networks", `{"id":3,"name":"net","ip_range":"10.0.0.0/16"}`))
	fake.on("GET /load_balancers", listOf("load_balancers", `{"id":4,"name":"api","private_net":[{"network":3,"ip":"10.0.0.3"}]}`))
	fake.on("GET /servers", jumpHost, listOf("servers", strings.ReplaceAll(control, "%", "7"),
		strings.ReplaceAll(control, "%", "8"), strings.ReplaceAll(control, "%", "9")))
	return fake
}

func practise(t *testing.T, stage string) error {
	t.Helper()
	fake := practiceHetzner(listOf("servers", serverJSON(11, "mit7286-access", "mit7286")))
	in := hetznerInputs()
	in.recoveryPractice = stage

	err := practiseRecovery(t.Context(), fake.client(t), in)

	assert.False(t, slices.ContainsFunc(fake.calls, func(call string) bool { return !strings.HasPrefix(call, "GET ") }),
		"the practice changes something at Hetzner: %v", fake.calls)
	return err
}

func setState(t *testing.T, tools *testutil.Tools, name, value string) {
	t.Helper()
	require.NoError(t, os.WriteFile(filepath.Join(tools.Dir, "state-"+name), []byte(value), 0o600))
}

func TestPractiseRecovery_MarksBothStoresCopiesThemAndThenMarksThemAgain(t *testing.T) {
	tools := newPractice(t)

	err := practise(t, practicePrepare)

	require.NoError(t, err)
	var order []string
	for _, call := range tools.Calls(t) {
		for part, step := range map[string]string{"etcd snapshot ": "copy", "raft snapshot save": "copy",
			"kv/data/apps/app-recovery-practice/recovery-practice-before": "first mark", "kv/data/apps/app-recovery-practice/recovery-practice-after": "later mark"} {
			if (strings.HasPrefix(call, "kubectl ") || strings.HasPrefix(call, "talosctl ")) && strings.Contains(call, part) {
				order = append(order, step)
			}
		}
	}
	assert.Equal(t, []string{"first mark", "copy", "copy", "later mark"}, order)
	for _, store := range []string{"etcd", "openbao"} {
		copied, err := os.ReadFile(filepath.Join(stateDir(label), practiceDir, store+".snapshot"))
		require.NoError(t, err)
		taken, err := os.ReadFile(filepath.Join(tools.Dir, store+"-copy"))
		require.NoError(t, err)
		assert.Equal(t, taken, copied, "the copy of %s the run keeps for the recovery command", store)
		first, err := os.ReadFile(filepath.Join(tools.Dir, store+"-recovery-practice-before"))
		require.NoError(t, err)
		assert.NotContains(t, strings.Join(tools.Calls(t), "\n"), strings.TrimSpace(string(first)), "the mark in an argument")
	}
	for _, secret := range append(testutil.SecretValues(t), "jwt-value-61fe", "token-value-7c10") {
		assert.False(t, strings.Contains(strings.Join(tools.Calls(t), "\n"), secret), "a secret of %d characters shows in an argument", len(secret))
	}
}

func TestPractiseRecovery_NamesTheServerWhoseTalosPortDoesNotAnswerAndMarksNothing(t *testing.T) {
	tools := newPractice(t)
	setState(t, tools, "curl-10.0.0.98:50000", "28")

	err := practise(t, practicePrepare)

	require.ErrorContains(t, err, "port 50000 of cp-8 (10.0.0.98) does not answer")
	assert.NoFileExists(t, filepath.Join(tools.Dir, "etcd-recovery-practice-before"))
}

func TestPractiseRecovery_SaysThatALostConnectionMayLeaveTheScriptRunning(t *testing.T) {
	tools := newPractice(t)
	setState(t, tools, "ssh", "lost")

	err := practise(t, practicePrepare)

	require.ErrorContains(t, err, "admin keys and both copies in /dev/shm/recovery-practice-")
}

func TestPractiseRecovery_NamesTheFolderThatMayHoldACopyWhenTheOtherCannotBeKept(t *testing.T) {
	newPractice(t)
	require.NoError(t, os.MkdirAll(filepath.Join(stateDir(label), practiceDir, "openbao.snapshot"), 0o700))

	err := practise(t, practicePrepare)

	require.ErrorContains(t, err, filepath.Join(stateDir(label), practiceDir)+" may hold a copy")
}

func TestPractiseRecovery_KeepsTheContentOfASecretsFileItCannotReadOutOfItsError(t *testing.T) {
	newPractice(t)
	require.NoError(t, os.WriteFile(filepath.Join(stateDir(label), "talos-secrets.yaml"), []byte("cluster: value-3b9d"), 0o600))

	err := practise(t, practicePrepare)

	require.ErrorContains(t, err, "Talos secrets")
	assert.NotContains(t, err.Error(), "value-3b9d")
}

func TestPractiseRecovery_IsNotPreparedWhenTheCopyOfOpenBaoComesOutCutShort(t *testing.T) {
	tools := newPractice(t)
	setState(t, tools, "copied", "20")

	err := practise(t, practicePrepare)

	require.ErrorContains(t, err, "the copy of OpenBao is incomplete")
	assert.NoFileExists(t, filepath.Join(stateDir(label), practiceDir, practiceMarksFile))
}

func TestPractiseRecovery_RefusesToRunOutOfOrderOrWithoutTheJumpHost(t *testing.T) {
	t.Run("judge before prepare", func(t *testing.T) {
		newPractice(t)

		err := practise(t, practiceJudge)

		require.ErrorContains(t, err, "-recovery-practice prepare")
	})
	t.Run("prepare twice", func(t *testing.T) {
		newPractice(t)
		require.NoError(t, practise(t, practicePrepare))

		err := practise(t, practicePrepare)

		require.ErrorContains(t, err, "prepared")
	})
	t.Run("a jump host that is gone, which it does not make", func(t *testing.T) {
		newPractice(t)
		fake, in := practiceHetzner(listOf("servers")), hetznerInputs()
		in.recoveryPractice = practicePrepare

		err := practiseRecovery(t.Context(), fake.client(t), in)

		require.ErrorContains(t, err, "mit7286-access")
		assert.Zero(t, fake.count("POST /servers"), "the servers it ordered")
	})
}

func TestPractiseRecovery_JudgesTheMarksThroughEveryMemberOfBothStores(t *testing.T) {
	const never, later = "0000", "the mark written after the copy"
	for name, tc := range map[string]struct {
		state, value string
		names        string
	}{
		"both stores are back as they were copied":      {"", "", ""},
		"an API server without the first mark":          {"recovery-practice-before-10.0.0.98", never, "etcd through cp-8 (10.0.0.98) lost the first mark"},
		"an OpenBao member without the first mark":      {"recovery-practice-before-openbao-2", never, "OpenBao through openbao-2 lost the first mark"},
		"an API server that holds the later mark":       {"recovery-practice-after-10.0.0.99", later, "etcd through cp-9 (10.0.0.99) holds the mark written after the copy"},
		"an OpenBao member that holds the later mark":   {"recovery-practice-after-openbao-0", later, "OpenBao through openbao-0 holds the mark written after the copy"},
		"an API server that does not answer the read":   {"broken-10.0.0.97", "yes", "etcd through cp-7 (10.0.0.97) could not be read"},
		"a mark of an earlier, stopped preparation":     {"recovery-practice-after-10.0.0.99", never, ""},
		"a cluster nobody recovered, with every change": {"unrecovered", "", "etcd through cp-7 (10.0.0.97) holds the mark written after the copy"},
	} {
		t.Run(name, func(t *testing.T) {
			tools := newPractice(t)
			require.NoError(t, practise(t, practicePrepare))
			if tc.value == later {
				store := "etcd"
				if strings.Contains(tc.state, "openbao") {
					store = "openbao"
				}
				written, err := os.ReadFile(filepath.Join(tools.Dir, store+"-recovery-practice-after"))
				require.NoError(t, err)
				tc.value = string(written)
			}
			if tc.state != "unrecovered" {
				for _, store := range []string{"etcd", "openbao"} {
					require.NoError(t, os.Remove(filepath.Join(tools.Dir, store+"-recovery-practice-after")))
				}
				setState(t, tools, tc.state, tc.value)
			}

			err := practise(t, practiceJudge)

			if tc.names == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.names)
		})
	}
}

func TestCLI_TakesARecoveryPracticeWithoutAToolsImageAndRefusesAStageItDoesNotKnow(t *testing.T) {
	for name, tc := range map[string]struct {
		args []string
		code int
	}{
		"prepare":             {[]string{"-recovery-practice", "prepare"}, exitOK},
		"judge":               {[]string{"-recovery-practice", "judge"}, exitOK},
		"another stage":       {[]string{"-recovery-practice", "repair"}, exitRefused},
		"beside the teardown": {[]string{"-recovery-practice", "judge", "-teardown"}, exitRefused},
	} {
		t.Run(name, func(t *testing.T) {
			var stderr bytes.Buffer

			code := cli(append([]string{"-label", "mit7286"}, tc.args...), envWithout(), &stderr, func(context.Context, inputs) error { return nil })

			assert.Equal(t, tc.code, code, "the exit code for %v; stderr: %s", tc.args, stderr.String())
		})
	}
}
