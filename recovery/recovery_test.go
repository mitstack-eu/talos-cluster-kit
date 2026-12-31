// The recovery brings both stores back on three new servers, refuses while an old one may be alive, stops at the first failed check, and leaves no opened file and no secret behind.
package recovery_test

import (
	"bytes"
	"context"
	"errors"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/recovery"
)

// The changes of a whole recovery, in their order.
var (
	etcdChanges    = []string{"bootstrap --recover-from", "delete node wk-gone"}
	openBaoChanges = []string{"operator init", "openbao-0 restore", "delete pod openbao-0", "delete pod openbao-1", "delete pod openbao-2"}
)

func run(ctx context.Context, r recovery.Recovery) (string, error) {
	var printed bytes.Buffer
	err := r.Run(ctx, &printed)
	return printed.String(), err
}

func TestRun_BringsBothStoresBackPrintsEachStepsTimeAndLeavesNothingOpenedOrSecretBehind(t *testing.T) {
	h := newHelper(t)
	r := h.recovery(t)

	printed, err := run(t.Context(), r)

	require.NoError(t, err, printed)
	assert.Equal(t, append(etcdChanges, openBaoChanges...), h.changes(t), "what the recovery changed:\n%s", printed)
	var steps []string
	for _, step := range regexp.MustCompile(`(?m)^recovery: (.+): \d+ s$`).FindAllStringSubmatch(printed, -1) {
		steps = append(steps, step[1])
	}
	assert.Equal(t, []string{"check the inputs", "receive the keys and the copies", "fetch the tools", "check the admin keys",
		"look for an old control server", "restore etcd", "wait for every etcd member and node", "start an empty OpenBao",
		"load the OpenBao copy", "restart the OpenBao members", "the whole recovery"}, steps, "the steps with a time in:\n%s", printed)
	copied, err := os.ReadFile(r.OpenBaoSnapshot)
	require.NoError(t, err)
	assert.Equal(t, throwawayToken+"\n"+string(copied), h.read(t, "loaded"), "what the active OpenBao member was sent")
	assert.NotRegexp(t, `(?m)^talosctl .* kubeconfig `, strings.Join(h.Calls(t), "\n"), "a key that Talos makes valid for a year")
	h.checkClean(t)
	h.checkSecret(t, printed)
}

func TestRun_RefusesBeforeItChangesAnythingAndNamesWhatIsWrong(t *testing.T) {
	for name, tc := range map[string]struct {
		state, value, step, names string
	}{
		"an old control server that still runs etcd":       {"etcd-10.0.0.98", "Running", "look for an old control server", `cp-2 \(10\.0\.0\.98\).*Running`},
		"an old control server that holds etcd's files":    {"etcd-data-10.0.0.99", ".\nmember\n", "look for an old control server", `cp-3 \(10\.0\.0\.99\).*holds etcd data`},
		"a server that lists nothing of etcd's folder":     {"etcd-data-10.0.0.99", "", "look for an old control server", `could not list the etcd data of cp-3 \(10\.0\.0\.99\)`},
		"a cluster whose API still answers":                {"curl-10.0.0.3:6443", "0", "look for an old control server", `10\.0\.0\.3:6443 answers`},
		"an API that answers with another authority":       {"curl-10.0.0.3:6443", "60", "look for an old control server", `(?s)exit code 60.*10\.0\.0\.3:6443 answers`},
		"a server whose Talos port does not answer":        {"curl-10.0.0.98:50000", "28", "look for an old control server", `port 50000 of cp-2 \(10\.0\.0\.98\) did not answer`},
		"a server that gives the cluster's key no answer":  {"talos-10.0.0.99", "124", "look for an old control server", `cp-3 \(10\.0\.0\.99\) gave.*no answer.*exit code 124`},
		"a server that still starts and has no etcd yet":   {"unregistered-10.0.0.98", "yes", "look for an old control server", `cp-2 \(10\.0\.0\.98\).*may still be starting.*again`},
		"a server that names no machine type":              {"machinetype-10.0.0.97", "", "look for an old control server", `could not read the machine type of cp-1`},
		"a server that carries another name":               {"nodename-10.0.0.97", "cp-9", "look for an old control server", `10\.0\.0\.97 is cp-9, not cp-1`},
		"a server that is a worker":                        {"machinetype-10.0.0.97", "worker", "look for an old control server", `cp-1 \(10\.0\.0\.97\).*worker`},
		"a server whose cluster has its API elsewhere":     {"endpoint-10.0.0.98", "https://10.0.0.7:6443", "look for an old control server", `cp-2 \(10\.0\.0\.98\).*https://10\.0\.0\.7:6443, not.*10\.0\.0\.3:6443`},
		"a server that does not tell where its API is":     {"endpoint-10.0.0.99", "", "look for an old control server", `could not read.*API.*cp-3 \(10\.0\.0\.99\)`},
		"a tool that is not the one the kit pins":          {"sha256sum", "1", "fetch the tools", "talosctl"},
		"a connection that breaks before both copies came": {"ssh", "cut short", "receive the keys and the copies", "bytes arrived"},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHelper(t)
			h.set(t, tc.state, tc.value)

			printed, err := run(t.Context(), h.recovery(t))

			require.Error(t, err, printed)
			assert.Regexp(t, tc.names, printed)
			assert.Contains(t, printed, `recovery: stopped at "`+tc.step+`"`)
			assert.Empty(t, h.changes(t), "what the recovery changed:\n%s", printed)
			h.checkClean(t)
		})
	}
}

func TestRun_RefusesWhileAnAddressTheEtcdCopyNamesMayBeAnOldControlServers(t *testing.T) {
	for name, tc := range map[string]struct {
		answer, machine string
		changes         []string
	}{
		"an old control server answers":                             {"60", "controlplane", []string{}},
		"an old control server takes a connection and stays silent": {"stalls", "", []string{}},
		"the check of the address fails itself":                     {"broken", "", []string{}},
		"a worker holds the address now, and the recovery goes on":  {"60", "worker", append(etcdChanges, openBaoChanges...)},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHelper(t)
			r := h.recovery(t)
			r.EtcdSnapshot = h.input(t, "etcd.snapshot", etcdSnapshot("10.0.0.97", "10.0.0.41"))
			h.set(t, "curl-10.0.0.41:50000", tc.answer)
			h.set(t, "machinetype-10.0.0.41", tc.machine)

			printed, err := run(t.Context(), r)

			assert.Equal(t, tc.changes, h.changes(t), "what the recovery changed:\n%s", printed)
			assert.Equal(t, len(tc.changes) == 0, err != nil, "the recovery refused: %v\n%s", err, printed)
			assert.Equal(t, err != nil, strings.Contains(printed, "10.0.0.41, still answers"), printed)
			assert.Equal(t, tc.answer == "broken", strings.Contains(printed, "10.0.0.41:50000 ended with curl's exit code 2"), printed)
			h.checkClean(t)
		})
	}
}

func TestRun_RefusesAnAdminKeyThatIsValidForLongerThanEightHours(t *testing.T) {
	h := newHelper(t)
	r := h.recovery(t)
	r.Now = func() time.Time { return time.Now().Add(time.Hour) }

	printed, err := run(t.Context(), r)

	require.Error(t, err, printed)
	assert.Contains(t, printed, "longer than 8 hours")
	assert.Contains(t, printed, `recovery: stopped at "check the admin keys"`)
	assert.Empty(t, h.changes(t), "what the recovery changed:\n%s", printed)
	h.checkClean(t)
}

func TestRun_RefusesInputsItCannotRestoreFromBeforeItReachesTheHelperServer(t *testing.T) {
	whole := etcdSnapshot("10.0.0.97")
	altered := append([]byte("X"), whole[1:]...)
	packed := openBaoSnapshot(t)
	half, allButTheEnd := packed[:len(packed)/2], packed[:len(packed)-4]
	for name, tc := range map[string]struct {
		change func(t *testing.T, h *helper, r *recovery.Recovery)
		want   string
	}{
		"an etcd copy that is not there":              {func(t *testing.T, h *helper, r *recovery.Recovery) { r.EtcdSnapshot += ".gone" }, "etcd"},
		"an empty etcd copy":                          {func(t *testing.T, h *helper, r *recovery.Recovery) { h.input(t, "etcd.snapshot", nil) }, "etcd.*empty"},
		"an etcd copy cut short":                      {func(t *testing.T, h *helper, r *recovery.Recovery) { h.input(t, "etcd.snapshot", whole[:3000]) }, "etcd.*incomplete"},
		"an etcd copy with a changed byte":            {func(t *testing.T, h *helper, r *recovery.Recovery) { h.input(t, "etcd.snapshot", altered) }, "etcd.*incomplete"},
		"an etcd copy that names no control server":   {func(t *testing.T, h *helper, r *recovery.Recovery) { h.input(t, "etcd.snapshot", etcdSnapshot()) }, "names no control server"},
		"an empty OpenBao copy":                       {func(t *testing.T, h *helper, r *recovery.Recovery) { h.input(t, "openbao.snapshot", nil) }, "OpenBao.*empty"},
		"an OpenBao copy cut short":                   {func(t *testing.T, h *helper, r *recovery.Recovery) { h.input(t, "openbao.snapshot", half) }, "OpenBao.*incomplete"},
		"an OpenBao copy that lost its last bytes":    {func(t *testing.T, h *helper, r *recovery.Recovery) { h.input(t, "openbao.snapshot", allButTheEnd) }, "OpenBao.*incomplete"},
		"two control servers":                         {func(t *testing.T, h *helper, r *recovery.Recovery) { r.Controls = r.Controls[:2] }, "three.*2"},
		"one address given twice":                     {func(t *testing.T, h *helper, r *recovery.Recovery) { r.Controls[1].Address = r.Controls[0].Address }, "10.0.0.97.*twice"},
		"one name given twice":                        {func(t *testing.T, h *helper, r *recovery.Recovery) { r.Workers = []string{"cp-3"} }, "cp-3.*twice"},
		"a control server without a name":             {func(t *testing.T, h *helper, r *recovery.Recovery) { r.Controls[2].Name = "" }, "10.0.0.99"},
		"a node to keep that the etcd copy never had": {func(t *testing.T, h *helper, r *recovery.Recovery) { r.Workers = []string{"wk-7"} }, "wk-7"},
		"no address of the API":                       {func(t *testing.T, h *helper, r *recovery.Recovery) { r.API = netip.AddrPort{} }, "API"},
		"a file that holds no cluster secrets": {func(t *testing.T, h *helper, r *recovery.Recovery) {
			h.input(t, "secrets.yaml", []byte("key: value-3b9d"))
		}, "secrets"},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHelper(t)
			r := h.recovery(t)
			tc.change(t, h, &r)

			printed, err := run(t.Context(), r)

			require.Error(t, err)
			assert.Regexp(t, tc.want, err.Error())
			assert.Contains(t, err.Error(), "check the inputs", "the step it stopped at")
			assert.NotContains(t, printed+err.Error(), "value-3b9d", "the content of a file")
			assert.Empty(t, h.Calls(t), "the programs it ran")
			h.checkClean(t)
		})
	}
}

func TestRun_SaysThatNothingWasSentWhenTheHelperServerRefusesTheLogin(t *testing.T) {
	h := newHelper(t)
	h.set(t, "ssh", "refused")

	printed, err := run(t.Context(), h.recovery(t))

	require.ErrorContains(t, err, "nothing was sent")
	assert.Contains(t, printed, "Permission denied")
	assert.Len(t, h.Calls(t), 1, "the logins")
}

func TestRun_SaysThatNothingWasSentWhenItIsInterruptedBetweenTheLoginAndTheScript(t *testing.T) {
	h := newHelper(t)
	r := h.recovery(t)
	ctx, interrupt := context.WithCancel(t.Context())
	r.Now = func() time.Time { interrupt(); return time.Now() }

	_, err := run(ctx, r)

	require.ErrorIs(t, err, context.Canceled)
	require.ErrorContains(t, err, "nothing was sent")
	assert.Len(t, h.Calls(t), 1, "the logins")
}

func TestRun_WaitsForItsWholeBoundWhenEachWatchEndsAtOnce(t *testing.T) {
	h := newHelper(t)
	h.set(t, "restarted-2", "down")
	h.set(t, "watches-until-up", "20")
	t.Setenv("RECOVERY_WAIT_SECONDS", "120")

	printed, err := run(t.Context(), h.recovery(t))

	require.NoError(t, err, printed)
}

func TestRun_StopsAtTheFirstStepThatFailsAndChangesNothingAfterIt(t *testing.T) {
	for name, tc := range map[string]struct {
		state, value, step, names string
		changes                   []string
	}{
		"etcd refuses the copy":                     {"bootstrap", "1", "restore etcd", `restore of etcd on cp-1.*10\.0\.0\.3:6443.*old Node`, etcdChanges[:1]},
		"a member of etcd stays a learner":          {"members", "10.0.0.97 1 cp-1 https://10.0.0.97:2380 https://10.0.0.97:2379 true\n", "wait for every etcd member and node", "10.0.0.97", etcdChanges},
		"a member of etcd is listed and down":       {"health-10.0.0.99", "Fail", "wait for every etcd member and node", "10.0.0.99", etcdChanges},
		"a node never gets ready":                   {"ready", "cp-1 True\ncp-2 Unknown\ncp-3 True\nwk-1 True\n", "wait for every etcd member and node", "cp-2", etcdChanges},
		"a node reads ready from the copy alone":    {"heard-wk-1", heardBefore, "wait for every etcd member and node", "wk-1", etcdChanges},
		"an OpenBao member is initialised already":  {"initialised-2", "true", "start an empty OpenBao", "openbao-2 is initialised already", etcdChanges},
		"an OpenBao member does not tell its state": {"status-2", "refused", "start an empty OpenBao", "openbao-2.*the pod refused", etcdChanges},
		"the first OpenBao member never starts":     {"pods", "pod/openbao-1\n", "start an empty OpenBao", "openbao-0", etcdChanges},
		"OpenBao does not start":                    {"init", "2", "start an empty OpenBao", "openbao-0 did not confirm", append(etcdChanges, "operator init")},
		"an OpenBao member stays sealed":            {"sealed-1", "true", "start an empty OpenBao", "openbao-1", append(etcdChanges, "operator init")},
		"OpenBao refuses the copy":                  {"restore", "2", "load the OpenBao copy", "", append(etcdChanges, openBaoChanges[:2]...)},
		"an OpenBao member does not come back up":   {"restarted-1", "down", "restart the OpenBao members", "openbao-1", append(etcdChanges, openBaoChanges[:4]...)},
		"OpenBao keeps the empty store":             {"throwaway", "known", "restart the OpenBao members", "still holds the empty store", append(etcdChanges, openBaoChanges...)},
		"OpenBao does not tell which store it has":  {"throwaway", "unread", "restart the OpenBao members", "the pod refused", append(etcdChanges, openBaoChanges...)},
		"the second OpenBao member is not made yet": {"pods", "pod/openbao-0\n", "", "", append(etcdChanges, openBaoChanges...)},
		"an OpenBao member is up a heartbeat later": {"restarted-2", "down", "", "", append(etcdChanges, openBaoChanges...)},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHelper(t)
			h.set(t, tc.state, tc.value)

			printed, err := run(t.Context(), h.recovery(t))

			assert.Equal(t, tc.step != "", err != nil, "the recovery failed: %v\n%s", err, printed)
			if tc.step != "" {
				assert.Regexp(t, `(?s)`+tc.names+`.*recovery: stopped at "`+tc.step+`"`, printed)
			}
			assert.Equal(t, tc.changes, h.changes(t), "what the recovery changed:\n%s", printed)
			h.checkClean(t)
			h.checkSecret(t, printed)
		})
	}
}

func TestRun_DeletesWhatItOpenedWhenItIsInterruptedAndCountsAsFinishedAfterItsLastStep(t *testing.T) {
	for name, tc := range map[string]struct {
		state, value string
		stopped      bool
		changes      []string
	}{
		"half way":            {"bootstrap", "hangs", true, etcdChanges[:1]},
		"after its last step": {"ssh", "slow to end", false, append(etcdChanges, openBaoChanges...)},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHelper(t)
			h.set(t, tc.state, tc.value)
			begun, err := os.OpenFile(filepath.Join(h.Dir, "begun"), os.O_RDWR, 0)
			require.NoError(t, err)
			defer begun.Close()
			ctx, interrupt := context.WithCancel(t.Context())
			defer interrupt()
			go func() {
				_, _ = begun.Read(make([]byte, 1))
				interrupt()
			}()

			printed, err := run(ctx, h.recovery(t))

			assert.Equal(t, tc.stopped, errors.Is(err, context.Canceled), "%v\n%s", err, printed)
			assert.Equal(t, tc.stopped, strings.Contains(printed, `recovery: stopped at "restore etcd"`), printed)
			assert.Equal(t, tc.changes, h.changes(t), "what the recovery changed:\n%s", printed)
			h.checkClean(t)
			h.checkSecret(t, printed)
		})
	}
}

var openedFolder = regexp.MustCompile(`/dev/shm/[A-Za-z0-9-]+`)

func TestRun_StopsAndDeletesWhatALostConnectionLeftAndNamesItWhenItHadToKillIt(t *testing.T) {
	for connection, tc := range map[string]struct {
		stopSeconds string
		named       bool
		changes     []string
	}{
		"lost":          {"30", false, []string{}},
		"lost half way": {"30", false, etcdChanges[:1]},
		"lost and deaf": {"1", true, []string{}},
	} {
		t.Run(connection, func(t *testing.T) {
			h := newHelper(t)
			h.set(t, "ssh", connection)
			h.set(t, "bootstrap", "hangs")
			t.Setenv("RECOVERY_STOP_SECONDS", tc.stopSeconds)

			_, err := run(t.Context(), h.recovery(t))

			require.ErrorContains(t, err, "how far the recovery got is unknown")
			assert.Equal(t, tc.named, openedFolder.MatchString(err.Error()), "it names the folder: %v", err)
			running, _ := os.ReadFile(filepath.Join("/proc", strings.TrimSpace(h.read(t, "left-running")), "cmdline"))
			assert.Empty(t, running, "the script still runs")
			assert.Equal(t, tc.changes, h.changes(t))
			h.checkClean(t)
		})
	}
}

func TestRun_NamesTheFolderOnAHelperServerThatStaysAway(t *testing.T) {
	h := newHelper(t)
	h.set(t, "ssh", "lost for good")

	_, err := run(t.Context(), h.recovery(t))

	require.Error(t, err)
	folder := openedFolder.FindString(err.Error())
	require.DirExists(t, folder, "the folder the error names: %v", err)
	require.NoError(t, os.RemoveAll(folder))
}

func TestRun_NamesTheFolderItCouldNotDeleteAndSaysWhetherBothStoresAreBack(t *testing.T) {
	for says, bootstrap := range map[string]string{"both stores are back": "0", "the recovery did not finish": "3"} {
		t.Run(says, func(t *testing.T) {
			h := newHelper(t)
			h.set(t, "undeletable", "yes")
			h.set(t, "bootstrap", bootstrap)

			printed, err := run(t.Context(), h.recovery(t))

			require.ErrorContains(t, err, says)
			named := regexp.MustCompile(`could not delete (\S+)`).FindStringSubmatch(printed)
			require.Len(t, named, 2, printed)
			require.NoError(t, os.Chmod(named[1], 0o700), "the folder it names")
		})
	}
}
