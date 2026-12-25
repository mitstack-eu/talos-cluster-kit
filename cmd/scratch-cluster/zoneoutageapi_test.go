// The check tells a node's silence, a gateway's answer and a Redis's new writer from what each of them logs.
package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLongestSilence_IsTheLongestGapBetweenTwoHeartbeatsOrUpToTheOutagesEnd(t *testing.T) {
	at := func(seconds ...int) []time.Time {
		beats := make([]time.Time, len(seconds))
		for i, s := range seconds {
			beats[i] = time.Unix(int64(s), 0)
		}
		return beats
	}
	for name, c := range map[string]struct {
		beats []time.Time
		want  time.Duration
	}{
		"a gap between two heartbeats":            {at(0, 10, 45, 55), 35 * time.Second},
		"no heartbeat from a moment to the end":   {at(0, 10, 20), 40 * time.Second},
		"heartbeats that arrive in another order": {at(50, 40, 10, 20, 30, 0), 10 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, c.want, longestSilence(c.beats, time.Unix(60, 0)))
		})
	}
}

func TestNewWriter_IsTheFirstOneASentinelNamedInItsLog(t *testing.T) {
	log := "2026-12-24T10:00:00.5Z 1:X +sdown master shared 10.96.0.1 6379\n" +
		"2026-12-24T10:00:07.25Z 1:X 24 Dec 2026 10:00:07.250 # +switch-master shared 10.96.0.1 6379 10.96.0.2 6379\n" +
		"2026-12-24T10:09:00Z 1:X +switch-master shared 10.96.0.2 6379 10.96.0.3 6379\nno time +switch-master shared a 1 b 2\n"

	at, writer := newWriter(log)
	none, _ := newWriter("2026-12-24T10:00:00.5Z 1:X +sdown master shared 10.96.0.1 6379\n")

	assert.Equal(t, time.Date(2026, 12, 24, 10, 0, 7, 250_000_000, time.UTC), at, "when")
	assert.Equal(t, "10.96.0.2", writer, "the new writer")
	assert.True(t, none.IsZero(), "a log that names no new writer")
}

func TestLosses_SaysThatNoControlPlaneNodeWasTakenWhenItFindsNone(t *testing.T) {
	w := newOutageWorld(t)
	for id := range int64(3) {
		delete(w.servers, id+1)
	}
	z := w.check(t)

	steps, err := z.losses(t.Context())

	require.NoError(t, err)
	assert.Len(t, steps, 4, "the API load balancer and each location")
	assert.ErrorContains(t, z.results.err(), "NOT TAKEN: the outage of each control-plane node", "the reading nobody took")
}

func TestLosses_TakesTheLocationWhoseGatewayHoldsTheOutboundRouteLast(t *testing.T) {
	for name, c := range map[string]struct {
		route    string
		want     []string
		notTaken string
	}{
		"the first gateway":      {route: "10.0.0.2", want: []string{"nbg1", "hel1", "fsn1"}},
		"the second gateway":     {route: "10.0.0.3", want: []string{"fsn1", "hel1", "nbg1"}},
		"a gateway of no server": {route: "10.0.0.9", want: []string{"fsn1", "nbg1", "hel1"}, notTaken: "NOT TAKEN: how the outbound route moves off a lost gateway"},
	} {
		t.Run(name, func(t *testing.T) {
			w := newOutageWorld(t)
			w.route = c.route
			z := w.check(t)

			steps, err := z.losses(t.Context())

			require.NoError(t, err)
			var got []string
			for _, step := range steps {
				if !step.alone() {
					got = append(got, step.location)
				}
			}
			assert.Equal(t, c.want, got, "the locations in the order they go off")
			if c.notTaken != "" {
				assert.ErrorContains(t, z.results.err(), c.notTaken, "the reading nobody can take")
			} else {
				assert.NoError(t, z.results.err(), "the readings")
			}
		})
	}
}

func TestGatewayPortScript_AsksEachGatewayUnderHetznersNameAndOnItsWebPort(t *testing.T) {
	z := newOutageWorld(t).check(t)
	stubs := t.TempDir()
	curl := "#!/bin/bash\ncase \"$*\" in *'--connect-to api.hetzner.cloud:443:10.0.0.2:8443 https://api.hetzner.cloud/'*) printf ' 401' ;;" +
		" *https://10.0.0.2/*) printf 'no such authority' >&2; printf ' 000'; exit 60 ;; *) printf ' 000'; exit 7 ;; esac\n"
	require.NoError(t, os.WriteFile(filepath.Join(stubs, "curl"), []byte(curl), 0o700))
	cmd := exec.CommandContext(t.Context(), "bash", "-c", z.gatewayPortScript([]string{"10.0.0.2", "10.0.0.3"}))
	cmd.Env = append(os.Environ(), "PATH="+stubs+":"+os.Getenv("PATH"))

	out, err := cmd.Output()
	reads := readerReads(string(out))

	require.NoError(t, err, "the script's end, whatever the gateways answer")
	for what, problem := range map[string]string{
		"passes:10.0.0.2": "", "reached:10.0.0.2": "60 no such authority 000", "passes:10.0.0.3": "7 000", "reached:10.0.0.3": "7 000",
	} {
		require.Len(t, reads[what], 1, "the reads of %s in:\n%s", what, out)
		assert.Equal(t, problem, reads[what][0].problem, "what %s answered", what)
	}
}
