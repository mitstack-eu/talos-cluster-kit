// scratch-cluster refuses to start while a scratch key, the egress address, the run's label or a build's tools image is missing, and names no key's value.
package main

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var scratchValues = map[string]string{
	keyHetznerToken:   "hetzner-value-1f9c",
	keyGitHubOwner:    "owner-value-77ab",
	keyGitHubToken:    "github-value-0d3e",
	keyScalewayAccess: "scw-access-value-5a21",
	keyScalewaySecret: "scw-secret-value-9be4",
	keyEgress:         "203.0.113.7",
}

func envWithout(unset ...string) func(string) string {
	return func(key string) string {
		for _, u := range unset {
			if key == u {
				return ""
			}
		}
		return scratchValues[key]
	}
}

func TestCLI_RefusesBeforeStartingWhileAScratchKeyIsUnset(t *testing.T) {
	for _, tc := range []struct {
		name  string
		unset []string
	}{
		{"GITHUB_SCRATCH_OWNER unset names that key", []string{keyGitHubOwner}},
		{"GITHUB_SCRATCH_TOKEN unset names that key", []string{keyGitHubToken}},
		{"both GitHub keys unset names both", []string{keyGitHubOwner, keyGitHubToken}},
		{"the Hetzner scratch token unset names it", []string{keyHetznerToken}},
		{"a Scaleway scratch key unset names it", []string{keyScalewaySecret}},
		{"the operator's egress address unset names it", []string{keyEgress}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stderr bytes.Buffer
			started := false

			code := cli([]string{"-label", "mit7286"}, envWithout(tc.unset...), &stderr, func(context.Context, inputs) error {
				started = true
				return nil
			})

			assert.Equal(t, exitRefused, code, "the exit code; stderr: %s", stderr.String())
			assert.False(t, started, "the run started while %v is unset", tc.unset)
			for _, key := range tc.unset {
				assert.Contains(t, stderr.String(), key, "the refusal names the unset key")
			}
			for key, value := range scratchValues {
				assert.NotContains(t, stderr.String(), value, "the refusal prints the value of %s", key)
			}
		})
	}
}

func TestCLI_RefusesALabelThatIsNotOneRunName(t *testing.T) {
	for _, label := range []string{"", "ab", "MIT7286", "mit 7286", "mit7286/a", "mit.7286", "7286mit", "a-label-far-longer-than-thirty-characters"} {
		t.Run(label, func(t *testing.T) {
			var stderr bytes.Buffer
			started := false

			code := cli([]string{"-label", label}, envWithout(), &stderr, func(context.Context, inputs) error {
				started = true
				return nil
			})

			assert.Equal(t, exitRefused, code, "the exit code for label %q; stderr: %s", label, stderr.String())
			assert.False(t, started, "the run started with label %q", label)
			assert.Contains(t, stderr.String(), "-label", "the refusal names the flag")
		})
	}
}

func TestCLI_StartsWithTheOwnerAndTokensReadFromTheEnvironment(t *testing.T) {
	var stderr bytes.Buffer
	var got inputs

	code := cli([]string{"-label", "mit7286", "-commit", "bb5dd48190a03ab21ee8e357951686313f2761e7", "-harbor", "-tools-image", testToolsImage},
		envWithout(), &stderr, func(_ context.Context, in inputs) error {
			got = in
			return nil
		})

	require.Equal(t, exitOK, code, "the exit code; stderr: %s", stderr.String())
	assert.Equal(t, runLabel("mit7286"), got.label, "the run's label")
	assert.Equal(t, "bb5dd48190a03ab21ee8e357951686313f2761e7", got.commit, "the kit commit the run builds")
	assert.True(t, got.harbor, "Harbor is switched on")
	assert.Equal(t, testToolsImage, got.toolsImage, "the tools image the kit's CI pushed for the run")
	assert.False(t, got.inCommitTree, "a run you start stands outside the named commit's tree")
	assert.Equal(t, scratchValues[keyGitHubOwner], got.githubOwner, "the repository's owner")
	assert.Equal(t, scratchValues[keyGitHubToken], got.githubToken, "the GitHub token")
	assert.Equal(t, scratchValues[keyHetznerToken], got.hetznerToken, "the Hetzner token")
	assert.Equal(t, scalewayKeys{access: scratchValues[keyScalewayAccess], secret: scratchValues[keyScalewaySecret]}, got.scaleway,
		"the Scaleway keys")
	assert.Equal(t, "203.0.113.7", got.egress.String(), "the address the jump host admits SSH from")
	assert.WithinDuration(t, time.Now(), got.started, time.Minute, "when the run started")
}

func TestCLI_TakesTheAutoscalerEveryLocationAndTelemetryOnlyWhenAsked(t *testing.T) {
	for name, c := range map[string]struct {
		flags                                []string
		autoscaler, everyLocation, telemetry bool
	}{
		"a run with -telemetry":      {flags: []string{"-telemetry"}, telemetry: true},
		"a run with -autoscaler":     {flags: []string{"-autoscaler"}, autoscaler: true},
		"a run with -every-location": {flags: []string{"-every-location"}, everyLocation: true},
		"a run with neither flag":    {},
	} {
		t.Run(name, func(t *testing.T) {
			var stderr bytes.Buffer
			var got inputs
			args := append([]string{"-label", "mit7286", "-tools-image", testToolsImage}, c.flags...)

			code := cli(args, envWithout(), &stderr, func(_ context.Context, in inputs) error {
				got = in
				return nil
			})

			require.Equal(t, exitOK, code, "the exit code; stderr: %s", stderr.String())
			assert.Equal(t, c.autoscaler, got.autoscaler, "the autoscaler after cli(%v)", c.flags)
			assert.Equal(t, c.everyLocation, got.everyLocation, "a worker in every location after cli(%v)", c.flags)
			assert.Equal(t, c.telemetry, got.telemetry, "telemetry after cli(%v)", c.flags)
		})
	}
}

func TestCLI_SwitchesHarborOnWithNoBucketOnlyWhenAskedToKeepItOnTheClustersDisks(t *testing.T) {
	for name, c := range map[string]struct {
		flags          []string
		harbor, onDisk bool
	}{
		"a run with -harbor-on-disk": {flags: []string{"-harbor-on-disk"}, harbor: true, onDisk: true},
		"a run with -harbor":         {flags: []string{"-harbor"}, harbor: true},
		"a run with neither flag":    {},
	} {
		t.Run(name, func(t *testing.T) {
			var stderr bytes.Buffer
			var got inputs
			args := append([]string{"-label", "mit7286", "-tools-image", testToolsImage}, c.flags...)

			code := cli(args, envWithout(), &stderr, func(_ context.Context, in inputs) error {
				got = in
				return nil
			})

			require.Equal(t, exitOK, code, "the exit code; stderr: %s", stderr.String())
			assert.Equal(t, c.harbor, got.harbor, "Harbor after cli(%v)", c.flags)
			assert.Equal(t, c.onDisk, got.harborOnDisk, "Harbor on the cluster's disks after cli(%v)", c.flags)
		})
	}
}

func TestCLI_TakesASlowPushOnlyWhenAsked(t *testing.T) {
	for name, c := range map[string]struct {
		flags []string
		want  time.Duration
	}{
		"beside -harbor":         {flags: []string{"-harbor", "-harbor-slow-push", "90s"}, want: 90 * time.Second},
		"beside -harbor-on-disk": {flags: []string{"-harbor-on-disk", "-harbor-slow-push", "2m"}, want: 2 * time.Minute},
		"not asked for":          {flags: []string{"-harbor"}},
	} {
		t.Run(name, func(t *testing.T) {
			var stderr bytes.Buffer
			var got inputs
			args := append([]string{"-label", "mit7286", "-tools-image", testToolsImage}, c.flags...)

			code := cli(args, envWithout(), &stderr, func(_ context.Context, in inputs) error {
				got = in
				return nil
			})

			require.Equal(t, exitOK, code, "the exit code; stderr: %s", stderr.String())
			assert.Equal(t, c.want, got.harborSlowPush, "how long the slow push lasts after cli(%v)", c.flags)
		})
	}
}

func TestCLI_RefusesASlowPushWithNoHarborOrNoTimeToLast(t *testing.T) {
	const wantsTime = "-harbor-slow-push: it takes a time above zero, such as 90s\n"
	for name, c := range map[string]struct {
		flags []string
		says  string
	}{
		"no Harbor": {flags: []string{"-harbor-slow-push", "90s"},
			says: "-harbor-slow-push pushes to the run's Harbor, so it takes -harbor or -harbor-on-disk beside it"},
		"no time":         {flags: []string{"-harbor-on-disk", "-harbor-slow-push", "0s"}, says: wantsTime},
		"a negative time": {flags: []string{"-harbor-on-disk", "-harbor-slow-push", "-90s"}, says: wantsTime},
		"no unit":         {flags: []string{"-harbor-on-disk", "-harbor-slow-push", "90"}, says: wantsTime},
	} {
		t.Run(name, func(t *testing.T) {
			var stderr bytes.Buffer
			args := append([]string{"-label", "mit7286", "-tools-image", testToolsImage}, c.flags...)

			code := cli(args, envWithout(), &stderr, func(context.Context, inputs) error {
				t.Fatalf("the run started with %v", c.flags)
				return nil
			})

			assert.Equal(t, exitRefused, code, "the exit code; stderr: %s", stderr.String())
			assert.Contains(t, stderr.String(), c.says, "the refusal names the flag and what it takes")
		})
	}
}

func TestCLI_TakesThePoolsServerTypesAndRefusesAListTheKitRefusesBeforeTheRunStarts(t *testing.T) {
	for name, c := range map[string]struct {
		types, says string
		code        int
	}{
		"a dedicated-vCPU type after a shared one": {types: "cpx32,ccx23", code: exitOK},
		"dedicated-vCPU types alone":               {types: "ccx23", code: exitRefused, says: `-pool-server-types: cloudPoolServerTypes: "ccx23" lists no type with shared vCPUs`},
		"a type the pool does not take":            {types: "cpx32,cax21", code: exitRefused, says: `-pool-server-types: cloudPoolServerTypes: "cax21"`},
	} {
		t.Run(name, func(t *testing.T) {
			var stderr bytes.Buffer
			var started []string
			args := []string{"-label", "mit7286", "-tools-image", testToolsImage, "-autoscaler", "-pool-server-types", c.types}

			code := cli(args, envWithout(), &stderr, func(_ context.Context, in inputs) error {
				started = append(started, in.poolServerTypes)
				return nil
			})

			assert.Equal(t, c.code, code, "the exit code; stderr: %s", stderr.String())
			assert.Contains(t, stderr.String(), c.says, "the refusal names the flag and the type")
			if c.code == exitOK {
				assert.Equal(t, []string{c.types}, started, "the pool types the run starts with")
			} else {
				assert.Empty(t, started, "the run started")
			}
		})
	}
}

func TestCLI_TakesTheGatewayEgressPortsOnlyWhenAsked(t *testing.T) {
	for name, c := range map[string]struct {
		flags []string
		want  []int
	}{
		"a run with one port":     {flags: []string{"-gateway-egress-ports", "80"}, want: []int{80}},
		"a run with three ports":  {flags: []string{"-gateway-egress-ports", "1,80,65535"}, want: []int{1, 80, 65535}},
		"a run without the flag":  {},
		"a teardown without them": {flags: []string{"-teardown"}},
	} {
		t.Run(name, func(t *testing.T) {
			var stderr bytes.Buffer
			var got inputs
			args := append([]string{"-label", "mit7286", "-tools-image", testToolsImage}, c.flags...)

			code := cli(args, envWithout(), &stderr, func(_ context.Context, in inputs) error {
				got = in
				return nil
			})

			require.Equal(t, exitOK, code, "the exit code; stderr: %s", stderr.String())
			assert.Equal(t, c.want, got.gatewayEgressPorts, "the gateways' egress ports after cli(%v)", c.flags)
		})
	}
}

func TestCLI_RefusesGatewayEgressPortsThatAreNoListOfPorts(t *testing.T) {
	for _, ports := range []string{"", "0", "65536", "-80", "+80", "http", "80,", "80,,443", "80;443", "80, 443"} {
		t.Run(ports, func(t *testing.T) {
			var stderr bytes.Buffer

			code := cli([]string{"-label", "mit7286", "-tools-image", testToolsImage, "-gateway-egress-ports", ports}, envWithout(), &stderr,
				func(context.Context, inputs) error {
					t.Fatalf("the run started with the gateway egress ports %q", ports)
					return nil
				})

			assert.Equal(t, exitRefused, code, "the exit code for ports %q; stderr: %s", ports, stderr.String())
			assert.Contains(t, stderr.String(), "-gateway-egress-ports: it takes TCP ports from 1 to 65535 with commas between them, such as 80\n",
				"the refusal names the flag and what it takes")
		})
	}
}

func TestCLI_RefusesAnEgressAddressThatIsNoIPv4Address(t *testing.T) {
	for _, egress := range []string{"0.0.0.0/0", "2001:db8::7", "workstation"} {
		t.Run(egress, func(t *testing.T) {
			var stderr bytes.Buffer
			env := func(key string) string {
				if key == keyEgress {
					return egress
				}
				return scratchValues[key]
			}

			code := cli([]string{"-label", "mit7286"}, env, &stderr, func(context.Context, inputs) error {
				t.Fatal("the run started with an egress address that is no IPv4 address")
				return nil
			})

			assert.Equal(t, exitRefused, code, "the exit code; stderr: %s", stderr.String())
			assert.Contains(t, stderr.String(), keyEgress, "the refusal names the key")
		})
	}
}

func TestCLI_RefusesACommitThatIsNoFullHexName(t *testing.T) {
	var stderr bytes.Buffer

	code := cli([]string{"-label", "mit7286", "-commit", "main; rm -rf /"}, envWithout(), &stderr, func(context.Context, inputs) error {
		t.Fatal("the run started with a commit that is no hex name")
		return nil
	})

	assert.Equal(t, exitRefused, code, "the exit code; stderr: %s", stderr.String())
	assert.Contains(t, stderr.String(), "-commit", "the refusal names the flag")
}

func TestCLI_RefusesARunAskingForHarborOnABucketAndOnTheClustersDisks(t *testing.T) {
	var stderr bytes.Buffer
	args := []string{"-label", "mit7286", "-tools-image", testToolsImage, "-harbor", "-harbor-on-disk"}

	code := cli(args, envWithout(), &stderr, func(context.Context, inputs) error {
		t.Fatal("the run started with Harbor asked for on a bucket and on the disks")
		return nil
	})

	assert.Equal(t, exitRefused, code, "the exit code; stderr: %s", stderr.String())
	assert.Contains(t, stderr.String(), "-harbor-on-disk", "the refusal names the flags")
}

func TestCLI_RefusesABuildWithNoToolsImageTheKitsCIPushed(t *testing.T) {
	var stderr bytes.Buffer

	code := cli([]string{"-label", "mit7286", "-harbor"}, envWithout(), &stderr, func(context.Context, inputs) error {
		t.Fatal("the run started a build with no tools image")
		return nil
	})

	assert.Equal(t, exitRefused, code, "the exit code; stderr: %s", stderr.String())
	assert.Contains(t, stderr.String(), "-tools-image", "the refusal names the flag")
	assert.Contains(t, stderr.String(), "scratch_label", "the refusal names the CI input that pushes the image")
}

func TestCLI_TearsDownWithNoToolsImage(t *testing.T) {
	var stderr bytes.Buffer
	var got inputs

	code := cli([]string{"-label", "mit7286", "-teardown"}, envWithout(), &stderr, func(_ context.Context, in inputs) error {
		got = in
		return nil
	})

	require.Equal(t, exitOK, code, "the exit code; stderr: %s", stderr.String())
	assert.True(t, got.teardown, "the run tears down")
}

func TestCLI_MarksTheRunItStartsInsideTheCommitsTree(t *testing.T) {
	var stderr bytes.Buffer
	var got inputs

	code := cli([]string{"-label", "mit7286", "-tools-image", testToolsImage, "-in-commit-tree"}, envWithout(), &stderr,
		func(_ context.Context, in inputs) error {
			got = in
			return nil
		})

	require.Equal(t, exitOK, code, "the exit code; stderr: %s", stderr.String())
	assert.True(t, got.inCommitTree, "the run started inside the named commit's tree")
}
