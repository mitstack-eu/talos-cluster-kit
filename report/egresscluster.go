package report

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/netip"
	"os/exec"
	"strings"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/components"
)

// Runner runs a command with stdin and returns its standard output, or an error carrying the first line of its
// standard error.
type Runner func(ctx context.Context, stdin []byte, name string, args ...string) ([]byte, error)

// RunCommand runs a command on the host.
func RunCommand(ctx context.Context, stdin []byte, name string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Stdin = bytes.NewReader(stdin)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		if limit := ctx.Err(); limit != nil {
			err = fmt.Errorf("%w: %w", limit, err)
		}
		return nil, fmt.Errorf("%s %s: %w: %s", name, args[0], err, firstLine(stderr.String()))
	}
	return out, nil
}

// firstLine keeps a command's error short, and kubectl names no Secret's data on it.
func firstLine(s string) string {
	line, _, _ := strings.Cut(strings.TrimSpace(s), "\n")
	if len(line) > 300 {
		line = line[:300]
	}
	return line
}

// KubectlCluster is the policy writer's and the push listener's cluster through kubectl and talosctl.
type KubectlCluster struct {
	Run Runner
}

func (k KubectlCluster) Token(ctx context.Context, namespace, account string, audiences []string, lifetime time.Duration) (string, error) {
	args := []string{"create", "token", account, "--namespace", namespace, "--duration", lifetime.String()}
	for _, a := range audiences {
		args = append(args, "--audience", a)
	}
	out, err := k.Run(ctx, nil, "kubectl", args...)
	if err != nil {
		return "", err
	}
	token := strings.TrimSpace(string(out))
	if token == "" {
		return "", fmt.Errorf("kubectl minted an empty token for %s/%s", namespace, account)
	}
	return token, nil
}

func (k KubectlCluster) Apply(ctx context.Context, object []byte) error {
	_, err := k.Run(ctx, object, "kubectl", "apply", "--server-side", "--force-conflicts",
		"--field-manager", components.EgressPolicyWriter, "--output", "name", "--filename", "-")
	return err
}

// RestartGuard applies the deny digest annotation alone server-side, which the Role's patch grants; kubectl patch would
// first read the Deployment, which the Role does not grant.
func (k KubectlCluster) RestartGuard(ctx context.Context, digest string) error {
	deployment, err := json.Marshal(map[string]any{
		"apiVersion": "apps/v1", "kind": "Deployment",
		"metadata": map[string]any{"name": components.EgressGuardName, "namespace": components.EgressGuardNamespace},
		"spec": map[string]any{"template": map[string]any{
			"metadata": map[string]any{"annotations": map[string]string{DenyDigestAnnotation: digest}},
		}},
	})
	if err != nil {
		return err
	}
	return k.Apply(ctx, deployment)
}

// NodeAddresses reads each node's addresses from Kubernetes, then every address each of those nodes holds from Talos,
// which names a public address Kubernetes may not.
func (k KubectlCluster) NodeAddresses(ctx context.Context) ([]netip.Addr, error) {
	nodes, err := k.Run(ctx, nil, "kubectl", "get", "nodes", "--output", "json")
	if err != nil {
		return nil, err
	}
	listed, err := NodeAddresses(nodes)
	if err != nil {
		return nil, err
	}
	if len(listed) == 0 {
		return nil, fmt.Errorf("kubectl lists no node address")
	}
	var targets []string
	for _, a := range listed {
		targets = append(targets, a.String())
	}
	stream, err := k.Run(ctx, nil, "talosctl", "--nodes", strings.Join(targets, ","), "get", "nodeaddresses", "current", "--output", "json")
	if err != nil {
		return nil, err
	}
	held, err := TalosAddresses(stream)
	if err != nil {
		return nil, err
	}
	return append(listed, held...), nil
}

// ReadCopySubjects lists the namespaces and the service accounts carrying the copy label of rules, and maps them as
// CopySubjects does.
func ReadCopySubjects(ctx context.Context, run Runner, rules EgressRules, log io.Writer) (map[string]string, error) {
	if err := rules.check(); err != nil {
		return nil, err
	}
	namespaces, err := run(ctx, nil, "kubectl", "get", "namespaces", "--output", "json")
	if err != nil {
		return nil, err
	}
	accounts, err := run(ctx, nil, "kubectl", "get", "serviceaccounts", "--all-namespaces",
		"--selector", rules.CopyLabel, "--output", "json")
	if err != nil {
		return nil, err
	}
	return CopySubjects(rules, namespaces, accounts, log)
}
