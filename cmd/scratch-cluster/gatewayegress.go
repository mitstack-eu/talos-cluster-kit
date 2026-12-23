package main

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/mitstack-eu/talos-cluster-kit/components"
)

// gatewayEgressHost is a name reserved for examples, so the check depends on no provider's service.
const gatewayEgressHost = "example.com"

// parsePorts reads a comma-separated list of TCP ports.
func parsePorts(list string) ([]int, error) {
	var ports []int
	for _, part := range strings.Split(list, ",") {
		port, err := strconv.ParseUint(part, 10, 16)
		if err != nil || port == 0 {
			return nil, errors.New("it takes TCP ports from 1 to 65535 with commas between them, such as 80,8080")
		}
		ports = append(ports, int(port))
	}
	return ports, nil
}

// joinPorts writes ports as parsePorts reads them.
func joinPorts(ports []int) string {
	parts := make([]string, len(ports))
	for i, port := range ports {
		parts[i] = strconv.Itoa(port)
	}
	return strings.Join(parts, ",")
}

// checkGatewayEgress fetches a page from outside the cluster on each port the run's flag lists.
func checkGatewayEgress(ctx context.Context, in inputs, a *access) error {
	var failed error
	for _, port := range in.gatewayEgressPorts {
		failed = errors.Join(failed, checkGatewayEgressPort(ctx, in, a, port))
	}
	return failed
}

// checkGatewayEgressPort runs in cert-manager, since the kit's network policy lets that namespace's pods alone reach any
// name on port 80.
func checkGatewayEgressPort(ctx context.Context, in inputs, a *access, port int) error {
	name := probeName(in, "gateway-egress-"+strconv.Itoa(port))
	job := gatewayEgressJob(in, port)
	job["metadata"].(map[string]any)["name"] = name
	log, err := a.runJob(ctx, components.CertManagerNamespace, name, job)
	if err != nil {
		return fmt.Errorf("%w; the probe printed:\n%s", err, log)
	}
	line, err := judgeGatewayEgress(port, log)
	if err != nil {
		return err
	}
	say("%s", line)
	return nil
}

func gatewayEgressURL(port int) string {
	return fmt.Sprintf("http://%s:%d/", gatewayEgressHost, port)
}

// gatewayEgressScript prints "egress <HTTP status> <curl exit>", where curl writes 000 for a call that got no answer.
func gatewayEgressScript(port int) string {
	return fmt.Sprintf(`code=$(curl -sS -o /dev/null --max-time %d -w '%%{http_code}' %s)
echo "egress $code $?"
`, probeSeconds, gatewayEgressURL(port))
}

// judgeGatewayEgress takes any HTTP status as proof, since an answer of any kind crossed a gateway both ways.
func judgeGatewayEgress(port int, log string) (string, error) {
	url := gatewayEgressURL(port)
	for _, line := range strings.Split(log, "\n") {
		fields := strings.Fields(line)
		if len(fields) != 3 || fields[0] != "egress" {
			continue
		}
		if fields[1] == "000" {
			return "", fmt.Errorf("a pod in %s got no HTTP answer from %s (curl exit %s); the probe printed:\n%s",
				components.CertManagerNamespace, url, fields[2], log)
		}
		return fmt.Sprintf("a pod in %s reached %s through a gateway and got HTTP %s", components.CertManagerNamespace, url, fields[1]), nil
	}
	return "", fmt.Errorf("the probe of %s printed no answer line; the probe printed:\n%s", url, log)
}

func gatewayEgressJob(in inputs, port int) map[string]any {
	return probeJobOf(in, probePod{script: gatewayEgressScript(port), app: "gateway-egress-probe"})
}
