package report

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/mitstack-eu/talos-cluster-kit/components"
)

// kubeList is the part of a kubectl list this file reads.
type kubeList struct {
	Items []struct {
		Metadata struct {
			Name      string            `json:"name"`
			Namespace string            `json:"namespace"`
			Labels    map[string]string `json:"labels"`
		} `json:"metadata"`
	} `json:"items"`
}

// CopySubjects maps each block id to the subject its copies' account names, from the service accounts carrying the copy
// label of rules inside namespaces carrying its guard-only label. It leaves out, and logs, an account in any other
// namespace, a label value the rules' check refuses, and every account of a block id that two accounts claim.
func CopySubjects(rules EgressRules, namespaces, accounts []byte, log io.Writer) (map[string]string, error) {
	if err := rules.check(); err != nil {
		return nil, err
	}
	var ns, sa kubeList
	if err := json.Unmarshal(namespaces, &ns); err != nil {
		return nil, fmt.Errorf("the namespace list is no kubectl list: %w", err)
	}
	if err := json.Unmarshal(accounts, &sa); err != nil {
		return nil, fmt.Errorf("the service account list is no kubectl list: %w", err)
	}
	guardOnly := map[string]bool{}
	for _, n := range ns.Items {
		guardOnly[n.Metadata.Name] = n.Metadata.Labels[rules.GuardOnlyLabel] == rules.GuardOnlyValue
	}
	claims := map[string][]string{}
	for _, a := range sa.Items {
		block, labelled := a.Metadata.Labels[rules.CopyLabel]
		if !labelled {
			continue
		}
		subject := "system:serviceaccount:" + a.Metadata.Namespace + ":" + a.Metadata.Name
		if !guardOnly[a.Metadata.Namespace] {
			logLine(log, "left out %q: its namespace %q is not guard-only", subject, a.Metadata.Namespace)
			continue
		}
		if err := rules.CheckBlockID(block); err != nil {
			logLine(log, "left out %q: %v", subject, err)
			continue
		}
		claims[block] = append(claims[block], subject)
	}
	subjects := map[string]string{}
	for _, block := range slices.Sorted(maps.Keys(claims)) {
		if claimed := claims[block]; len(claimed) > 1 {
			slices.Sort(claimed)
			logLine(log, "left out block %q: %d accounts claim it, %s", block, len(claimed), strings.Join(quoted(claimed), ", "))
			continue
		}
		subjects[block] = claims[block][0]
	}
	return subjects, nil
}

func logLine(log io.Writer, format string, args ...any) {
	_, _ = fmt.Fprintf(log, "copy subjects: "+format+"\n", args...)
}

func quoted(values []string) []string {
	out := make([]string, len(values))
	for i, v := range values {
		out[i] = strconv.Quote(v)
	}
	return out
}

// GuardDenyList is every range no tunnel reaches: the fixed ranges, then each node address as a range of one address,
// sorted and each once.
func GuardDenyList(fixed []netip.Prefix, nodes []netip.Addr) []string {
	var ranges []string
	for _, p := range fixed {
		ranges = append(ranges, p.Masked().String())
	}
	for _, a := range nodes {
		ranges = append(ranges, netip.PrefixFrom(a.Unmap(), a.Unmap().BitLen()).String())
	}
	slices.Sort(ranges)
	return slices.Compact(ranges)
}

// NodeAddresses is each internal and external address kubectl lists for the cluster's nodes.
func NodeAddresses(nodes []byte) ([]netip.Addr, error) {
	var list struct {
		Items []struct {
			Status struct {
				Addresses []struct{ Type, Address string } `json:"addresses"`
			} `json:"status"`
		} `json:"items"`
	}
	if err := json.Unmarshal(nodes, &list); err != nil {
		return nil, fmt.Errorf("the node list is no kubectl list: %w", err)
	}
	var addrs []netip.Addr
	for _, n := range list.Items {
		for _, a := range n.Status.Addresses {
			if a.Type != "InternalIP" && a.Type != "ExternalIP" {
				continue
			}
			addr, err := netip.ParseAddr(a.Address)
			if err != nil {
				return nil, fmt.Errorf("a node lists the %s %q: %w", a.Type, a.Address, err)
			}
			addrs = append(addrs, addr)
		}
	}
	return addrs, nil
}

// TalosAddresses is each address in talosctl's stream of node address resources, public ones among them, which a node
// without a cloud controller never lists to Kubernetes.
func TalosAddresses(stream []byte) ([]netip.Addr, error) {
	dec := json.NewDecoder(strings.NewReader(string(stream)))
	var addrs []netip.Addr
	for {
		var resource struct {
			Spec struct {
				Addresses []string `json:"addresses"`
			} `json:"spec"`
		}
		err := dec.Decode(&resource)
		if errors.Is(err, io.EOF) {
			return addrs, nil
		}
		if err != nil {
			return nil, fmt.Errorf("talosctl's node addresses are no stream of resources: %w", err)
		}
		for _, raw := range resource.Spec.Addresses {
			prefix, err := netip.ParsePrefix(raw)
			if err != nil {
				return nil, fmt.Errorf("a node holds the address %q: %w", raw, err)
			}
			addrs = append(addrs, prefix.Addr())
		}
	}
}

// ReachJob is the platform's reach route's answer: the copies' token keys, and each block's subject and hosts.
type ReachJob struct {
	Version string          `json:"version"`
	Keys    json.RawMessage `json:"keys"`
	Blocks  []ReachBlock    `json:"blocks"`
}

type ReachBlock struct {
	Block   string      `json:"block"`
	Subject string      `json:"subject,omitempty"`
	Hosts   []ReachHost `json:"hosts"`
}

type ReachHost struct {
	Host string `json:"host"`
	Port int    `json:"port"`
}

// GuardPolicy is the guard's Cilium policy: lookups of each host of job and of the platform's origin through Cilium's
// DNS proxy, and each host on its port, every one by exact name. It refuses a job holding any host the reach-host rule of
// rules refuses, so a malformed job leaves the last policy in place.
func GuardPolicy(rules EgressRules, job ReachJob, origin *url.URL) ([]byte, error) {
	if err := rules.check(); err != nil {
		return nil, err
	}
	own, err := originHost(rules, origin)
	if err != nil {
		return nil, err
	}
	byPort := map[int][]string{own.Port: {own.Host}}
	names := []string{own.Host}
	for _, b := range job.Blocks {
		for _, h := range b.Hosts {
			if !rules.IsReachHost(h.Host, h.Port) {
				return nil, fmt.Errorf("the reach set of block %q names %q on port %d, which is no exact host on a port a copy may reach", b.Block, h.Host, h.Port)
			}
			byPort[h.Port] = append(byPort[h.Port], h.Host)
			names = append(names, h.Host)
		}
	}
	egress := []any{map[string]any{
		"toEndpoints": []any{map[string]any{"matchLabels": map[string]any{"k8s:io.kubernetes.pod.namespace": "kube-system", "k8s:k8s-app": "kube-dns"}}},
		"toPorts": []any{map[string]any{
			"ports": []any{map[string]any{"port": "53", "protocol": "UDP"}, map[string]any{"port": "53", "protocol": "TCP"}},
			"rules": map[string]any{"dns": matchNames(names)},
		}},
	}}
	for _, port := range slices.Sorted(maps.Keys(byPort)) {
		egress = append(egress, map[string]any{
			"toFQDNs": matchNames(byPort[port]),
			"toPorts": []any{map[string]any{"ports": []any{map[string]any{"port": strconv.Itoa(port), "protocol": "TCP"}}}},
		})
	}
	return json.Marshal(map[string]any{
		"apiVersion": "cilium.io/v2",
		"kind":       "CiliumNetworkPolicy",
		"metadata":   map[string]any{"name": components.EgressGuardName, "namespace": components.EgressGuardNamespace},
		"spec": map[string]any{
			"endpointSelector": map[string]any{"matchLabels": map[string]any{"k8s:app.kubernetes.io/name": components.EgressGuardName}},
			"egress":           egress,
		},
	})
}

func originHost(rules EgressRules, origin *url.URL) (ReachHost, error) {
	if origin == nil || origin.Scheme != "https" || origin.Hostname() == "" {
		return ReachHost{}, fmt.Errorf("the platform origin %v is no https origin", origin)
	}
	port := 443
	if raw := origin.Port(); raw != "" {
		var err error
		if port, err = strconv.Atoi(raw); err != nil {
			return ReachHost{}, fmt.Errorf("the platform origin %v names the port %q: %w", origin, raw, err)
		}
	}
	host := strings.ToLower(origin.Hostname())
	if !rules.IsReachHost(host, port) {
		return ReachHost{}, fmt.Errorf("the platform origin %v is no exact host on a port the guard may reach", origin)
	}
	return ReachHost{Host: host, Port: port}, nil
}

func matchNames(hosts []string) []any {
	sorted := slices.Compact(slices.Sorted(slices.Values(hosts)))
	out := make([]any, len(sorted))
	for i, h := range sorted {
		out[i] = map[string]any{"matchName": h}
	}
	return out
}
