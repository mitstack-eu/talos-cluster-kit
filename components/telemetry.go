package components

import (
	"cmp"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/mitstack-eu/talos-cluster-kit/internal/tmpl"
)

const (
	TelemetryName        = "mitstack-telemetry"
	telemetryOTLPService = TelemetryName + "-otlp"
	// TelemetryNamespace is where the Collector's cluster copies run, inside the mesh.
	TelemetryNamespace = "mitstack-telemetry"
	// telemetryClusterCopy names the Collector copy that scrapes the metrics listeners on its node, its account, and the
	// Lease under which one of them reads the cluster's events and metrics.
	telemetryClusterCopy = TelemetryName + "-cluster"
	// telemetryOTLPPort is the Collector's default port for OTLP over HTTP.
	telemetryOTLPPort = "4318"
	// TelemetryOTLPEndpoint is the base URL a pod pushes OTLP to, through a Service that keeps each push on the pod's node.
	TelemetryOTLPEndpoint = "http://" + telemetryOTLPService + ".kube-system.svc.cluster.local:" + telemetryOTLPPort
)

// telemetryCollectionInterval is how often the node copy reads its kubelet and the cluster copy reads the cluster's state.
const telemetryCollectionInterval = "60s"

// telemetryReadMetrics are the names, as the backend stores them, of the cluster's own metrics a kit dashboard or metric
// rule reads.
var telemetryReadMetrics = []string{
	"argocd_app_info",
	"egress_guard_refused_tunnels_total",
	"k8s_container_restarts",
	"k8s_daemonset_desired_scheduled_nodes",
	"k8s_daemonset_ready_nodes",
	"k8s_deployment_available",
	"k8s_deployment_desired",
	"k8s_node_condition_ready",
	"k8s_node_cpu_usage",
	"k8s_node_filesystem_available",
	"k8s_node_filesystem_capacity",
	"k8s_node_filesystem_usage",
	"k8s_node_memory_working_set",
	"k8s_pod_cpu_usage",
	"k8s_pod_memory_working_set",
	"k8s_pod_phase",
	"k8s_statefulset_desired_pods",
	"k8s_statefulset_ready_pods",
	"k8s_volume_available",
	"k8s_volume_capacity",
	"up",
	"vault_core_unsealed",
}

// telemetryRootCauseMetrics are the names no dashboard or rule reads yet, which a person tracing why a pod, a node or a
// Job broke reads.
var telemetryRootCauseMetrics = []string{
	"container_memory_working_set",
	"k8s_container_memory_limit",
	"k8s_container_ready",
	"k8s_job_failed_pods",
	"k8s_node_memory_available",
}

// telemetryDatabaseBackupMetrics are when a CloudNativePG database's archive and base backup last worked and last failed,
// kept for a builder's own backup alert, since no kit dashboard or rule reads them.
var telemetryDatabaseBackupMetrics = []string{
	"cnpg_pg_stat_archiver_last_archived_time",
	"cnpg_pg_stat_archiver_last_failed_time",
	"barman_cloud_cloudnative_pg_io_last_available_backup_timestamp",
	"barman_cloud_cloudnative_pg_io_last_failed_backup_timestamp",
}

// telemetryKeptMetrics are the names under which the cluster's own metrics leave it.
var telemetryKeptMetrics = slices.Concat(telemetryReadMetrics, telemetryRootCauseMetrics, telemetryDatabaseBackupMetrics)

// keptMetricsPattern matches each OTLP metric name the backend stores under a kept name, since it turns each dot of a
// name into an underscore.
func keptMetricsPattern() string {
	names := make([]string, len(telemetryKeptMetrics))
	for i, name := range telemetryKeptMetrics {
		names[i] = strings.ReplaceAll(regexp.QuoteMeta(name), "_", "[._]")
	}
	return "^(?:" + strings.Join(names, "|") + ")$"
}

// ServiceLogPort is the port on each node's loopback where the host copy of the Collector takes the lines of each Talos
// service and of the kernel.
const ServiceLogPort = 5170

// collectorImage is the pinned opentelemetry-collector-contrib release, by digest.
var collectorImage = Image{
	Name:   "docker.io/otel/opentelemetry-collector-contrib",
	Tag:    "0.163.1",
	Digest: "sha256:1175b03003053962012f5a231f5567f66a3e8fdb960c7835c0e48f7aa1555806",
}

// TelemetryExport is the OTLP backend the block requires, as that resource outputs it; the zero export runs no Collector.
type TelemetryExport struct {
	// Resource is the required resource's type, whose push token the lease job leases.
	Resource        string
	MetricsEndpoint string
	LogsEndpoint    string
	// TracesEndpoint is empty for a backend that keeps no traces, whose Collector then exports none.
	TracesEndpoint string
	// TokenHeader is the header that carries the bare push token.
	TokenHeader string
}

func (e TelemetryExport) IsZero() bool {
	return e == TelemetryExport{}
}

var headerFieldName = regexp.MustCompile("^[!#$%&'*+.^_`|~0-9A-Za-z-]+$")

func (e TelemetryExport) validate() error {
	var errs []error
	endpoints := []struct{ signal, address string }{{"metrics", e.MetricsEndpoint}, {"logs", e.LogsEndpoint}}
	if e.TracesEndpoint != "" {
		endpoints = append(endpoints, struct{ signal, address string }{"traces", e.TracesEndpoint})
	}
	for _, endpoint := range endpoints {
		if u, err := url.Parse(endpoint.address); err != nil || u.Scheme != "https" || u.Hostname() == "" {
			errs = append(errs, fmt.Errorf("the telemetry export's %s endpoint %q is no https address", endpoint.signal, endpoint.address))
		}
	}
	if e.TokenHeader == "" {
		errs = append(errs, errors.New("the telemetry export names no header for the push token"))
	} else if !headerFieldName.MatchString(e.TokenHeader) {
		errs = append(errs, fmt.Errorf("the telemetry export's push token header %q is no header name", e.TokenHeader))
	}
	if e.Resource == "" {
		errs = append(errs, errors.New("the telemetry export names no resource to lease the push token of"))
	}
	return errors.Join(errs...)
}

// telemetryBackend is a backend's host and port, and its CIDR when the host is an address, which no DNS name rule matches.
type telemetryBackend struct{ Host, Port, CIDR string }

// clusterCopyBackends are where a validated export takes the cluster copy's metrics and logs, each host and port once.
func (e TelemetryExport) clusterCopyBackends() []telemetryBackend {
	var backends []telemetryBackend
	for _, endpoint := range []string{e.MetricsEndpoint, e.LogsEndpoint} {
		u, _ := url.Parse(endpoint)
		backend := telemetryBackend{Host: u.Hostname(), Port: cmp.Or(u.Port(), "443")}
		if ip, err := netip.ParseAddr(backend.Host); err == nil {
			backend.CIDR = netip.PrefixFrom(ip, ip.BitLen()).String()
		}
		if !slices.Contains(backends, backend) {
			backends = append(backends, backend)
		}
	}
	return backends
}

//go:embed telemetry/collector.yaml
var telemetryTemplate string

var telemetryCollector = tmpl.Must("the telemetry Collector", telemetryTemplate)

// TelemetryCollector renders the Collector that pushes the cluster's events, metrics and pod logs, each node's Talos
// service and kernel lines, and the metrics, logs and, when e keeps traces, the spans its pods push to it, to e, tagged
// with subscription, and scrapes Argo CD's application controller and each OpenBao member, egress guard pod and
// CloudNativePG instance from the cluster copy on its node, whose namespace and token Secret come with the lease job.
func (s Set) TelemetryCollector(e TelemetryExport, subscription string) ([]Manifest, error) {
	if e.IsZero() {
		return nil, nil
	}
	if err := e.validate(); err != nil {
		return nil, err
	}
	data := map[string]any{
		"Image":                 collectorImage.Ref(),
		"SubscriptionID":        subscription,
		"MetricsEndpoint":       e.MetricsEndpoint,
		"LogsEndpoint":          e.LogsEndpoint,
		"TracesEndpoint":        e.TracesEndpoint,
		"TokenHeader":           e.TokenHeader,
		"OpenBaoAddress":        s.openBaoAddress(),
		"EgressGuard":           s.egressGuard(),
		"CollectionInterval":    telemetryCollectionInterval,
		"KeptMetrics":           keptMetricsPattern(),
		"DatabaseBackupMetrics": strings.Join(telemetryDatabaseBackupMetrics, "|"),
		"OTLPService":           telemetryOTLPService,
		"OTLPPort":              telemetryOTLPPort,
		"ServiceLogPort":        ServiceLogPort,
		"Namespace":             TelemetryNamespace,
		"ClusterCopy":           telemetryClusterCopy,
		"Backends":              e.clusterCopyBackends(),
	}
	sums := map[string]string{}
	for _, which := range []string{"node", "cluster", "host"} {
		config, err := tmpl.Execute(telemetryCollector.Lookup(which+"Config"), data)
		if err != nil {
			return nil, err
		}
		sum := sha256.Sum256(config)
		sums[which] = hex.EncodeToString(sum[:])
	}
	data["ConfigSHA256"] = sums
	out, err := tmpl.Execute(telemetryCollector, data)
	if err != nil {
		return nil, err
	}
	return []Manifest{{Name: TelemetryName, Path: "components/telemetry/collector.yaml", Bytes: out}}, nil
}

// egressGuard is the namespace, name and metrics port of the egress guard the set runs, or none for a set without it.
func (s Set) egressGuard() map[string]string {
	if !slices.ContainsFunc(s.Served, func(m Manifest) bool { return m.Name == egressGuardManifestName }) {
		return nil
	}
	return map[string]string{"Namespace": EgressGuardNamespace, "Name": EgressGuardName, "MetricsPort": strconv.Itoa(EgressGuardMetricsPort)}
}

// openBaoAddress is what a scrape job makes an OpenBao member's name into to reach it, whose doubled $ the Collector
// reads as one, or empty for a set without OpenBao.
func (s Set) openBaoAddress() string {
	members := s.openBaoMembers()
	if len(members) == 0 {
		return ""
	}
	return "$$1" + strings.TrimPrefix(members[0]["Host"], members[0]["Pod"])
}

// openBaoMembers is the pod and host of each OpenBao member the set runs, or none for a set without OpenBao.
func (s Set) openBaoMembers() []map[string]string {
	if !slices.ContainsFunc(s.Served, func(m Manifest) bool { return m.Name == OpenBaoName }) {
		return nil
	}
	members := make([]map[string]string, OpenBaoMembers)
	for i := range members {
		pod, host := OpenBaoMember(i)
		members[i] = map[string]string{"Pod": pod, "Host": host}
	}
	return members
}
