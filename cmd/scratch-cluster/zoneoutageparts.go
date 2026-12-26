package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/big"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mitstack-eu/block-kit/helpers/callhold"
	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/openbaoinit"
	"github.com/mitstack-eu/talos-cluster-kit/operator/clusterrepo"
	"github.com/mitstack-eu/talos-cluster-kit/report"
)

const (
	outageNamespace = "zone-outage-check"
	outagePage      = "page"
	outageReader    = "reader"
	pageText        = "the page of the zone outage check\n"
	pageTLS         = "page-tls"
	syncedConfig    = "synced-change"
	// syncedFile lies where the cluster's own Argo CD Application reads, under a name the kit gives none of its files.
	syncedFile = "cluster/zone-outage-check.yaml"
	// spreadCopies is the instance count of a part that is to run one instance in each location.
	spreadCopies = 3
	streamLimit  = 20 * time.Second
	// pushLimit ends a push that hangs on a connection the location took with it, so the next one can start.
	pushLimit  = 2 * time.Minute
	readerMark = "READ"
	// readerLead is how much of a reader's log from before an outage tells whether the reader could reach its target.
	readerLead = time.Minute
	// podPage names a second Service and path for the page's pods, whose own addresses the ingress then calls.
	podPage = "page-by-pod"
)

// pageHost is a name no public zone holds, since every read dials an entrance's address itself.
func pageHost(in inputs) string { return "page." + string(in.label) + ".scratch.invalid" }

// pageCertificate is the page's own certificate and the one root its readers trust.
type pageCertificate struct {
	certificate, key []byte
	roots            *x509.CertPool
}

func mintPageCertificate(host string, now time.Time) (pageCertificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return pageCertificate{}, err
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(now.UnixNano()), Subject: pkix.Name{CommonName: host}, DNSNames: []string{host},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(48 * time.Hour), KeyUsage: x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, template, template, key.Public(), key)
	if err != nil {
		return pageCertificate{}, err
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return pageCertificate{}, err
	}
	minted := pageCertificate{certificate: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		key: pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), roots: x509.NewCertPool()}
	minted.roots.AppendCertsFromPEM(minted.certificate)
	return minted, nil
}

// visitor sends every call to e's address, whatever name the call carries, over a connection it does not keep.
func (z *zoneOutage) visitor(e entrance, roots *x509.CertPool) *http.Client {
	return &http.Client{Transport: &http.Transport{DisableKeepAlives: true,
		TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12},
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			_, port, err := net.SplitHostPort(address)
			if err != nil {
				return nil, err
			}
			return z.dial(ctx, network, net.JoinHostPort(e.address.String(), port))
		}}}
}

// expectPage takes only the check's own page as an answer, since an ingress answers for a page it lost too.
func expectPage(ctx context.Context, client *http.Client, address string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK || string(body) != pageText {
		return fmt.Errorf("answered %s with something other than the page", resp.Status)
	}
	return nil
}

type kubeApply struct {
	path string
	obj  map[string]any
}

// inOutage is an object of the check's own namespace, at the path the API serves it at.
func (z *zoneOutage) inOutage(api, kind, plural, name string, rest map[string]any) kubeApply {
	base := "/apis/" + api
	if !strings.Contains(api, "/") {
		base = "/api/" + api
	}
	obj := map[string]any{"apiVersion": api, "kind": kind, "metadata": map[string]any{"name": name, "namespace": outageNamespace,
		"labels": map[string]string{loopLabel: string(z.in.label), appLabel: outageNamespace}}}
	maps.Copy(obj, rest)
	return kubeApply{base + "/namespaces/" + outageNamespace + "/" + plural + "/" + name, obj}
}

func inZone(zone string) map[string]string { return map[string]string{components.ZoneLabel: zone} }

func appLabels(app string) map[string]string { return map[string]string{appLabel: app} }

// outagePod is the spec of a pod that meets the restricted standard; extra sets further fields of its one container.
func outagePod(image string, command []string, extra map[string]any) map[string]any {
	container := map[string]any{"name": "main", "image": image, "command": command, "securityContext": restrictedContext(),
		"resources": map[string]any{"requests": map[string]string{"cpu": "20m", "memory": "32Mi"},
			"limits": map[string]string{"cpu": "500m", "memory": "128Mi"}}}
	maps.Copy(container, extra)
	return map[string]any{"containers": []any{container},
		"securityContext": map[string]any{"runAsNonRoot": true, "runAsUser": 65532, "runAsGroup": 65532, "fsGroup": 65532}}
}

// pageObjects are the page behind the cluster's ingress, one instance in each location, and a reader on every node.
func (z *zoneOutage) pageObjects(pageImage, readerImage string) []kubeApply {
	namespace := map[string]any{"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]any{"name": outageNamespace,
		// The kit's ingress reaches only a namespace that carries the subscription label.
		"labels": map[string]string{loopLabel: string(z.in.label), controlplane.KeySubscription: z.in.label.subscription()}}}
	page := outagePod(pageImage, []string{"httpd", "-f", "-p", "8080", "-h", "/www"}, map[string]any{
		"readinessProbe": map[string]any{"httpGet": map[string]any{"path": "/", "port": 8080}, "periodSeconds": 2},
		// An instance answers on while the ingress still sends it calls, so no failed read is of the page's own making.
		"lifecycle":    map[string]any{"preStop": map[string]any{"sleep": map[string]any{"seconds": 15}}},
		"volumeMounts": []any{map[string]any{"name": "www", "mountPath": "/www"}}})
	page["volumes"] = []any{map[string]any{"name": "www", "configMap": map[string]any{"name": outagePage}}}
	page["topologySpreadConstraints"] = []any{map[string]any{"maxSkew": 1, "topologyKey": components.ZoneLabel,
		"whenUnsatisfiable": "ScheduleAnyway", "labelSelector": map[string]any{"matchLabels": appLabels(outagePage)}}}
	reader := outagePod(readerImage, []string{"bash", "-c", z.readerScript()}, map[string]any{
		// Each read that waits is a process of its own, and an outage holds many of them at once.
		"resources": map[string]any{"requests": map[string]string{"cpu": "50m", "memory": "64Mi"},
			"limits": map[string]string{"cpu": "1", "memory": "512Mi"}}})
	fromNamespace := func(name string) any {
		return map[string]any{"namespaceSelector": map[string]any{"matchLabels": map[string]string{"kubernetes.io/metadata.name": name}}}
	}
	path := func(at, pathType, service string) any {
		return map[string]any{"path": at, "pathType": pathType,
			"backend": map[string]any{"service": map[string]any{"name": service, "port": map[string]any{"number": 80}}}}
	}
	serviceOf := func(name string) kubeApply {
		return z.inOutage("v1", "Service", "services", name, map[string]any{"spec": map[string]any{
			"selector": appLabels(outagePage), "ports": []any{map[string]any{"port": 80, "targetPort": 8080}}}})
	}
	service := serviceOf(outagePage)
	service.obj["metadata"].(map[string]any)["annotations"] = map[string]string{
		"traefik.ingress.kubernetes.io/service.nativelb":         "true",
		"traefik.ingress.kubernetes.io/service.serverstransport": outageNamespace + "-" + outagePage + "@kubernetescrd"}
	return []kubeApply{
		{"/api/v1/namespaces/" + outageNamespace, namespace},
		z.inOutage("networking.k8s.io/v1", "NetworkPolicy", "networkpolicies", "zone-outage-check", map[string]any{"spec": map[string]any{
			"podSelector": map[string]any{}, "policyTypes": []string{"Ingress", "Egress"}, "egress": []any{map[string]any{}},
			"ingress": []any{map[string]any{"from": []any{fromNamespace("traefik"), fromNamespace(outageNamespace)}}}}}),
		z.inOutage("v1", "ConfigMap", "configmaps", outagePage, map[string]any{"data": map[string]string{"index.html": pageText, podPage: pageText}}),
		z.inOutage("v1", "Secret", "secrets", pageTLS, map[string]any{"type": "kubernetes.io/tls",
			"data": map[string][]byte{"tls.crt": z.page.certificate, "tls.key": z.page.key}}),
		z.inOutage("policy/v1", "PodDisruptionBudget", "poddisruptionbudgets", outagePage, map[string]any{"spec": map[string]any{
			"maxUnavailable": 1, "selector": map[string]any{"matchLabels": appLabels(outagePage)}}}),
		z.inOutage("apps/v1", "Deployment", "deployments", outagePage, map[string]any{"spec": map[string]any{
			"replicas": spreadCopies, "selector": map[string]any{"matchLabels": appLabels(outagePage)},
			"template": map[string]any{"metadata": map[string]any{"labels": appLabels(outagePage)}, "spec": page}}}),
		// A negative count has Traefik keep no connection open, so each request can go to another instance.
		z.inOutage("traefik.io/v1alpha1", "ServersTransport", "serverstransports", outagePage, map[string]any{"spec": map[string]any{"maxIdleConnsPerHost": -1}}),
		service, serviceOf(podPage),
		z.inOutage("networking.k8s.io/v1", "Ingress", "ingresses", outagePage, map[string]any{"spec": map[string]any{
			"ingressClassName": "traefik", "tls": []any{map[string]any{"hosts": []string{pageHost(z.in)}, "secretName": pageTLS}},
			"rules": []any{map[string]any{"host": pageHost(z.in), "http": map[string]any{"paths": []any{
				path("/", "Prefix", outagePage), path("/"+podPage, "Exact", podPage)}}}}}}),
		z.inOutage("apps/v1", "DaemonSet", "daemonsets", outageReader, map[string]any{"spec": map[string]any{
			"selector": map[string]any{"matchLabels": appLabels(outageReader)},
			"template": map[string]any{"metadata": map[string]any{"labels": appLabels(outageReader)}, "spec": reader}}}),
	}
}

// putPage puts the page and its readers on the cluster under a certificate of this run's own.
func (z *zoneOutage) putPage(ctx context.Context) error {
	if z.page.roots == nil {
		minted, err := mintPageCertificate(pageHost(z.in), time.Now())
		if err != nil {
			return err
		}
		z.page = minted
	}
	// The mesh probe's target runs the one small web server the kit pins and its admission policy admits.
	page, err := z.imageOf(ctx, "/apis/apps/v1/namespaces/"+components.MeshProbeNamespace+"/deployments/"+components.MeshProbeNamespace)
	if err != nil {
		return fmt.Errorf("reading the image the page runs: %w", err)
	}
	// A gateway mirrors its own release's images alone, so the readers run the tools image of the release that stands.
	tools, err := z.imageOf(ctx, "/apis/batch/v1/namespaces/"+components.SnapshotNamespace+"/cronjobs/"+report.ReportCronJob)
	if err != nil {
		return fmt.Errorf("reading the image the readers run: %w", err)
	}
	for _, o := range z.pageObjects(page, tools) {
		if err := z.a.apply(ctx, o.path, o.obj); err != nil {
			return fmt.Errorf("putting the check's page on the cluster: %w", err)
		}
	}
	return nil
}

type podTemplate struct {
	Template struct {
		Spec struct {
			Containers []struct {
				Image string `json:"image"`
			} `json:"containers"`
		} `json:"spec"`
	} `json:"template"`
}

// imageOf is the image of the first container of the Deployment or CronJob at path.
func (z *zoneOutage) imageOf(ctx context.Context, path string) (string, error) {
	var workload struct {
		Spec struct {
			podTemplate
			JobTemplate struct {
				Spec podTemplate `json:"spec"`
			} `json:"jobTemplate"`
		} `json:"spec"`
	}
	if err := z.a.get(ctx, path, &workload); err != nil {
		return "", err
	}
	containers := slices.Concat(workload.Spec.Template.Spec.Containers, workload.Spec.JobTemplate.Spec.Template.Spec.Containers)
	if len(containers) == 0 {
		return "", errors.New(path + " has no container")
	}
	return containers[0].Image, nil
}

// The names a reader pod gives what it reads.
const (
	fromPodPage     = "page"
	fromPodAPI      = "api"
	fromPodOutbound = "outbound"
)

// askFunction prints one line for each read, which readerReads takes apart: the mark, the start in milliseconds, what it
// read, the milliseconds it took, curl's exit and curl's words, the HTTP status last.
func (z *zoneOutage) askFunction() string {
	return fmt.Sprintf(`ask() {
  local what=$1 from said ended
  shift
  from=$(date +%%s%%3N)
  said=$(curl -sS -o /dev/null --max-time %d -w ' %%{http_code}' "$@" 2>&1)
  ended=$?
  echo "%s $from $what $(($(date +%%s%%3N) - from)) $ended" $said
}
`, int(z.times.readLimit.Seconds()), readerMark)
}

// readerScript gives an outgoing call less than the second after which a pod sends the first packet of a lost one again,
// since that retry would hide a shorter gap in the way out.
func (z *zoneOutage) readerScript() string {
	return z.askFunction() + fmt.Sprintf(`while :; do
  ask %s --connect-timeout 0.9 --max-time 2 %s/ &
  sleep %g
done &
while :; do
  ask %s http://%s/ &
  ask %s --cacert /var/run/secrets/kubernetes.io/serviceaccount/ca.crt https://kubernetes.default.svc/readyz &
  sleep %g
done
`, fromPodOutbound, z.in.platform, z.times.outgoing.Seconds(), fromPodPage, outagePage, fromPodAPI, z.times.every.Seconds())
}

// readerReads takes a reader pod's log apart; the page needs its 200, and of the API and the outside any answer but a
// server error proves the way there.
func readerReads(log string) map[string][]timedRead {
	reads := map[string][]timedRead{}
	for _, line := range strings.Split(log, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 6 || fields[0] != readerMark {
			continue
		}
		from, errFrom := strconv.ParseInt(fields[1], 10, 64)
		took, errTook := strconv.ParseInt(fields[3], 10, 64)
		status, errStatus := strconv.Atoi(fields[len(fields)-1])
		if errFrom != nil || errTook != nil || errStatus != nil {
			continue
		}
		r := timedRead{at: time.UnixMilli(from), took: time.Duration(took) * time.Millisecond}
		answered := fields[4] == "0" && status > 0 && status < http.StatusInternalServerError
		if fields[2] == fromPodPage {
			answered = fields[4] == "0" && status == http.StatusOK
		}
		if !answered {
			r.problem = strings.Join(fields[4:], " ")
		}
		reads[fields[2]] = append(reads[fields[2]], r)
	}
	return reads
}

// follow hands seen each object of the collection at path, from what it holds now on, until seen is done or ctx ends. It
// opens a stream again when one ends or grows old, since a control-plane node that went off closes none of its own.
func (z *zoneOutage) follow(ctx context.Context, path string, seen func(kubeObject) bool) error {
	separator := "?"
	if strings.Contains(path, "?") {
		separator = "&"
	}
	path += separator + "watch=true"
	return z.until(ctx, func(ctx context.Context) error {
		ctx, cancel := context.WithTimeout(ctx, streamLimit)
		defer cancel()
		return z.a.stream(ctx, path, "objects at "+path, func(object json.RawMessage) (bool, error) {
			var o kubeObject
			if err := json.Unmarshal(object, &o); err != nil {
				return false, err
			}
			return seen(o), nil
		})
	})
}

// followRead follows path as follow does, and returns an error only when seen had nothing lately once ctx ended, since
// what it waited for may then have come unseen. Each stream hands over every object anew, so silence outlasts one.
func (z *zoneOutage) followRead(ctx context.Context, path string, seen func(kubeObject) bool) error {
	var read time.Time
	err := z.follow(ctx, path, func(o kubeObject) bool {
		read = time.Now()
		return seen(o)
	})
	if err != nil && time.Since(read) > 2*streamLimit {
		return err
	}
	return nil
}

// until tries again a moment after each failure, since no signal comes from an API whose control-plane node went off, and
// returns the last failure once ctx ends.
func (z *zoneOutage) until(ctx context.Context, try func(context.Context) error) error {
	for {
		err := try(ctx)
		if err == nil {
			return nil
		}
		if ended := askAgain(ctx, z.times.retry); ended != nil {
			return fmt.Errorf("%w, after %w", ended, err)
		}
	}
}

// untilSpaced is until with a pause that grows, for a try that spends calls of Hetzner's rate limit.
func (z *zoneOutage) untilSpaced(ctx context.Context, try func(context.Context) error) error {
	for round := 0; ; round++ {
		err := try(ctx)
		if err == nil {
			return nil
		}
		if ended := askAgain(ctx, callhold.Grow(z.times.retry, firstAsk, round)); ended != nil {
			return fmt.Errorf("%w, after %w", ended, err)
		}
	}
}

func named(name string) string { return "?fieldSelector=" + url.QueryEscape("metadata.name="+name) }

// put applies o, again while the API answers for a control-plane node that is off.
func (z *zoneOutage) put(ctx context.Context, objects ...kubeApply) error {
	for _, o := range objects {
		if err := z.until(ctx, func(ctx context.Context) error { return z.a.apply(ctx, o.path, o.obj) }); err != nil {
			return err
		}
	}
	return nil
}

type kubeCondition struct {
	Type               string    `json:"type"`
	Status             string    `json:"status"`
	LastTransitionTime time.Time `json:"lastTransitionTime"`
	LastHeartbeatTime  time.Time `json:"lastHeartbeatTime"`
}

// kubeObject holds the fields the check reads of a node, a pod, a Lease, a workload, a Secret and a Certificate.
type kubeObject struct {
	Metadata struct {
		Name              string            `json:"name"`
		Namespace         string            `json:"namespace"`
		UID               string            `json:"uid"`
		CreationTimestamp time.Time         `json:"creationTimestamp"`
		Labels            map[string]string `json:"labels"`
		OwnerReferences   []struct {
			Kind       string `json:"kind"`
			Name       string `json:"name"`
			Controller bool   `json:"controller"`
		} `json:"ownerReferences"`
		DeletionTimestamp string `json:"deletionTimestamp"`
		Generation        int64  `json:"generation"`
	} `json:"metadata"`
	Spec struct {
		NodeName             string `json:"nodeName"`
		Replicas             int    `json:"replicas"`
		HolderIdentity       string `json:"holderIdentity"`
		LeaseDurationSeconds int    `json:"leaseDurationSeconds"`
		AcquireTime          string `json:"acquireTime"`
		RenewTime            string `json:"renewTime"`
		ClaimRef             struct {
			Namespace string `json:"namespace"`
			Name      string `json:"name"`
		} `json:"claimRef"`
		NodeAffinity json.RawMessage `json:"nodeAffinity"`
		Containers   []struct {
			Name string `json:"name"`
		} `json:"containers"`
	} `json:"spec"`
	Status struct {
		Phase         string `json:"phase"`
		ReadyReplicas int    `json:"readyReplicas"`
		// These two are a Job's.
		StartTime      time.Time `json:"startTime"`
		CompletionTime time.Time `json:"completionTime"`
		// These three are a DaemonSet's.
		ObservedGeneration     int64           `json:"observedGeneration"`
		DesiredNumberScheduled int             `json:"desiredNumberScheduled"`
		UpdatedNumberScheduled int             `json:"updatedNumberScheduled"`
		Conditions             []kubeCondition `json:"conditions"`
		NodeInfo               struct {
			BootID string `json:"bootID"`
		} `json:"nodeInfo"`
	} `json:"status"`
	Data map[string]string `json:"data"`
}

func (o kubeObject) ready() bool { return !o.readySince().IsZero() }

// readySince is when the object's Ready condition last turned true, and the zero time while it is not.
func (o kubeObject) readySince() time.Time {
	for _, c := range o.Status.Conditions {
		if c.Type == "Ready" && c.Status == "True" {
			return c.LastTransitionTime
		}
	}
	return time.Time{}
}

// ended tells a pod whose containers ran to their end, well or not.
func (o kubeObject) ended() bool { return o.Status.Phase == "Succeeded" || o.Status.Phase == "Failed" }

func (o kubeObject) runs(container string) bool {
	for _, c := range o.Spec.Containers {
		if c.Name == container {
			return true
		}
	}
	return false
}

func (o kubeObject) key() string { return o.Metadata.Namespace + "/" + o.Metadata.Name }

// spreads tells a Deployment or StatefulSet that asks for one instance in each location.
func (o kubeObject) spreads() bool {
	return o.Spec.Replicas == spreadCopies && o.Metadata.Namespace != outageNamespace
}

// controller is the ReplicaSet or StatefulSet that keeps the pod's number, and empty for any other pod.
func (o kubeObject) controller() string {
	for _, owner := range o.Metadata.OwnerReferences {
		if owner.Controller && (owner.Kind == "ReplicaSet" || owner.Kind == "StatefulSet") {
			return o.Metadata.Namespace + "/" + owner.Name
		}
	}
	return ""
}

// clusterParts are the cluster's nodes, their zones, its pods and its Leases at one moment.
type clusterParts struct {
	nodes  []kubeObject
	zones  map[string]string
	pods   []kubeObject
	leases []kubeObject
}

// list asks again for a short while, since one answer lost to a node that is off says nothing of what the API holds.
func (z *zoneOutage) list(ctx context.Context, path string) ([]kubeObject, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*z.times.readLimit)
	defer cancel()
	var found struct {
		Items []kubeObject `json:"items"`
	}
	err := z.until(ctx, func(ctx context.Context) error { return z.a.get(ctx, path, &found) })
	return found.Items, err
}

func zonesOf(nodes []kubeObject) map[string]string {
	zones := map[string]string{}
	for _, n := range nodes {
		zones[n.Metadata.Name] = n.Metadata.Labels[components.ZoneLabel]
	}
	return zones
}

func (z *zoneOutage) readParts(ctx context.Context) (clusterParts, error) {
	var parts clusterParts
	var err error
	if parts.nodes, err = z.list(ctx, "/api/v1/nodes"); err != nil {
		return parts, err
	}
	parts.zones = zonesOf(parts.nodes)
	if parts.pods, err = z.list(ctx, "/api/v1/pods"); err != nil {
		return parts, err
	}
	parts.leases, err = z.list(ctx, "/apis/coordination.k8s.io/v1/leases")
	return parts, err
}

// zonesKept are the zones in which a node stays on without what l switches off.
func (p clusterParts) zonesKept(l loss) []string {
	var kept []string
	for node, zone := range p.zones {
		if zone != "" && l.keeps(node, zone) {
			kept = append(kept, zone)
		}
	}
	slices.Sort(kept)
	return slices.Compact(kept)
}

// holderZone is the zone of the pod or node a Lease's holder names; a holder is that name, often with a suffix of its
// process's own.
func (p clusterParts) holderZone(holder string) (string, bool) {
	best, zone := "", ""
	consider := func(name, in string) {
		if len(name) > len(best) && (holder == name || strings.HasPrefix(holder, name+"_") || strings.HasPrefix(holder, name+"-")) {
			best, zone = name, in
		}
	}
	for name, in := range p.zones {
		consider(name, in)
	}
	for _, pod := range p.pods {
		consider(pod.Metadata.Name, p.zones[pod.Spec.NodeName])
	}
	return zone, best != ""
}

// leaderLeases are the Leases that name one active instance and are still renewed; a node's heartbeat and an API
// server's own identity name none.
func (p clusterParts) leaderLeases(now time.Time) []kubeObject {
	var held []kubeObject
	for _, l := range p.leases {
		_, identity := l.Metadata.Labels["apiserver.kubernetes.io/identity"]
		renewed, err := time.Parse(time.RFC3339, l.Spec.RenewTime)
		lapsed := err != nil || now.Sub(renewed) > 4*time.Duration(max(l.Spec.LeaseDurationSeconds, 15))*time.Second
		if l.Metadata.Namespace == "kube-node-lease" || identity || l.Spec.HolderIdentity == "" || lapsed {
			continue
		}
		held = append(held, l)
	}
	return held
}

// lonePods are the ReplicaSets and StatefulSets whose one ready pod runs in location.
func (p clusterParts) lonePods(location string) []string {
	ready := map[string][]string{}
	for _, pod := range p.pods {
		if owner := pod.controller(); owner != "" && pod.ready() && pod.Metadata.Namespace != outageNamespace {
			ready[owner] = append(ready[owner], p.zones[pod.Spec.NodeName])
		}
	}
	var lone []string
	for owner, zones := range ready {
		if len(zones) == 1 && zones[0] == location {
			lone = append(lone, owner)
		}
	}
	slices.Sort(lone)
	return lone
}

// spreadPart is a Deployment or StatefulSet that asks for one instance in each location, with its ready pods by zone.
type spreadPart struct {
	name  string
	ready map[string]int
}

var workloadPaths = []string{"/apis/apps/v1/deployments", "/apis/apps/v1/statefulsets"}

func (s spreadPart) counts(locations []string) string {
	counts := make([]string, len(locations))
	for i, location := range locations {
		counts[i] = fmt.Sprintf("%s %d", location, s.ready[location])
	}
	return strings.Join(counts, ", ")
}

func (s spreadPart) oneInEach(locations []string) bool {
	return !slices.ContainsFunc(locations, func(location string) bool { return s.ready[location] < 1 })
}

// spreadParts finds the parts by the number of instances each asks for, so none is named here.
func spreadParts(deployments, statefulSets, pods []kubeObject, zones map[string]string) []spreadPart {
	var parts []spreadPart
	count := func(kind string, owners []kubeObject, owns func(owner, pod kubeObject) bool) {
		for _, owner := range owners {
			if !owner.spreads() {
				continue
			}
			part := spreadPart{name: "the " + kind + " " + owner.key(), ready: map[string]int{}}
			for _, pod := range pods {
				if pod.Metadata.Namespace == owner.Metadata.Namespace && pod.Metadata.DeletionTimestamp == "" && pod.ready() && owns(owner, pod) {
					part.ready[zones[pod.Spec.NodeName]]++
				}
			}
			parts = append(parts, part)
		}
	}
	count("Deployment", deployments, func(owner, pod kubeObject) bool {
		return pod.controller() == owner.Metadata.Namespace+"/"+owner.Metadata.Name+"-"+pod.Metadata.Labels["pod-template-hash"]
	})
	count("StatefulSet", statefulSets, func(owner, pod kubeObject) bool {
		return pod.controller() == owner.Metadata.Namespace+"/"+owner.Metadata.Name
	})
	slices.SortFunc(parts, func(a, b spreadPart) int { return strings.Compare(a.name, b.name) })
	return parts
}

func (z *zoneOutage) readSpreadParts(ctx context.Context) ([]spreadPart, error) {
	nodes, err := z.list(ctx, "/api/v1/nodes")
	if err != nil {
		return nil, err
	}
	var lists [3][]kubeObject
	for i, path := range append(slices.Clone(workloadPaths), "/api/v1/pods") {
		if lists[i], err = z.list(ctx, path); err != nil {
			return nil, err
		}
	}
	return spreadParts(lists[0], lists[1], lists[2], zonesOf(nodes)), nil
}

// readSpread prints the ready pods in each location of every part that asks for one there. With strict a part that lacks
// one somewhere fails the run.
func (z *zoneOutage) readSpread(ctx context.Context, when string, strict bool) {
	parts, err := z.readSpreadParts(ctx)
	if err == nil && len(parts) == 0 {
		err = fmt.Errorf("no Deployment or StatefulSet asks for %d instances", spreadCopies)
	}
	if err != nil {
		z.results.notTaken("the ready pods in each location "+when, err.Error())
		return
	}
	z.results.reading("ready pods in each location %s, at %s:", when, utc(time.Now()))
	for _, part := range parts {
		counts := part.counts(controlplane.Locations)
		z.results.reading("  %s: %s", part.name, counts)
		if strict && !part.oneInEach(controlplane.Locations) {
			z.results.failed("%s does not have a ready pod in every location %s: %s", part.name, when, counts)
		}
	}
}

// awaitSettled waits until every part that asks for one instance in each location has all of them ready, wherever they
// run, and says which has not once settleMost passed.
func (z *zoneOutage) awaitSettled(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, z.times.settleMost)
	defer cancel()
	began := time.Now()
	short, errs := make([][]string, len(workloadPaths)), make([]error, len(workloadPaths))
	var paths sync.WaitGroup
	for i, path := range workloadPaths {
		paths.Go(func() { short[i], errs[i] = z.awaitInstances(ctx, path) })
	}
	paths.Wait()
	if err := errors.Join(errs...); err != nil {
		z.results.notTaken("whether every part had its instances back", err.Error())
	}
	if left := slices.Sorted(slices.Values(slices.Concat(short...))); len(left) > 0 {
		z.results.reading("%s did not have all instances ready within %s", strings.Join(left, ", "), z.times.settleMost)
	} else if errors.Join(errs...) == nil {
		z.results.reading("every part that asks for %d instances had them ready within %s", spreadCopies, seconds(time.Since(began)))
	}
}

// awaitInstances waits for the parts at path and returns those that still lack an instance once ctx ends.
func (z *zoneOutage) awaitInstances(ctx context.Context, path string) ([]string, error) {
	short := map[string]bool{}
	if err := z.until(ctx, func(ctx context.Context) error {
		owners, err := z.list(ctx, path)
		for _, owner := range owners {
			if owner.spreads() {
				short[owner.key()] = true
			}
		}
		return err
	}); err != nil {
		return nil, err
	}
	if len(short) == 0 {
		return nil, nil
	}
	if err := z.followRead(ctx, path, func(owner kubeObject) bool {
		if owner.spreads() && owner.Status.ReadyReplicas >= spreadCopies {
			delete(short, owner.key())
		} else if owner.spreads() {
			short[owner.key()] = true
		}
		return len(short) == 0
	}); err != nil {
		return nil, err
	}
	return slices.Collect(maps.Keys(short)), nil
}

func (z *zoneOutage) bootIDs(ctx context.Context) (map[string]string, error) {
	nodes, err := z.list(ctx, "/api/v1/nodes")
	if err != nil {
		return nil, fmt.Errorf("reading which start each node runs since: %w", err)
	}
	boots := map[string]string{}
	for _, n := range nodes {
		boots[n.Metadata.Name] = n.Status.NodeInfo.BootID
	}
	return boots, nil
}

func (z *zoneOutage) sayBoots(ctx context.Context) {
	now, err := z.bootIDs(ctx)
	if err != nil {
		z.results.notTaken("which nodes the Update replaced or restarted", err.Error())
		return
	}
	var kept, changed []string
	for _, name := range slices.Sorted(maps.Keys(now)) {
		if now[name] == z.boots[name] {
			kept = append(kept, name)
		} else {
			changed = append(changed, name)
		}
	}
	z.results.reading("the Update replaced or restarted %d nodes (%s) and left %d as they ran (%s)",
		len(changed), strings.Join(changed, ", "), len(kept), strings.Join(kept, ", "))
}

// sealingCertificate is read before an outage, since the way to the cluster repository may go with the location.
func (z *zoneOutage) sealingCertificate(ctx context.Context) (string, error) {
	var certificate string
	if err := z.gh.raw(ctx, z.repositoryFile(openbaoinit.CertificateFile), &certificate); err != nil {
		return "", fmt.Errorf("reading the certificate a new secret is sealed with: %w", err)
	}
	return certificate, nil
}

func (z *zoneOutage) repositoryFile(path string) string {
	return "/repos/" + clusterrepo.For(z.in.githubOwner, string(z.in.label)).FullName() + "/contents/" + path
}

// outage is one location, or one part alone, switched off, with what ran before.
type outage struct {
	z    *zoneOutage
	loss loss
	// location is what the readings call the loss.
	location    string
	remaining   []string
	before      clusterParts
	certificate string
	route       netip.Addr
	// routeGone is set when the outbound route led through a gateway that is off now.
	routeGone bool
	began     time.Time
	mark      string
}

func (o *outage) name(what string) string { return what + "-" + o.mark }

func (o *outage) since(at time.Time) string { return seconds(max(at.Sub(o.began), 0)) }

// read takes every reading of the outage side by side and returns once each has ended, no sooner than the loss's least
// nor before w read each target often enough to judge it.
func (o *outage) read(ctx context.Context, w *watch, kit kitCalls) {
	throughout, ended := context.WithCancel(ctx)
	var heartbeats, readings sync.WaitGroup
	heartbeats.Go(func() { o.readHeartbeats(throughout) })
	if o.routeGone {
		readings.Go(func() { o.readRepair(throughout, w, kit) })
	}
	ctx, cancel := context.WithTimeout(ctx, o.z.times.outageMost)
	defer cancel()
	readings.Go(func() { _ = askAgain(ctx, o.loss.least) })
	readings.Go(func() { w.awaitJudgeable(ctx, o.visited(w), o.began) })
	for _, zone := range o.remaining {
		readings.Go(func() { o.readNewPod(ctx, zone) })
	}
	if !o.loss.alone() {
		o.readLocation(ctx, &readings)
	}
	readings.Wait()
	ended()
	heartbeats.Wait()
}

// readLocation reads what the location held besides its nodes, and what the supporting parts do without it.
func (o *outage) readLocation(ctx context.Context, readings *sync.WaitGroup) {
	o.readRoute()
	readings.Go(func() { o.readLeaders(ctx) })
	readings.Go(func() { o.readLonePods(ctx) })
	readings.Go(func() {
		o.z.readGatewayPorts(ctx, o.name("gateway-port"), o.remaining[0], o.location, "while "+o.location+" was off")
	})
	o.works(ctx, readings, "opening a new sealed secret", false, o.openSealedSecret)
	o.works(ctx, readings, "making a new volume for a pod in "+o.remaining[0], false, o.makeVolume)
	o.works(ctx, readings, "Argo CD syncing one change", true, o.syncChange)
	o.works(ctx, readings, "issuing a certificate", false, o.issueCertificate)
	if o.z.in.harbor {
		readings.Go(func() { o.readHarbor(ctx) })
	}
}

// errNoCommit marks a change that never reached the cluster repository, so the part that syncs it had nothing to do.
var errNoCommit = errors.New("committing the change")

// works times one function of a supporting part. One that needs the outside is not taken when the outbound route led
// through a gateway that is off, since its silence then says nothing of the part.
func (o *outage) works(ctx context.Context, readings *sync.WaitGroup, what string, needsOutside bool, try func(context.Context) error) {
	readings.Go(func() {
		began := time.Now()
		err := try(ctx)
		switch {
		case err == nil:
			o.z.results.reading("%s worked while %s was off, after %s", what, o.location, seconds(time.Since(began)))
		case errors.Is(err, errNoCommit):
			o.z.results.notTaken(what+" while "+o.location+" was off", err.Error())
		case needsOutside && o.routeGone:
			o.z.results.reading("not taken: %s while %s was off, since the outbound route led through a gateway there", what, o.location)
		default:
			o.z.results.failed("%s did not work while %s was off: %v", what, o.location, err)
		}
	})
}

func (o *outage) readNewPod(ctx context.Context, zone string) {
	name := o.name("new-pod-in-" + zone)
	pod := outagePod(o.z.in.toolsImage, []string{"sleep", "infinity"}, nil)
	pod["nodeSelector"], pod["terminationGracePeriodSeconds"] = inZone(zone), 0
	err := o.z.put(ctx, o.z.inOutage("v1", "Pod", "pods", name, map[string]any{"spec": pod}))
	var runs time.Time
	if err == nil {
		err = o.z.follow(ctx, "/api/v1/namespaces/"+outageNamespace+"/pods"+named(name), func(p kubeObject) bool {
			runs = p.readySince()
			return !runs.IsZero()
		})
	}
	if err != nil {
		o.z.results.failed("no new pod ran in %s while %s was off: %v", zone, o.location, err)
		return
	}
	o.z.results.reading("a new pod ran in %s %s after %s was switched off", zone, o.since(runs), o.location)
}

func (o *outage) readRoute() {
	if !o.route.IsValid() {
		o.z.results.notTaken("the outbound route while "+o.location+" was off", "the cluster's network has none")
	} else if !o.routeGone {
		o.z.results.reading("the outbound route leads through %s, outside %s, so it had nothing to move from", o.route, o.location)
	}
}

var randomHolder = regexp.MustCompile(`^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$`)

// readLeaders times when each part whose active instance held its Lease in the location is active elsewhere.
func (o *outage) readLeaders(ctx context.Context) {
	waiting := map[string]string{}
	for _, l := range o.before.leaderLeases(o.began) {
		name := l.Metadata.Namespace + "/" + l.Metadata.Name
		zone, found := o.before.holderZone(l.Spec.HolderIdentity)
		if !found && randomHolder.MatchString(l.Spec.HolderIdentity) {
			o.z.results.reading("who holds the Lease %s cannot be told, since its holder %s is a random id", name, l.Spec.HolderIdentity)
		} else if !found {
			o.z.results.notTaken("where the Lease "+name+" is held", "its holder "+l.Spec.HolderIdentity+" names no pod or node")
		} else if zone == o.location {
			waiting[name] = l.Spec.HolderIdentity
		}
	}
	o.awaitMoves(ctx, "/apis/coordination.k8s.io/v1/leases", "the Lease", slices.Collect(maps.Keys(waiting)), func(l kubeObject) (string, time.Time) {
		name := l.Metadata.Namespace + "/" + l.Metadata.Name
		if holder := l.Spec.HolderIdentity; holder == "" || holder == waiting[name] {
			return "", time.Time{}
		}
		acquired, err := time.Parse(time.RFC3339, l.Spec.AcquireTime)
		if err != nil {
			acquired = time.Now()
		}
		return name, acquired
	})
}

// readLonePods times when each part whose one ready pod ran in the location has one ready elsewhere.
func (o *outage) readLonePods(ctx context.Context) {
	o.awaitMoves(ctx, "/api/v1/pods", "the one instance of", o.before.lonePods(o.location), func(p kubeObject) (string, time.Time) {
		if zone := o.before.zones[p.Spec.NodeName]; zone == "" || zone == o.location || !p.ready() {
			return "", time.Time{}
		}
		return p.controller(), p.readySince()
	})
}

// awaitMoves follows path until moved named each of waiting, with when it became active elsewhere.
func (o *outage) awaitMoves(ctx context.Context, path, what string, waiting []string, moved func(kubeObject) (string, time.Time)) {
	if len(waiting) == 0 {
		o.z.results.reading("%s: nothing active was held in %s", path, o.location)
		return
	}
	slices.Sort(waiting)
	left := slices.Clone(waiting)
	err := o.z.followRead(ctx, path, func(object kubeObject) bool {
		name, at := moved(object)
		if i := slices.Index(left, name); i >= 0 {
			left = slices.Delete(left, i, i+1)
			o.z.results.reading("%s %s was active outside %s %s after it was switched off", what, name, o.location, o.since(at))
		}
		return len(left) == 0
	})
	for _, name := range left {
		if err != nil {
			o.z.results.notTaken("whether "+what+" "+name+" became active outside "+o.location, err.Error())
			continue
		}
		o.z.results.reading("%s %s did not become active outside %s within the outage", what, name, o.location)
	}
}

func (o *outage) openSealedSecret(ctx context.Context) error {
	name, value := o.name("sealed"), rand.Text()
	sealed, err := components.SealValue([]byte(o.certificate), outageNamespace, name, []byte(value))
	if err != nil {
		return err
	}
	if err := o.z.put(ctx, o.z.inOutage("bitnami.com/v1alpha1", "SealedSecret", "sealedsecrets", name,
		map[string]any{"spec": map[string]any{"encryptedData": map[string]string{"value": sealed}}})); err != nil {
		return err
	}
	return o.z.follow(ctx, "/api/v1/namespaces/"+outageNamespace+"/secrets"+named(name), func(s kubeObject) bool {
		return s.Data["value"] == base64.StdEncoding.EncodeToString([]byte(value))
	})
}

func (o *outage) makeVolume(ctx context.Context) error {
	name := o.name("volume")
	pod := outagePod(o.z.in.toolsImage, []string{"bash", "-c", "echo kept >/data/kept && [[ $(</data/kept) == kept ]]"},
		map[string]any{"volumeMounts": []any{map[string]any{"name": "data", "mountPath": "/data"}}})
	pod["volumes"] = []any{map[string]any{"name": "data", "persistentVolumeClaim": map[string]any{"claimName": name}}}
	pod["nodeSelector"], pod["restartPolicy"] = inZone(o.remaining[0]), "Never"
	if err := o.z.put(ctx,
		o.z.inOutage("v1", "PersistentVolumeClaim", "persistentvolumeclaims", name, map[string]any{"spec": map[string]any{
			"accessModes": []string{"ReadWriteOnce"}, "resources": map[string]any{"requests": map[string]string{"storage": "16Mi"}}}}),
		o.z.inOutage("v1", "Pod", "pods", name, map[string]any{"spec": pod})); err != nil {
		return err
	}
	phase := ""
	if err := o.z.follow(ctx, "/api/v1/namespaces/"+outageNamespace+"/pods"+named(name), func(p kubeObject) bool {
		phase = p.Status.Phase
		return p.ended()
	}); err != nil {
		return err
	}
	if phase != "Succeeded" {
		return errors.New("the pod that wrote to the volume ended " + phase)
	}
	return nil
}

// syncChange commits a change to the run's own cluster repository and waits for Argo CD to bring it to the cluster on its
// own schedule.
func (o *outage) syncChange(ctx context.Context) error {
	config := o.z.inOutage("v1", "ConfigMap", "configmaps", syncedConfig, map[string]any{"data": map[string]string{"change": o.mark}}).obj
	content, err := json.Marshal(config)
	if err != nil {
		return err
	}
	if err := o.z.until(ctx, func(ctx context.Context) error {
		var held struct {
			SHA string `json:"sha"`
		}
		if status, err := o.z.gh.call(ctx, http.MethodGet, o.z.repositoryFile(syncedFile), &held); err != nil && status != http.StatusNotFound {
			return err
		}
		write := map[string]any{"message": "The zone outage check changes one value", "content": content}
		if held.SHA != "" {
			write["sha"] = held.SHA
		}
		return o.z.gh.put(ctx, o.z.repositoryFile(syncedFile), write)
	}); err != nil {
		return fmt.Errorf("%w: %w", errNoCommit, err)
	}
	return o.z.follow(ctx, "/api/v1/namespaces/"+outageNamespace+"/configmaps"+named(syncedConfig), func(c kubeObject) bool {
		return c.Data["change"] == o.mark
	})
}

func (o *outage) issueCertificate(ctx context.Context) error {
	name := o.name("certificate")
	if err := o.z.put(ctx,
		o.z.inOutage("cert-manager.io/v1", "Issuer", "issuers", outageNamespace, map[string]any{"spec": map[string]any{"selfSigned": map[string]any{}}}),
		o.z.inOutage("cert-manager.io/v1", "Certificate", "certificates", name, map[string]any{"spec": map[string]any{
			"secretName": name, "dnsNames": []string{pageHost(o.z.in)}, "privateKey": map[string]any{"algorithm": "ECDSA", "size": 256},
			"issuerRef": map[string]any{"kind": "Issuer", "name": outageNamespace}}})); err != nil {
		return err
	}
	return o.z.follow(ctx, "/apis/cert-manager.io/v1/namespaces/"+outageNamespace+"/certificates"+named(name), kubeObject.ready)
}

// readHarbor pushes one layer to Harbor and pulls it back through an entrance that is still on. A registry whose disk is
// in the location cannot answer, so its silence is then no failure.
func (o *outage) readHarbor(ctx context.Context) {
	what := "one push to Harbor and one pull"
	found, err := o.z.entrances(ctx)
	if err != nil {
		o.z.results.notTaken(what, err.Error())
		return
	}
	var through, served entrance
	for _, e := range found {
		if e.location == controlplane.GatewayLocation {
			served = e
		}
		if e.location != o.location && e.publicSideOn && !through.address.IsValid() {
			through = e
		}
	}
	if !through.address.IsValid() || !served.address.IsValid() {
		o.z.results.notTaken(what+" while "+o.location+" was off", "no entrance is on")
		return
	}
	disks, err := o.disksHere(ctx, components.HarborNamespace)
	if err != nil {
		o.z.results.notTaken("where Harbor's disks are", err.Error())
		return
	}
	began := time.Now()
	err = o.z.until(ctx, func(ctx context.Context) error {
		ctx, cancel := context.WithTimeout(ctx, pushLimit)
		defer cancel()
		_, err := pushSlowly(ctx, o.z.a, "https://"+harborHost(ingressBalancer{id: served.id, address: served.address}), o.z.visitor(through, o.z.publicRoots), o.z.times.every)
		return err
	})
	switch {
	case err == nil:
		o.z.results.reading("%s worked through %s while %s was off, after %s", what, through.location, o.location, seconds(time.Since(began)))
	case len(disks) > 0:
		o.z.results.reading("%s did not work while %s was off, where Harbor's disks %s are: %v", what, o.location, strings.Join(disks, ", "), err)
	default:
		o.z.results.failed("%s did not work while %s was off: %v", what, o.location, err)
	}
}

// disksHere are the claims of namespace whose volume lies on a node in the location.
func (o *outage) disksHere(ctx context.Context, namespace string) ([]string, error) {
	volumes, err := o.z.list(ctx, "/api/v1/persistentvolumes")
	if err != nil {
		return nil, err
	}
	var here []string
	for _, v := range volumes {
		if v.Spec.ClaimRef.Namespace != namespace {
			continue
		}
		for node, zone := range o.before.zones {
			if zone == o.location && strings.Contains(string(v.Spec.NodeAffinity), strconv.Quote(node)) {
				here = append(here, v.Spec.ClaimRef.Name)
			}
		}
	}
	slices.Sort(here)
	return here, nil
}

// visited names what w reads that must answer during the outage, so no entrance of the location that is off.
func (o *outage) visited(w *watch) []string {
	return slices.DeleteFunc(w.names(), func(what string) bool { return strings.HasSuffix(what, " through "+o.location) })
}

// readVisitors judges what a visitor saw since the location was switched off, through each entrance that is still on.
func (o *outage) readVisitors(w *watch) {
	for _, what := range o.visited(w) {
		o.judge(what, w.of(what, o.began), true)
	}
}

// judge prints reads and fails the run on a target that must answer and was silent at the outage's end.
func (o *outage) judge(what string, reads []timedRead, mustAnswer bool) {
	lines, _ := describeReads(what, reads, o.z.times.slow)
	for _, line := range lines {
		o.z.results.reading("while %s was off, %s", o.location, line)
	}
	if mustAnswer && silentAtEnd(reads) {
		o.z.results.failed("%s was still silent when the outage of %s ended", what, o.location)
	}
}

// readFromPods judges what the readers in the other locations saw, from their logs.
func (o *outage) readFromPods(ctx context.Context) {
	for _, zone := range o.remaining {
		reads, err := o.podReads(ctx, zone, o.began.Add(-readerLead))
		if err != nil {
			o.z.results.notTaken("the page and the API from a pod in "+zone+" while "+o.location+" was off", err.Error())
			continue
		}
		for _, read := range []struct{ key, what string }{{fromPodPage, "the page"}, {fromPodAPI, "the API"}, {fromPodOutbound, "the outside"}} {
			said := read.what + " from a pod in " + zone
			since, err := o.sinceItBegan(reads[read.key])
			if err != nil {
				o.z.results.notTaken(said+" while "+o.location+" was off", err.Error())
				continue
			}
			o.judge(said, since, read.key != fromPodOutbound)
		}
	}
}

// podReads are what a reader in zone logged since from.
func (o *outage) podReads(ctx context.Context, zone string, from time.Time) (map[string][]timedRead, error) {
	pods, err := o.z.list(ctx, readerPods)
	if err != nil {
		return nil, err
	}
	i := slices.IndexFunc(pods, func(p kubeObject) bool {
		return o.before.zones[p.Spec.NodeName] == zone && p.Spec.NodeName != o.loss.node && p.ready()
	})
	if i < 0 {
		return nil, errors.New("no reader is ready in " + zone)
	}
	log, err := o.z.podLog(ctx, pods[i], from)
	if err != nil {
		return nil, fmt.Errorf("the reader in %s: %w", zone, err)
	}
	return readerReads(log), nil
}

// sinceItBegan are the reads since the outage began, of a target the reader reached before.
func (o *outage) sinceItBegan(logged []timedRead) ([]timedRead, error) {
	slices.SortStableFunc(logged, func(a, b timedRead) int { return a.at.Compare(b.at) })
	since := slices.IndexFunc(logged, func(r timedRead) bool { return !r.at.Before(o.began) })
	if since < 0 || firstAnswerAfter(logged[:since], time.Time{}).IsZero() {
		return nil, errors.New("the reader logged no answer of it before the outage and a read since")
	}
	return logged[since:], nil
}
