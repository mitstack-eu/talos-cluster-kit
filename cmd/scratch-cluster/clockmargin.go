package main

// A replaced worker's removal Job tells the old kubelet from the successor's by one listing time, so a run reads how far
// that time lies from the heartbeats of both, which three clocks write.

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/etcd"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/operator/clusterrepo"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
)

// removalJobPrefix followed by a worker's key is the name the kit gives the Job that removes its Node object.
const removalJobPrefix = "mitstack-remove-node-"

var listedAtValue = regexp.MustCompile(`LISTED_AT\s+value: "?([^"\s]+)`)

// kubeletSeen is one kubelet's heartbeats in a Node object, by the clock of its own server.
type kubeletSeen struct {
	UID     string    `json:"uid"`
	Boot    string    `json:"boot"`
	Created time.Time `json:"created"`
	First   time.Time `json:"first"`
	Last    time.Time `json:"last"`
	// Read is when the run read the first one, by its own clock.
	Read time.Time `json:"read"`
}

func (k kubeletSeen) object() string {
	return fmt.Sprintf("in the Node object %s with the boot id %s, created at %s", k.UID, k.Boot, utc(k.Created))
}

func (o kubeObject) heard() time.Time {
	for _, c := range o.Status.Conditions {
		if c.Type == "Ready" {
			return c.LastHeartbeatTime
		}
	}
	return time.Time{}
}

// key is the worker's own part of its name.
func (r *workerReplacement) key() string {
	return strings.TrimPrefix(r.Worker, robotcluster.MemberName(""))
}

// see notes the heartbeat node holds, and tells when it is the first of a kubelet not seen before.
func (r *workerReplacement) see(node kubeObject, read time.Time) bool {
	heard := node.heard()
	if heard.IsZero() {
		return false
	}
	for i := range r.Nodes {
		if r.Nodes[i].UID == node.Metadata.UID && r.Nodes[i].Boot == node.Status.NodeInfo.BootID {
			r.Nodes[i].Last = heard
			return false
		}
	}
	r.Nodes = append(r.Nodes, kubeletSeen{UID: node.Metadata.UID, Boot: node.Status.NodeInfo.BootID, Created: node.Metadata.CreationTimestamp,
		First: heard, Last: heard, Read: read})
	return true
}

func (z *zoneOutage) readNode(node kubeObject) bool {
	r := z.replacing
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.see(node, time.Now()) && len(r.Nodes) > 1 {
		k := r.Nodes[len(r.Nodes)-1]
		z.results.reading("the Node object of %s is now %s with the boot id %s, and its first heartbeat was at %s", r.Node, k.UID, k.Boot, utc(k.First))
	}
	z.keepReplacement()
	return false
}

// readNodeNow reads the Node object itself, for a heartbeat no stream has handed over; there may be no such object.
func (z *zoneOutage) readNodeNow(ctx context.Context) {
	var node kubeObject
	if err := z.a.get(ctx, "/api/v1/nodes/"+z.replacing.Node, &node); err == nil {
		z.readNode(node)
	}
}

func (r *workerReplacement) removalPods() string {
	return "/api/v1/namespaces/" + nodeconfig.TalosAPINamespace + "/pods?labelSelector=" + url.QueryEscape("job-name="+removalJobPrefix+r.key())
}

// followRemovals prints what each pod of the removal Job said, since both go once the kit takes the Job out.
func (z *zoneOutage) followRemovals(ctx context.Context) {
	_ = z.follow(ctx, z.replacing.removalPods(), func(pod kubeObject) bool {
		z.readRemoval(ctx, pod)
		return false
	})
}

// readRemoval prints once what an ended pod of this replacement's removal Job said.
func (z *zoneOutage) readRemoval(ctx context.Context, pod kubeObject) {
	r, name := z.replacing, pod.Metadata.Name
	r.mu.Lock()
	skip := r.said[name] || !pod.ended() || r.Asked.IsZero() || pod.Metadata.CreationTimestamp.Before(r.Asked.Truncate(time.Second))
	r.mu.Unlock()
	if skip {
		return
	}
	log, err := z.patientLog(ctx, pod, pod.Metadata.CreationTimestamp)
	if ctx.Err() != nil {
		return
	}
	r.mu.Lock()
	r.said[name] = true
	r.mu.Unlock()
	if err != nil {
		z.results.notTaken("what the removal Job's pod "+name+" said", err.Error())
		return
	}
	if log = strings.TrimSpace(log); log == "" {
		log = "nothing"
	}
	z.results.reading("the removal Job's pod %s said: %s", name, log)
}

// readSuccessor reads, once the cluster stands, what the listing, the two kubelets and the removal Job left behind.
func (z *zoneOutage) readSuccessor(ctx context.Context) {
	z.readSuccessorsClock(ctx)
	pods, err := z.list(ctx, z.replacing.removalPods())
	if err != nil {
		z.results.notTaken("what the removal Job's pods said", err.Error())
	}
	for _, pod := range pods {
		z.readRemoval(ctx, pod)
	}
	z.readNodeNow(ctx)
	z.readMargin(ctx)
}

// removalListing is a removal the cluster repository held, with when the kit listed the worker's server off or gone.
type removalListing struct {
	commit, ended string
	at            time.Time
}

// removalAt is the time the removal names in commit, and the zero time when the commit took the removal out.
func (z *zoneOutage) removalAt(ctx context.Context, path, commit string) (time.Time, error) {
	var content string
	status, err := z.gh.send(ctx, http.MethodGet, z.repositoryFile(path)+"?ref="+url.QueryEscape(commit), "application/vnd.github.raw+json", nil, &content)
	if status == http.StatusNotFound {
		return time.Time{}, nil
	}
	if err != nil {
		return time.Time{}, fmt.Errorf("reading the removal of commit %s: %w", commit, err)
	}
	value := listedAtValue.FindStringSubmatch(content)
	if value == nil {
		return time.Time{}, fmt.Errorf("the removal of commit %s names no LISTED_AT", commit)
	}
	return time.Parse(time.RFC3339, value[1])
}

// removalListings are the removals of the worker the repository has held since from, the oldest first.
func (z *zoneOutage) removalListings(ctx context.Context, from time.Time) ([]removalListing, error) {
	path := etcd.RemovalDir + removalJobPrefix + z.replacing.key() + ".yaml"
	query := url.Values{"path": {path}, "since": {from.UTC().Format(time.RFC3339)}, "per_page": {"100"}}
	var commits []struct {
		SHA string `json:"sha"`
	}
	repository := "/repos/" + clusterrepo.For(z.in.githubOwner, string(z.in.label)).FullName()
	if _, err := z.gh.call(ctx, http.MethodGet, repository+"/commits?"+query.Encode(), &commits); err != nil {
		return nil, fmt.Errorf("reading which commits held the removal: %w", err)
	}
	var found []removalListing
	held := false
	for _, c := range slices.Backward(commits) {
		at, err := z.removalAt(ctx, path, c.SHA)
		if err != nil {
			return nil, err
		}
		if held {
			did := " replaced it"
			if at.IsZero() {
				did = " took it out"
			}
			found[len(found)-1].ended = "commit " + c.SHA + did
		}
		if held = !at.IsZero(); held {
			found = append(found, removalListing{commit: c.SHA, at: at, ended: "it is still there"})
		}
	}
	return found, nil
}

// readMargin prints how far each listing lies from both kubelets' heartbeats, and fails the run when a listing does not
// lie between them, since the removal Job then takes one kubelet for the other.
func (z *zoneOutage) readMargin(ctx context.Context) {
	r, what := z.replacing, "how far the listing lies from both heartbeats"
	listings, err := z.removalListings(ctx, r.Asked)
	if err == nil && len(listings) == 0 {
		err = fmt.Errorf("the repository held no removal of %s since %s", r.Node, utc(r.Asked))
	}
	if err != nil {
		z.results.notTaken(what, err.Error())
		return
	}
	for _, l := range listings {
		z.results.reading("commit %s put the removal of %s into the repository, its server listed off or gone at %s, and %s", l.commit, r.Node, utc(l.at), l.ended)
	}
	if len(r.Nodes) < 2 {
		z.results.notTaken(what, "no run saw a heartbeat of the successor after one of the old kubelet")
		return
	}
	old, successor := r.Nodes[0], r.Nodes[1]
	z.results.reading("the last heartbeat of the old kubelet was at %s, %s", utc(old.Last), old.object())
	z.results.reading("the first heartbeat of the successor was at %s, %s, and this machine read it at %s", utc(successor.First), successor.object(), utc(successor.Read))
	if old.UID == successor.UID {
		z.results.reading("the successor's kubelet took over the old Node object %s, whose boot id went from %s to %s", old.UID, old.Boot, successor.Boot)
	}
	for _, l := range listings {
		after, before := successor.First.Sub(l.at), l.at.Sub(old.Last)
		say := z.results.reading
		if after <= 0 || before < 0 {
			say = z.results.failed
		}
		say("the successor's first heartbeat came %s after the listing of %s, and the old kubelet's last one %s before it", seconds(after), utc(l.at), seconds(before))
	}
}

// readSuccessorsClock prints the successor's clock beside this machine's, which runs the kit and so stamps the listing.
func (z *zoneOutage) readSuccessorsClock(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, 3*z.times.readLimit)
	defer cancel()
	node := z.replacing.Node
	pods, err := z.list(ctx, readerPods)
	i := slices.IndexFunc(pods, func(p kubeObject) bool { return p.Spec.NodeName == node })
	if err == nil && i < 0 {
		err = errors.New("no reader runs on it")
	}
	if err != nil {
		z.results.notTaken("the clock of "+node, err.Error())
		return
	}
	var asked, answered, newest time.Time
	err = z.until(ctx, func(ctx context.Context) error {
		asked = time.Now()
		log, err := z.podLog(ctx, pods[i], asked.Add(-time.Minute))
		answered = time.Now()
		if err != nil {
			return err
		}
		for _, reads := range readerReads(log) {
			for _, read := range reads {
				if ended := read.at.Add(read.took); ended.After(newest) {
					newest = ended
				}
			}
		}
		if newest.IsZero() {
			return errors.New("its reader logged nothing")
		}
		return nil
	})
	if err != nil {
		z.results.notTaken("the clock of "+node, err.Error())
		return
	}
	z.results.reading("the clock of %s read %s or later when this machine's read between %s and %s", node, utcTenths(newest), utcTenths(asked), utcTenths(answered))
}
