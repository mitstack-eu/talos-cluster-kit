package robotcluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/helpers/safe"
	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/noderollout"
	"github.com/mitstack-eu/talos-cluster-kit/operator"
	"github.com/mitstack-eu/talos-cluster-kit/operator/clusterrepo"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
)

// MaxTreeAnswerBytes bounds the listing of the repository's files, which names each file and no content.
const MaxTreeAnswerBytes = 4 << 20

// carryRelease commits once every gateway serves the release's image list, so no manifest names an unmirrored image,
// and answers the carriage it judged.
func (c convergence) carryRelease(ctx context.Context) (carriage, error) {
	due, err := c.releaseDue(ctx)
	if err != nil || len(due.landing()) == 0 {
		return due, err
	}
	return due, c.req.gh.rollOut(ctx, due)
}

// carriage lands a release on main's head, naming each path it writes as true and each it takes out as false.
type carriage struct {
	release rollout.Release
	head    string
	changes map[string]bool
	// wait names why the carriage is not committed whole yet, such as a node report that cannot tell which Istio runs.
	wait string
	// held names each changed path the wait keeps back, and none when the wait keeps back the whole carriage.
	held []string
	// resealed says why the autoscaler's token is sealed anew, and is empty when it is not or the token main holds
	// carries no mark to compare.
	resealed string
}

// landing is the part of the carriage a subscribe commits now, which is none while the wait holds back no single path.
func (c carriage) landing() map[string]bool {
	if c.wait != "" && len(c.held) == 0 {
		return nil
	}
	landing := maps.Clone(c.changes)
	for _, path := range c.held {
		delete(landing, path)
	}
	return landing
}

// left names each path of landing the next subscribe writes to repo or removes from it, leading with why the
// autoscaler's token is sealed anew when its file is among them, and the autoscaler's file the pod restarts on it
// through.
func (c carriage) left(landing map[string]bool, repo string) string {
	token := rollout.ComponentFile(components.AutoscalerTokenComponent)
	autoscaler := rollout.ComponentFile(components.AutoscalerName)
	resealed := c.resealed != "" && landing[token]
	restarts := resealed && landing[autoscaler]
	var writes, removes []string
	for _, path := range slices.Sorted(maps.Keys(landing)) {
		switch {
		case resealed && path == token, restarts && path == autoscaler:
		case landing[path]:
			writes = append(writes, path)
		default:
			removes = append(removes, path)
		}
	}
	var changed []string
	if len(writes) > 0 {
		changed = append(changed, "writes "+strings.Join(writes, ", "))
	}
	if len(removes) > 0 {
		changed = append(changed, "removes "+strings.Join(removes, ", "))
	}
	if !resealed {
		return "the next subscribe " + strings.Join(changed, " and ") + " in " + repo + ", whose main does not hold the release as stated"
	}
	left := c.resealed + ", so the next subscribe seals the key into " + token
	if restarts {
		left += " and restarts the autoscaler on it through " + autoscaler
	}
	left += " in " + repo + "; an Update rolls it out"
	if len(changed) > 0 {
		left += "; it also " + strings.Join(changed, " and ")
	}
	return left
}

// istiod runs Istio's control plane, and istioNodeAgents run its data plane on each node, which Istio supports only on
// the control plane's release or an earlier one.
const istiod = "istiod"

const istiodSettle = "istiod runs ready"

var istioNodeAgents = []string{"istio-cni", "ztunnel"}

// istioMove is the Istio images a release pins, istiod's among them, and whether its carriage changes any main holds.
type istioMove struct {
	pinned, istiod []components.Image
	moves          bool
}

// releaseDue is the release's carriage, empty until every gateway serves its image list, which each kit release changes.
func (c convergence) releaseDue(ctx context.Context) (carriage, error) {
	serves, err := c.plane.GatewaysServeRelease(ctx, c.state)
	if err != nil || !serves {
		return carriage{}, err
	}
	held, err := c.req.gh.k.releaseOf(ctx, withSnapshots(c.plane, c.req.params.bucket), c.state, c.req.params.hosting, c.req.gh.Repo)
	if errors.Is(err, controlplane.ErrNoIngressAddress) {
		// The plane's next step builds a missing load balancer, and Problems names one that stands without an address.
		return carriage{}, nil
	}
	if err != nil {
		return carriage{}, err
	}
	// The release carries on without the token while the cluster reports no certificate; observe names that wait.
	if held, _, err = heldWithAutoscalerToken(ctx, c.plane, held, c.req.token, c.req.reports, c.req.gh); err != nil {
		return carriage{}, err
	}
	due, err := c.req.gh.releaseChanges(ctx, held)
	if err != nil || len(due.changes) == 0 {
		return due, err
	}
	return c.istioStep(ctx, due)
}

// istioStep keeps a carriage that moves Istio from running ahead of the Istio the newest node report shows.
func (c convergence) istioStep(ctx context.Context, due carriage) (carriage, error) {
	move, err := c.istioMove(ctx, due)
	if err != nil || !move.moves {
		return due, err
	}
	if c.plane.ReadReport == nil {
		due.wait = "the block reads no node report, so which Istio the cluster runs is unknown, and the release's component set is not committed"
		return due, nil
	}
	since := newestServer(c.state)
	read, err := c.plane.ReadReport(ctx, since)
	if err != nil {
		return due, err
	}
	if read == nil || read.At.Before(since) {
		due.wait = "the cluster has sent no node report since its newest server was created at " + since.UTC().Format(time.RFC3339) +
			", so which Istio it runs is unknown, and the release's component set is not committed"
		return due, nil
	}
	running, err := report.Images(read.Body)
	if err != nil {
		due.wait = "the newest node report's image list cannot be read, so which Istio the cluster runs is unknown, and the release's component set is not committed: " + err.Error()
		return due, nil
	}
	if due.wait, err = judgeIstio(running, move.pinned); err != nil || due.wait != "" {
		return due, err
	}
	stated, err := c.req.k.withApplications(ctx, c.req.d, *read, []string{rollout.ApplicationPrefix + istiod})
	if err != nil {
		return due, err
	}
	due.held, due.wait, err = c.holdNodeAgents(ctx, due, stated, move.istiod)
	return due, err
}

// istioMove reads the Istio images due's release pins and whether due changes the tag of any image main holds for them.
func (c convergence) istioMove(ctx context.Context, due carriage) (istioMove, error) {
	var move istioMove
	for _, m := range due.release.Components {
		if !slices.Contains(components.IstioRunners, m.Name) {
			continue
		}
		images, err := m.Images()
		if err != nil {
			return istioMove{}, err
		}
		move.pinned = append(move.pinned, images...)
		if m.Name == istiod {
			move.istiod = images
		}
		held, err := c.req.gh.heldImages(ctx, due, m.Name)
		if err != nil {
			return istioMove{}, err
		}
		move.moves = move.moves || slices.ContainsFunc(held, func(h components.Image) bool {
			return slices.ContainsFunc(images, func(i components.Image) bool { return i.Name == h.Name && i.Tag != h.Tag })
		})
	}
	return move, nil
}

// holdNodeAgents names the node agents' changed files and why they wait while istiod does not run the release ready,
// and none once it does, since Istio supports no data plane ahead of its control plane.
func (c convergence) holdNodeAgents(ctx context.Context, due carriage, read report.Read, images []components.Image) ([]string, string, error) {
	var held, names []string
	for _, name := range istioNodeAgents {
		if path := rollout.ComponentFile(name); due.changes[path] {
			held, names = append(held, path), append(names, name)
		}
	}
	if len(held) == 0 {
		return nil, "", nil
	}
	reason, err := c.istiodReadiness(ctx, due, read, images)
	if err != nil || reason == "" {
		return nil, "", err
	}
	waiting, err := noderollout.NamesWaiting(due.release.Components, read)
	if err != nil {
		return nil, "", err
	}
	if waiting != "" {
		reason += "; " + waiting
	}
	unplaced, err := leadsWithUnplaced(due.release, read)
	if err != nil {
		return nil, "", err
	}
	return held, unplaced + fmt.Sprintf("Istio's node agents %s stay on the Istio the cluster runs until istiod runs the release's image ready, since Istio supports no data plane ahead of its control plane: %s",
		strings.Join(names, " and "), reason), nil
}

// leadsWithUnplaced starts a detail with the parts of release no node takes an instance of, since the engine keeps only
// the first few bytes of a detail, and is empty while a node takes each.
func leadsWithUnplaced(release rollout.Release, read report.Read) (string, error) {
	unplaced, err := noderollout.NamesUnplaced(release.Components, read)
	if err != nil || unplaced == "" {
		return "", err
	}
	return unplaced + "; ", nil
}

// istiodReadiness names why istiod does not run due's release ready yet, judging read only once main holds the
// release's istiod, against when main's head was committed, or the revision istiod's Application synced when main
// changed nothing since but the request for a node report, which must not make the step wait on itself.
func (c convergence) istiodReadiness(ctx context.Context, due carriage, read report.Read, images []components.Image) (string, error) {
	if due.changes[rollout.ComponentFile(istiod)] {
		return "main does not hold the release's istiod yet, so this subscribe commits it first", nil
	}
	gh, judged := c.req.gh, due.head
	app, _ := istiodApp(read)
	same, incomparable := gh.sameButForAsk(ctx, due.head, app.Revision)
	if same {
		judged = app.Revision
	}
	committed, err := gh.Client.CommittedAt(ctx, gh.Repo.FullName(), judged)
	if err != nil {
		return "", fmt.Errorf("reading when %s of %s was committed: %w", judged, gh.Repo.FullName(), err)
	}
	reason := istiodReady(read, images, committed)
	if reason == "" {
		reason = istiodRevision(read, judged)
	}
	if reason != "" && incomparable != nil {
		reason += fmt.Sprintf("; whether main changed more since than its request for a node report is unknown, since the two cannot be compared: %v", incomparable)
	}
	return reason, nil
}

// sameButForAsk is whether main holds at revision each file it holds at head, and no other, but for report.AskFile.
func (g *githubAccess) sameButForAsk(ctx context.Context, head, revision string) (bool, error) {
	if revision == "" || revision == head {
		return revision == head, nil
	}
	var held [2]map[string]string
	for i, at := range []string{head, revision} {
		blobs, err := g.heldBlobs(ctx, at)
		if err != nil {
			return false, err
		}
		held[i] = maps.Clone(blobs)
		delete(held[i], report.AskFile)
	}
	return maps.Equal(held[0], held[1]), nil
}

// istiodReady names why read does not yet show istiod running the release's images ready, and is empty once it does.
func istiodReady(read report.Read, images []components.Image, committed time.Time) string {
	if !read.At.After(committed) {
		return fmt.Sprintf("the newest node report was made at %s, at or before the time main's head was committed, %s, so it cannot show istiod as main holds it",
			read.At.UTC().Format(time.RFC3339), committed.UTC().Format(time.RFC3339))
	}
	running, err := report.Images(read.Body)
	if err != nil {
		return "the newest node report's image list cannot be read, so which istiod the cluster runs is unknown: " + err.Error()
	}
	if wait := istiodImages(running, images); wait != "" {
		return wait
	}
	return istiodApplication(read)
}

// istiodImages names an image of istiod's that running does not list on the release's tag, and leaves an earlier tag
// listed beside it to istiod's Application health, since an evicted pod stays listed until Kubernetes collects it.
func istiodImages(running []report.ImageRef, images []components.Image) string {
	for _, want := range images {
		onRelease, other := false, ""
		for _, ref := range running {
			name, tag, _ := controlplane.SplitReference(ref.Image)
			if name != want.Name {
				continue
			}
			if tag == want.Tag {
				onRelease = true
			} else {
				other = ref.Image
			}
		}
		switch {
		case onRelease:
		case other != "":
			return fmt.Sprintf("the newest node report lists istiod's image %s, and the release runs %s:%s", other, want.Name, want.Tag)
		default:
			return fmt.Sprintf("the newest node report lists no istiod image %s, so whether istiod runs the release is unknown", want.Name)
		}
	}
	return ""
}

func istiodApp(read report.Read) (report.Application, string) {
	return reportedApplication(read, istiod, istiodSettle)
}

// reportedApplication is component's Application as read reports it, whose settling shows what settled says, or why it
// cannot be read.
func reportedApplication(read report.Read, component, settled string) (report.Application, string) {
	apps, err := read.Applications()
	if err != nil {
		return report.Application{}, err.Error() + ", so whether " + settled + " is unknown"
	}
	name := rollout.ApplicationPrefix + component
	i := slices.IndexFunc(apps, func(a report.Application) bool { return a.Name == name })
	if i < 0 {
		return report.Application{}, "the newest node report lists no Application " + name + ", so whether " + settled + " is unknown"
	}
	return apps[i], ""
}

// istiodRevision names why istiod's Application has not synced head, and is empty once it has, since a health read on
// an earlier revision may predate Argo CD applying the release's istiod.
func istiodRevision(read report.Read, head string) string {
	app, unknown := istiodApp(read)
	if unknown != "" {
		return unknown
	}
	if app.Revision == head {
		return ""
	}
	return fmt.Sprintf("the Application %s last synced revision %q, and its health shows the release's istiod only once it has synced main's head %s",
		app.Name, app.Revision, head)
}

// istiodApplication names why istiod's Application has not settled.
func istiodApplication(read report.Read) string {
	app, unknown := istiodApp(read)
	if unknown != "" {
		return unknown
	}
	return unsettledApplication(app, istiodSettle)
}

// unsettledApplication names why app, whose settling shows what settled says, does not read Synced and Healthy with its
// last sync Succeeded.
func unsettledApplication(app report.Application, settled string) string {
	if app.Sync == "Synced" && app.Health == "Healthy" && app.LastSync == "Succeeded" {
		return ""
	}
	lastSync := "no sync yet"
	if app.LastSync != "" {
		lastSync = "its last sync " + app.LastSync
	}
	return fmt.Sprintf("the Application %s reads %s and %s with %s, and %s once it reads Synced and Healthy with its last sync Succeeded",
		app.Name, app.Sync, app.Health, lastSync, settled)
}

// heldImages are the images of component name's manifest as main holds it at the carriage's head, none while main holds
// no manifest of it or the carriage leaves it as main holds it.
func (g *githubAccess) heldImages(ctx context.Context, due carriage, name string) ([]components.Image, error) {
	path := rollout.ComponentFile(name)
	if !due.changes[path] {
		return nil, nil
	}
	held, err := g.heldBlobs(ctx, due.head)
	if err != nil {
		return nil, err
	}
	if _, ok := held[path]; !ok {
		return nil, nil
	}
	content, found, err := g.readFileAt(ctx, path, due.head)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, fmt.Errorf("%s in %s is listed at %s and cannot be read", path, g.Repo.FullName(), due.head)
	}
	return components.Manifest{Name: "main " + name, Bytes: []byte(content)}.Images()
}

// carriageWaits is whether a release main does not hold as stated waits on the gateways: the cluster awaits it no longer,
// yet not every gateway serves it, so no subscribe commits it.
func carriageWaits(ctx context.Context, p controlplane.Plane, st controlplane.State) (bool, error) {
	awaits, err := p.GatewaysAwaitRelease(st)
	if err != nil || awaits {
		return false, err
	}
	serves, err := p.GatewaysServeRelease(ctx, st)
	return err == nil && !serves, err
}

// ReleaseFor renders p's release for repo from st, so Ensure and Observe judge one rendering whatever keys p holds.
func ReleaseFor(p controlplane.Plane, st controlplane.State, hosting bool, repo clusterrepo.Repo) (rollout.Release, error) {
	return awaitingWorker(releasePlane(p, hosting, repo), st).Release(st)
}

// releasePlane is p with the repository address and hosting its release for repo renders from.
func releasePlane(p controlplane.Plane, hosting bool, repo clusterrepo.Repo) controlplane.Plane {
	p.RepoURL, p.Hosting = repo.URL(), nil
	if hosting {
		p.Hosting = hostingOf(repo.FullName())
	}
	return p
}

// rollOut lands what of the carriage waits on nothing, and the request to read it back, in one commit for Argo CD to
// apply, since Talos never re-applies a manifest.
func (g *githubAccess) rollOut(ctx context.Context, c carriage) error {
	files, err := c.release.Files(g.Repo.FullName())
	if err != nil {
		return err
	}
	landing := c.landing()
	changes := map[string]*string{}
	for _, f := range files {
		if landing[f.Path] {
			content := string(f.Bytes)
			changes[f.Path] = &content
		}
	}
	for path, written := range landing {
		if !written {
			changes[path] = nil
		}
	}
	// The five-minute reports read the release back too, so a request that fails holds no release back.
	if ask, err := g.releaseAsk(ctx, c, files); err != nil {
		log.Printf("%s: subscription %s: the release waits on the next five-minute node report, since it could not ask for one: %v", g.k.cfg.Block, g.SubscriptionID(), err)
	} else if ask != nil {
		written := string(ask)
		changes[report.AskFile] = &written
	}
	if err := g.commit(ctx, c.head, "Carry this release's component set to the cluster", changes); err != nil {
		return fmt.Errorf("committing the release's component set to %s: %w", g.Repo.FullName(), err)
	}
	return nil
}

// releaseChanges is the carriage of the release onto main: each file main lacks as stated, and each one it retires.
func (g *githubAccess) releaseChanges(ctx context.Context, due *heldRelease) (carriage, error) {
	release := due.release
	stated, err := due.rendered()
	if err != nil {
		return carriage{}, err
	}
	head, err := g.Client.HeadCommit(ctx, g.Repo.FullName())
	if err != nil {
		return carriage{}, err
	}
	if head == "" {
		return carriage{}, fmt.Errorf("the cluster repository %s has no main to carry the release to", g.Repo.FullName())
	}
	held, err := g.heldBlobs(ctx, head)
	if err != nil {
		return carriage{}, err
	}
	c := carriage{release: release, head: head, changes: map[string]bool{}, resealed: due.resealed}
	for path, blob := range stated.blobs {
		if held[path] != blob {
			c.changes[path] = true
		}
	}
	retired, err := stated.retiredFrom(release, slices.Sorted(maps.Keys(held)))
	for _, path := range retired {
		c.changes[path] = false
	}
	return c, err
}

// heldBlobs is main's blob SHAs at head, listed once per access, since a validate compares them for the read-back and
// for the step left.
func (g *githubAccess) heldBlobs(ctx context.Context, head string) (map[string]string, error) {
	if held, ok := g.held[head]; ok {
		return held, nil
	}
	held, err := g.listBlobs(ctx, head)
	if err != nil {
		return nil, err
	}
	if g.held == nil {
		g.held = map[string]map[string]string{}
	}
	g.held[head] = held
	return held, nil
}

// listBlobs reads the blob SHAs at head in one listing, since the contents API omits a file past one megabyte.
func (g *githubAccess) listBlobs(ctx context.Context, head string) (map[string]string, error) {
	tree, err := g.Client.CommitTree(ctx, g.Repo.FullName(), head)
	if err != nil {
		return nil, err
	}
	path := "/repos/" + g.Repo.FullName() + "/git/trees/" + url.PathEscape(tree) + "?recursive=1"
	status, raw, err := g.CallLimited(ctx, http.MethodGet, path, nil, MaxTreeAnswerBytes+1)
	if err != nil {
		return nil, err
	}
	if len(raw) > MaxTreeAnswerBytes {
		return nil, fmt.Errorf("the file listing of %s passes %d bytes, so the files it holds cannot all be compared", g.Repo.FullName(), MaxTreeAnswerBytes)
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("listing the files of %s: github returned %d: %s", g.Repo.FullName(), status, safe.LogSafe(string(raw), g.Client.Token))
	}
	var listed struct {
		Truncated bool `json:"truncated"`
		Tree      []struct {
			Path, Type, SHA string
		} `json:"tree"`
	}
	if err := json.Unmarshal(raw, &listed); err != nil {
		return nil, fmt.Errorf("reading the file listing of %s: %w", g.Repo.FullName(), err)
	}
	if listed.Truncated {
		return nil, fmt.Errorf("github truncated the file listing of %s, so the files it holds cannot all be compared", g.Repo.FullName())
	}
	held := map[string]string{}
	for _, e := range listed.Tree {
		if e.Type == "blob" {
			held[e.Path] = e.SHA
		}
	}
	return held, nil
}

// readBack reads a release main holds as stated back from the newest node report and each newer fact of an Application.
func (g *githubAccess) readBack(ctx context.Context, d contract.Desired, held *heldRelease) (applied, problem string, err error) {
	reports, err := g.k.cfg.NodeReports(ctx, d, d.SubscriptionID)
	if err != nil {
		return "", fmt.Sprintf("the node reports cannot be read to read the component set back: %v", err), nil
	}
	newest := operator.NewestReport(reports, time.Time{})
	if newest == nil {
		return "", "the cluster has sent no node report to read the component set back from", nil
	}
	stated, err := held.rendered()
	if err != nil {
		return "", "", err
	}
	read, err := g.k.withApplications(ctx, d, readOf(*newest), applicationsOf(held.release.Components))
	if err != nil {
		return "", fmt.Sprintf("the Applications the cluster states cannot be read to read the component set back: %v", err), nil
	}
	reading, err := stated.readingOf(held.release, read.Body)
	if err != nil {
		return "", "", err
	}
	if reading.Problem != "" {
		waiting, err := noderollout.NamesWaiting(held.release.Components, read)
		if err != nil {
			return "", "", err
		}
		if waiting != "" {
			waiting += "; "
		}
		unplaced, err := leadsWithUnplaced(held.release, read)
		if err != nil {
			return "", "", err
		}
		return "", unplaced + waiting + reading.Problem, nil
	}
	return fmt.Sprintf("Argo CD's component Applications hold each of the release's %d objects", len(reading.Applied)), "", nil
}
