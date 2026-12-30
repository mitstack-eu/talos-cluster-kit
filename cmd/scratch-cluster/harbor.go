package main

import (
	"context"
	"crypto/md5"
	"encoding/base64"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
	"go.yaml.in/yaml/v4"
)

const (
	harborKeySyncJob     = components.HarborBucketKeySyncJob
	harborLibraryJob     = components.HarborLibraryJob
	harborPullAccountJob = components.HarborPullAccountSyncJob
	// The engine's two Jobs are named here, since this command also compiles in the tree of a kit without them.
	engineRegisterJob = "mitstack-openbao-engine-register"
	engineSettleJob   = "mitstack-openbao-engine-settle"
	checkJobWait      = 10 * time.Minute
	// firstSetupWait is past the hour until OpenBao's setup Job first starts and the 15 minutes one run may take.
	firstSetupWait = 80 * time.Minute
)

// setupJobs are Harbor's setup Jobs in their sync order: the key Job is a Sync hook at wave -1, the other two PostSync.
var setupJobs = []string{harborKeySyncJob, harborLibraryJob, harborPullAccountJob}

// harborSetupJobs are the setup Jobs the run's Harbor renders, which lease no bucket key while Harbor keeps its layers on
// the cluster's disks.
func harborSetupJobs(in inputs) []string {
	if in.harborOnDisk {
		return setupJobs[1:]
	}
	return setupJobs
}

// judgeSetupJobs returns each of jobs' start times in sync order, with an error naming each Job missing from the
// repository or the cluster and each PostSync Job that started before the key Job.
func judgeSetupJobs(jobs []string, inRepository map[string]bool, started map[string]time.Time) ([]string, error) {
	var lines, problems []string
	for _, job := range jobs {
		at, ran := started[job]
		switch {
		case !inRepository[job] && !ran:
			problems = append(problems, job+" is missing from the cluster repository and from the cluster")
		case !ran:
			problems = append(problems, job+" is in the cluster repository and left no Job or Event on the cluster"+
				" (Kubernetes keeps Events for about an hour, so a sync older than that reads the same)")
		case !inRepository[job]:
			problems = append(problems, job+" started on the cluster and is missing from the cluster repository")
		}
		if ran {
			lines = append(lines, job+" started at "+at.UTC().Format(time.RFC3339))
		}
	}
	if key, ran := started[harborKeySyncJob]; ran {
		for _, job := range setupJobs[1:] {
			if at, ok := started[job]; ok && at.Before(key) {
				problems = append(problems, fmt.Sprintf("%s started at %s, before %s at %s", job, at.UTC().Format(time.RFC3339),
					harborKeySyncJob, key.UTC().Format(time.RFC3339)))
			}
		}
	}
	if len(problems) > 0 {
		return lines, errors.New(strings.Join(problems, "; "))
	}
	return lines, nil
}

// readBucketAnswer counts BucketAlreadyOwnedByYou as made, so a rerun reuses its bucket.
func readBucketAnswer(status int, body []byte) (created bool, refusal string) {
	if status >= 200 && status < 300 {
		return true, ""
	}
	var doc struct {
		Code    string `xml:"Code"`
		Message string `xml:"Message"`
	}
	if err := xml.Unmarshal(body, &doc); err != nil || doc.Code == "" {
		return false, fmt.Sprintf("HTTP %d: %s", status, strings.TrimSpace(string(body)))
	}
	if doc.Code == "BucketAlreadyOwnedByYou" {
		return true, ""
	}
	return false, fmt.Sprintf("HTTP %d %s: %s", status, doc.Code, doc.Message)
}

// harborRun is what checking Harbor asks of the cluster repository, the cluster and Scaleway.
type harborRun struct {
	inRepository func(ctx context.Context, jobs []string) (map[string]bool, error)
	started      func(ctx context.Context) (map[string]time.Time, error)
	askForBucket func(ctx context.Context) (created bool, refusal string, err error)
	runCheck     func(ctx context.Context) (string, error)
	// setupSucceeded waits until OpenBao's setup Job has succeeded, lastSync says how a component's last sync ended,
	// manifest is what the cluster repository holds of a component, and settleEngine and runEngineAccount run the engine's
	// settle and account Jobs and return their logs.
	setupSucceeded   func(ctx context.Context) (time.Time, error)
	lastSync         func(ctx context.Context, component string) (lastSync, error)
	manifest         func(ctx context.Context, component string) (string, error)
	settleEngine     func(ctx context.Context) (string, error)
	runEngineAccount func(ctx context.Context) (string, error)
	upgrade          engineUpgrade
}

// engineUpgrade is an upgrade of a cluster whose OpenBao already ran the Harbor engine, and zero for any other run.
type engineUpgrade struct {
	began time.Time
	// before is what the cluster repository held of OpenBao and of Harbor before the upgrade.
	before map[string]string
	// unread says why the run could not read the cluster or its repository before the upgrade.
	unread error
}

// asked is whether the run upgrades a cluster that ran the engine, or cannot tell.
func (u engineUpgrade) asked() bool { return !u.began.IsZero() || u.unread != nil }

func (u engineUpgrade) unknown() error {
	if u.unread == nil {
		return nil
	}
	return fmt.Errorf("the run cannot tell what this upgrade changed: %w", u.unread)
}

// checkHarbor checks the run's Harbor on the live cluster repository, cluster and Scaleway.
func checkHarbor(ctx context.Context, in inputs, a *access, upgrade engineUpgrade) error {
	return checkHarborWith(ctx, in, harborRun{
		upgrade: upgrade,
		inRepository: func(ctx context.Context, jobs []string) (map[string]bool, error) {
			return setupJobsInRepository(ctx, newGitHub(in), clusterRepository(in), jobs)
		},
		started:      func(ctx context.Context) (map[string]time.Time, error) { return setupJobsStarted(ctx, a) },
		askForBucket: func(ctx context.Context) (bool, string, error) { return askForBucket(ctx, in) },
		runCheck: func(ctx context.Context) (string, error) {
			return runFromCronJob(ctx, a, in, components.HarborCheckJob)
		},
		setupSucceeded: func(ctx context.Context) (time.Time, error) { return setupSucceeded(ctx, a) },
		lastSync: func(ctx context.Context, component string) (lastSync, error) {
			return lastSyncOf(ctx, a, component)
		},
		manifest: manifestsOf(in),
		settleEngine: func(ctx context.Context) (string, error) {
			manifest, err := manifestsOf(in)(ctx, components.OpenBaoName)
			if err != nil {
				return "", err
			}
			return runSettleJob(ctx, a, in, manifest)
		},
		runEngineAccount: func(ctx context.Context) (string, error) {
			return runFromCronJob(ctx, a, in, components.HarborEngineJob)
		},
	})
}

// checkHarborWith judges the setup Jobs before it asks Scaleway for a bucket Harbor stores in, so a missing Job fails the
// run before any storage exists, and asks for no bucket while Harbor keeps its layers on the cluster's disks.
func checkHarborWith(ctx context.Context, in inputs, run harborRun) error {
	jobs := harborSetupJobs(in)
	inRepository, err := run.inRepository(ctx, jobs)
	if err != nil {
		return err
	}
	started, err := run.started(ctx)
	if err != nil {
		return err
	}
	traced := slices.DeleteFunc(slices.Clone(jobs), func(job string) bool {
		_, ran := started[job]
		return inRepository[job] && !ran
	})
	var synced error
	if len(traced) < len(jobs) {
		if synced = judgeSetupSync(ctx, run, jobs); synced != nil {
			traced = jobs
		}
	}
	lines, judged := judgeSetupJobs(traced, inRepository, started)
	for _, line := range lines {
		say("%s", line)
	}
	judged = errors.Join(synced, judged)
	if judged != nil {
		judged = fmt.Errorf("the setup Jobs of Harbor: %w", judged)
		if !run.upgrade.asked() {
			return judged
		}
		// An upgrade can outlast the setup Jobs' Events, which says nothing of the engine.
		return errors.Join(judged, checkEngine(ctx, run))
	}
	if !in.harborOnDisk {
		created, refusal, err := run.askForBucket(ctx)
		if err != nil {
			return err
		}
		if created {
			say("Scaleway made the bucket %s", in.label.harborBucket())
		} else {
			say("Scaleway refused the bucket %s: %s; the run goes on without storage", in.label.harborBucket(), refusal)
		}
	}
	engine := checkEngine(ctx, run)
	log, err := run.runCheck(ctx)
	if log != "" {
		say("the Harbor check's log:\n%s", log)
	}
	return errors.Join(engine, err)
}

// judgeSetupSync fails unless Harbor's last sync ran each of jobs to its end, which that sync still tells once Argo CD
// deleted the Jobs and Kubernetes their Events.
func judgeSetupSync(ctx context.Context, run harborRun, jobs []string) error {
	if err := run.upgrade.unknown(); err != nil {
		return err
	}
	last, err := run.lastSync(ctx, components.HarborName)
	if err != nil {
		return fmt.Errorf("reading Harbor's last sync: %w", err)
	}
	say("%s", last)
	return errors.Join(run.missedSync(ctx, components.HarborName, last), last.ran(jobs...))
}

// missedSync fails when last finished before the run's upgrade began and that upgrade changed component. Argo CD starts
// no sync for an upgrade that left the component's objects as they were, so an earlier one counts then.
func (run harborRun) missedSync(ctx context.Context, component string, last lastSync) error {
	if !last.finished.Before(run.upgrade.began) {
		return nil
	}
	now, err := run.manifest(ctx, component)
	same := false
	if err == nil {
		same, err = sameObjects(run.upgrade.before[component], now)
	}
	if err != nil {
		return fmt.Errorf("the run cannot tell whether its upgrade changed %s: reading the cluster repository's %s manifest: %w", component, component, err)
	}
	if same {
		say("this run's upgrade left the objects of %s as they were, so its earlier sync counts", last.application)
		return nil
	}
	return fmt.Errorf("the last sync of %s finished at %s, before this run's upgrade began at %s", last.application,
		last.finished.UTC().Format(time.RFC3339), run.upgrade.began.UTC().Format(time.RFC3339))
}

// sameObjects is whether two manifests hold the same objects, whatever their comments and order.
func sameObjects(a, b string) (bool, error) {
	before, err := objectsOf(a)
	if err != nil {
		return false, err
	}
	after, err := objectsOf(b)
	return slices.Equal(before, after), err
}

func objectsOf(manifest string) ([]string, error) {
	var objects []string
	docs := yaml.NewDecoder(strings.NewReader(manifest))
	for {
		var doc any
		err := docs.Decode(&doc)
		if errors.Is(err, io.EOF) {
			slices.Sort(objects)
			return objects, nil
		}
		if err != nil {
			return nil, err
		}
		if doc == nil {
			continue
		}
		object, err := yaml.Marshal(doc)
		if err != nil {
			return nil, err
		}
		objects = append(objects, string(object))
	}
}

func clusterRepository(in inputs) string { return string(in.label) + "-cluster" }

// manifestsOf reads what the run's cluster repository holds of a component, which Argo CD applies.
func manifestsOf(in inputs) func(ctx context.Context, component string) (string, error) {
	return func(ctx context.Context, component string) (manifest string, err error) {
		err = newGitHub(in).raw(ctx, "/repos/"+url.PathEscape(in.githubOwner)+"/"+url.PathEscape(clusterRepository(in))+"/contents/"+
			rollout.ComponentFile(component), &manifest)
		return manifest, err
	}
}

func setupJobsInRepository(ctx context.Context, g gitHub, repo string, jobs []string) (map[string]bool, error) {
	base := "/repos/" + url.PathEscape(g.owner) + "/" + url.PathEscape(repo)
	var tree struct {
		Tree []struct {
			Path string `json:"path"`
			Type string `json:"type"`
		} `json:"tree"`
	}
	if _, err := g.call(ctx, http.MethodGet, base+"/git/trees/HEAD?recursive=1", &tree); err != nil {
		return nil, fmt.Errorf("reading the cluster repository: %w", err)
	}
	found := map[string]bool{}
	for _, entry := range tree.Tree {
		if entry.Type != "blob" || !strings.Contains(entry.Path, "harbor") {
			continue
		}
		var content string
		req := base + "/contents/" + entry.Path
		if err := g.raw(ctx, req, &content); err != nil {
			return nil, err
		}
		for _, job := range jobs {
			if strings.Contains(content, "name: "+job+"\n") {
				found[job] = true
			}
		}
	}
	return found, nil
}

// setupJobsStarted reads each setup Job's start from the Jobs still standing and from the events of those a hook
// deleted on success.
func setupJobsStarted(ctx context.Context, a *access) (map[string]time.Time, error) {
	started := map[string]time.Time{}
	var jobs struct {
		Items []struct {
			Metadata struct {
				Name string `json:"name"`
			} `json:"metadata"`
			Status struct {
				StartTime time.Time `json:"startTime"`
			} `json:"status"`
		} `json:"items"`
	}
	if err := a.get(ctx, "/apis/batch/v1/jobs", &jobs); err != nil {
		return nil, err
	}
	for _, j := range jobs.Items {
		if !j.Status.StartTime.IsZero() {
			started[j.Metadata.Name] = j.Status.StartTime
		}
	}
	var events struct {
		Items []struct {
			InvolvedObject struct {
				Kind, Name string
			} `json:"involvedObject"`
			Reason         string    `json:"reason"`
			FirstTimestamp time.Time `json:"firstTimestamp"`
		} `json:"items"`
	}
	if err := a.get(ctx, "/api/v1/events?fieldSelector=involvedObject.kind%3DJob", &events); err != nil {
		return nil, err
	}
	for _, e := range events.Items {
		at, seen := started[e.InvolvedObject.Name]
		if e.Reason == "SuccessfulCreate" && !e.FirstTimestamp.IsZero() && (!seen || e.FirstTimestamp.Before(at)) {
			started[e.InvolvedObject.Name] = e.FirstTimestamp
		}
	}
	return started, nil
}

// beforeEngineUpgrade waits, before an upgrade's first call, until the setup Job of a cluster that lists a pushing
// repository mounted the engine, since the upgrade of a cluster that never ran it says nothing of a rebuilt one.
func beforeEngineUpgrade(ctx context.Context, open func(ctx context.Context) (*access, error),
	manifest func(ctx context.Context, component string) (string, error)) engineUpgrade {
	a, err := open(ctx)
	if err != nil {
		return engineUpgrade{unread: err}
	}
	defer a.close()
	say("waiting until OpenBao's setup Job has succeeded, up to %s, since the upgrade must find the Harbor engine mounted", firstSetupWait)
	at, err := setupSucceeded(ctx, a)
	if err != nil && strings.Contains(err.Error(), "answered 404") {
		say("the cluster lists no repository that pushes to Harbor yet, so the run judges no sync of OpenBao for this upgrade")
		return engineUpgrade{}
	}
	if err != nil {
		return engineUpgrade{unread: err}
	}
	say("OpenBao's setup Job last succeeded at %s, before this run's upgrade", at.UTC().Format(time.RFC3339))
	before := map[string]string{}
	for _, component := range []string{components.OpenBaoName, components.HarborName} {
		if before[component], err = manifest(ctx, component); err != nil {
			return engineUpgrade{unread: fmt.Errorf("reading the cluster repository's %s manifest: %w", component, err)}
		}
	}
	return engineUpgrade{began: time.Now(), before: before}
}

// checkEngine reads OpenBao's last sync and each member's engine, then the account the engine holds at Harbor.
func checkEngine(ctx context.Context, run harborRun) error {
	at, err := run.setupSucceeded(ctx)
	if err != nil {
		return err
	}
	say("OpenBao's setup Job, which this run never starts, last succeeded at %s", at.UTC().Format(time.RFC3339))
	return errors.Join(checkEngineMembers(ctx, run), checkEngineAccount(ctx, run))
}

// checkEngineMembers judges the engine's two Jobs in OpenBao's last sync, then every member. It starts no settle Job after
// a sync whose own failed, since a reload would hide what that sync left; a sync that never came left nothing to hide.
func checkEngineMembers(ctx context.Context, run harborRun) error {
	last, err := run.lastSync(ctx, components.OpenBaoName)
	if err != nil {
		return fmt.Errorf("reading OpenBao's last sync: %w", err)
	}
	say("%s", last)
	if err := run.upgrade.unknown(); err != nil {
		return err
	}
	missed := run.missedSync(ctx, components.OpenBaoName, last)
	if missed == nil && run.upgrade.asked() {
		if err := last.ran(engineRegisterJob, engineSettleJob); err != nil {
			return err
		}
	}
	return errors.Join(missed, settleMembers(ctx, run))
}

// settleMembers fails unless the settle Job names one and the same engine on each member and reloaded none.
func settleMembers(ctx context.Context, run harborRun) error {
	var err error
	for range 2 {
		var log string
		log, err = run.settleEngine(ctx)
		if log != "" {
			say("the engine's settle Job's log:\n%s", log)
		}
		if strings.Contains(log, "reloading the Harbor engine") || strings.Contains(log, "moved the Harbor engine") || strings.Contains(log, "moving the Harbor engine") {
			return errors.New("the run's settle Job had to reload the engine, so the last sync left it stopped on a member or mounted at another version")
		}
		if err == nil {
			return judgeEngineMembers(log)
		}
		if log == "" {
			break // A second Job would hide a reload this one never told of.
		}
	}
	return fmt.Errorf("the engine's settle Job: %w", err)
}

// judgeEngineMembers fails unless the settle Job's log names the same engine's hash on every OpenBao member.
func judgeEngineMembers(log string) error {
	var unproven, hashes []string
	for i := range components.OpenBaoMembers {
		pod, host := components.OpenBaoMember(i)
		found := regexp.MustCompile(regexp.QuoteMeta(host) + `:8200 runs the Harbor engine of SHA-256 ([0-9a-f]{64})\b`).FindStringSubmatch(log)
		if found == nil {
			unproven = append(unproven, pod)
			continue
		}
		hashes = append(hashes, found[1])
	}
	if len(unproven) > 0 {
		return fmt.Errorf("the engine's settle Job names no Harbor engine's SHA-256 on %s", strings.Join(unproven, ", "))
	}
	if running := slices.Compact(hashes); len(running) > 1 {
		return fmt.Errorf("the members run more than one Harbor engine, of SHA-256 %s", strings.Join(running, " and "))
	}
	return nil
}

// checkEngineAccount fails unless one of two runs of the engine's account Job, since the first may only make the account,
// ends with Harbor taking the account OpenBao's engine holds.
func checkEngineAccount(ctx context.Context, run harborRun) error {
	for range 2 {
		log, err := run.runEngineAccount(ctx)
		if log != "" {
			say("the engine's account Job's log:\n%s", log)
		}
		if err != nil {
			return fmt.Errorf("the engine's account Job: %w", err)
		}
		if strings.Contains(log, "OpenBao's engine holds the account") && strings.Contains(log, "and Harbor takes it") {
			return nil
		}
	}
	return errors.New("two runs of the engine's account Job never read Harbor taking the account OpenBao's engine holds")
}

// lastSync is when Argo CD's last sync of an Application finished and how each hook it ran ended.
type lastSync struct {
	application string
	finished    time.Time
	hooks       []hookEnd
}

type hookEnd struct{ name, phase string }

func (s lastSync) String() string {
	line := fmt.Sprintf("Argo CD's last sync of %s finished at %s", s.application, s.finished.UTC().Format(time.RFC3339))
	if len(s.hooks) == 0 {
		return line + " and ran no hook, so it says how no Job ended"
	}
	var ended []string
	for _, h := range s.hooks {
		ended = append(ended, h.name+" "+h.phase)
	}
	return line + ": " + strings.Join(ended, ", ")
}

// ran fails unless the sync ran each of jobs to its end.
func (s lastSync) ran(jobs ...string) error {
	for _, job := range jobs {
		if !slices.Contains(s.hooks, hookEnd{job, "Succeeded"}) {
			return fmt.Errorf("%s did not succeed in the last sync: %s", job, s)
		}
	}
	return nil
}

func lastSyncOf(ctx context.Context, a *access, component string) (lastSync, error) {
	last := lastSync{application: rollout.ApplicationPrefix + component}
	var app struct {
		Status struct {
			OperationState struct {
				FinishedAt time.Time `json:"finishedAt"`
				SyncResult struct {
					Resources []struct {
						Name      string `json:"name"`
						HookType  string `json:"hookType"`
						HookPhase string `json:"hookPhase"`
					} `json:"resources"`
				} `json:"syncResult"`
			} `json:"operationState"`
		} `json:"status"`
	}
	if err := a.get(ctx, "/apis/argoproj.io/v1alpha1/namespaces/argocd/applications/"+last.application, &app); err != nil {
		return last, err
	}
	last.finished = app.Status.OperationState.FinishedAt
	for _, r := range app.Status.OperationState.SyncResult.Resources {
		if r.HookType != "" {
			last.hooks = append(last.hooks, hookEnd{r.Name, r.HookPhase})
		}
	}
	return last, nil
}

// runSettleJob runs the settle Job the cluster repository's OpenBao manifest holds once as a Job of the run's own, since
// Argo CD deletes its own once it succeeded, and returns its log.
func runSettleJob(ctx context.Context, a *access, in inputs, manifest string) (string, error) {
	docs := yaml.NewDecoder(strings.NewReader(manifest))
	for {
		var doc struct {
			Kind     string
			Metadata struct{ Name, Namespace string }
			Spec     map[string]any
		}
		err := docs.Decode(&doc)
		if errors.Is(err, io.EOF) {
			return "", fmt.Errorf("the cluster repository's OpenBao manifest holds no Job %s", engineSettleJob)
		}
		if err != nil {
			return "", fmt.Errorf("reading the cluster repository's OpenBao manifest: %w", err)
		}
		if doc.Kind == "Job" && doc.Metadata.Name == engineSettleJob {
			// The run reads only a Job's newest pod, so a second one would hide the reload the first one made.
			doc.Spec["backoffLimit"] = 0
			return runOwnJob(ctx, a, in, doc.Metadata.Namespace, doc.Metadata.Name, doc.Spec)
		}
	}
}

// setupSucceeded waits until OpenBao's hourly setup Job, which mounts the engine and writes the login role its account
// Job uses, has succeeded since that Job's CronJob came to the cluster, and returns the time of its last success.
func setupSucceeded(ctx context.Context, a *access) (time.Time, error) {
	ctx, cancel := context.WithTimeout(ctx, firstSetupWait)
	defer cancel()
	var account struct {
		Metadata struct {
			CreationTimestamp time.Time `json:"creationTimestamp"`
		} `json:"metadata"`
	}
	if err := a.get(ctx, "/apis/batch/v1/namespaces/"+components.HarborNamespace+"/cronjobs/"+components.HarborEngineJob, &account); err != nil {
		return time.Time{}, fmt.Errorf("reading the CronJob %s: %w", components.HarborEngineJob, err)
	}
	var at time.Time
	for {
		err := a.watch(ctx, "/apis/batch/v1/namespaces/"+components.DeployKeyNamespace+"/cronjobs", "CronJob "+components.OpenBaoSetupName,
			components.OpenBaoSetupName, checkJobWait, func(object json.RawMessage) (bool, error) {
				var cron struct {
					Status struct {
						LastSuccessfulTime time.Time `json:"lastSuccessfulTime"`
					} `json:"status"`
				}
				if err := json.Unmarshal(object, &cron); err != nil {
					return false, err
				}
				at = cron.Status.LastSuccessfulTime
				return at.After(account.Metadata.CreationTimestamp), nil
			})
		// The API server ends a watch at its time limit, and a lost connection ends one inside an event.
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			continue
		}
		if err != nil {
			return time.Time{}, fmt.Errorf("no run of OpenBao's setup Job succeeded: %w", err)
		}
		return at, nil
	}
}

// runFromCronJob runs Harbor's CronJob name once as a Job of the run's own, and returns the newest pod's log whether or
// not the Job failed, since a failed Job's log says why.
func runFromCronJob(ctx context.Context, a *access, in inputs, cronJob string) (string, error) {
	ns := "/apis/batch/v1/namespaces/" + components.HarborNamespace
	var cron struct {
		Spec struct {
			JobTemplate struct {
				Spec map[string]any `json:"spec"`
			} `json:"jobTemplate"`
		} `json:"spec"`
	}
	if err := a.get(ctx, ns+"/cronjobs/"+cronJob, &cron); err != nil {
		return "", fmt.Errorf("reading the CronJob %s: %w", cronJob, err)
	}
	return runOwnJob(ctx, a, in, components.HarborNamespace, cronJob, cron.Spec.JobTemplate.Spec)
}

// runOwnJob runs spec as a Job named after of and the time, which leaves the run's label out of the name, since
// Kubernetes caps it at 63 characters.
func runOwnJob(ctx context.Context, a *access, in inputs, namespace, of string, spec map[string]any) (string, error) {
	name := of + "-" + strconv.FormatInt(time.Now().Unix(), 36)
	return a.runJob(ctx, namespace, name, map[string]any{"apiVersion": "batch/v1", "kind": "Job",
		"metadata": map[string]any{"name": name, "labels": map[string]string{loopLabel: string(in.label)}}, "spec": spec})
}

// bucketObjects reads one page of a ListObjectsV2 answer, with the token of the next page when there is one.
func bucketObjects(body []byte) (keys []string, next string, err error) {
	var page struct {
		Contents []struct {
			Key string `xml:"Key"`
		} `xml:"Contents"`
		NextContinuationToken string `xml:"NextContinuationToken"`
	}
	if err := xml.Unmarshal(body, &page); err != nil {
		return nil, "", fmt.Errorf("reading Scaleway's object list: %w", err)
	}
	for _, c := range page.Contents {
		keys = append(keys, c.Key)
	}
	return keys, page.NextContinuationToken, nil
}

// bucketDeleteAnswer takes a bucket Scaleway deleted or never had, and quotes any other answer.
func bucketDeleteAnswer(status int, body []byte) error {
	if (status >= 200 && status < 300) || status == http.StatusNotFound {
		return nil
	}
	return fmt.Errorf("the bucket stays at Scaleway, which answered HTTP %d: %s", status, strings.TrimSpace(string(body)))
}

func bucketAddress(in inputs) string {
	return "https://" + in.label.harborBucket() + ".s3." + scalewayRegion + ".scw.cloud/"
}

// deleteBucket deletes the bucket of the run's name only when it carries the run's tag, since the name alone proves
// nothing.
func deleteBucket(ctx context.Context, in inputs) error {
	status, body, err := scaleway(ctx, in, http.MethodGet, bucketAddress(in)+"?tagging")
	if err != nil {
		return err
	}
	ours, err := bucketToDelete(in.label, status, body)
	if err != nil || !ours {
		return err
	}
	return removeBucket(ctx, in)
}

// removeBucket empties the bucket first, since S3 refuses to delete a bucket that holds objects.
func removeBucket(ctx context.Context, in inputs) error {
	next := ""
	for {
		query := url.Values{"list-type": {"2"}}
		if next != "" {
			query.Set("continuation-token", next)
		}
		status, body, err := scaleway(ctx, in, http.MethodGet, bucketAddress(in)+"?"+query.Encode())
		if err != nil {
			return err
		}
		if status == http.StatusNotFound {
			return nil
		}
		if status != http.StatusOK {
			return fmt.Errorf("listing the bucket's objects answered HTTP %d: %s", status, strings.TrimSpace(string(body)))
		}
		keys, token, err := bucketObjects(body)
		if err != nil {
			return err
		}
		for _, key := range keys {
			status, body, err := scaleway(ctx, in, http.MethodDelete, bucketAddress(in)+objectPath(key))
			if err != nil {
				return err
			}
			if status/100 != 2 && status != http.StatusNotFound {
				return fmt.Errorf("deleting the object %s answered HTTP %d: %s", key, status, strings.TrimSpace(string(body)))
			}
		}
		if token == "" {
			break
		}
		next = token
	}
	status, body, err := scaleway(ctx, in, http.MethodDelete, bucketAddress(in))
	if err != nil {
		return err
	}
	return bucketDeleteAnswer(status, body)
}

// objectPath escapes each segment of a key alone, since its slashes are part of the object's address.
func objectPath(key string) string {
	parts := strings.Split(key, "/")
	for i, p := range parts {
		parts[i] = url.PathEscape(p)
	}
	return strings.Join(parts, "/")
}

// askForBucket tags a bucket Scaleway makes now with the run's label, which teardown asks for before it deletes it, and
// deletes the bucket again when Scaleway refuses the tag.
func askForBucket(ctx context.Context, in inputs) (created bool, refusal string, err error) {
	status, body, err := scaleway(ctx, in, http.MethodPut, bucketAddress(in))
	if err != nil {
		return false, "", err
	}
	created, refusal = readBucketAnswer(status, body)
	if status/100 == 2 {
		if err := tagBucket(ctx, in); err != nil {
			return false, "", errors.Join(err, removeBucket(ctx, in))
		}
	}
	return created, refusal, nil
}

func tagBucket(ctx context.Context, in inputs) error {
	status, body, err := scalewaySend(ctx, in, http.MethodPut, bucketAddress(in)+"?tagging", bucketTagging(in.label))
	if err != nil {
		return err
	}
	if status/100 != 2 {
		return fmt.Errorf("tagging the bucket %s with the run's label answered HTTP %d: %s", in.label.harborBucket(), status,
			strings.TrimSpace(string(body)))
	}
	return nil
}

type bucketTags struct {
	XMLName xml.Name    `xml:"Tagging"`
	Tags    []bucketTag `xml:"TagSet>Tag"`
}

type bucketTag struct {
	Key   string `xml:"Key"`
	Value string `xml:"Value"`
}

// bucketTagging is the tag set that proves a bucket the run's, since a bucket carries no labels.
func bucketTagging(l runLabel) []byte {
	doc, err := xml.Marshal(bucketTags{Tags: []bucketTag{{Key: loopLabel, Value: string(l)}}})
	if err != nil {
		panic(err)
	}
	return doc
}

// bucketToDelete reads Scaleway's answer to the bucket's tags: the run's bucket is deleted, a bucket that is gone is
// nothing to delete, and any other bucket of its name is kept with an error naming it.
func bucketToDelete(l runLabel, status int, body []byte) (bool, error) {
	if status == http.StatusOK {
		var doc bucketTags
		if err := xml.Unmarshal(body, &doc); err != nil {
			return false, fmt.Errorf("reading the tags of the bucket %s: %w", l.harborBucket(), err)
		}
		for _, tag := range doc.Tags {
			if tag.Key == loopLabel && tag.Value == string(l) {
				return true, nil
			}
		}
		return false, fmt.Errorf("the bucket %s carries no tag %s=%s, so no run labelled %s made it, and teardown keeps it",
			l.harborBucket(), loopLabel, l, l)
	}
	var answer struct {
		Code string `xml:"Code"`
	}
	if status == http.StatusNotFound && xml.Unmarshal(body, &answer) == nil && answer.Code == "NoSuchBucket" {
		return false, nil
	}
	return false, fmt.Errorf("the tags of the bucket %s got HTTP %d from Scaleway: %s, and teardown keeps a bucket it "+
		"cannot prove the run's", l.harborBucket(), status, strings.TrimSpace(string(body)))
}

func scaleway(ctx context.Context, in inputs, method, address string) (int, []byte, error) {
	return scalewaySend(ctx, in, method, address, nil)
}

// scalewaySend has curl sign the request from a config file in memoryDir, so neither key reaches a command line, and
// sends payload with the Content-MD5 S3 asks of a request that carries one.
func scalewaySend(ctx context.Context, in inputs, method, address string, payload []byte) (int, []byte, error) {
	config, err := os.CreateTemp(memoryDir, "scratch-scw-")
	if err != nil {
		return 0, nil, err
	}
	defer os.Remove(config.Name())
	fmt.Fprintf(config, "user = \"%s:%s\"\naws-sigv4 = \"aws:amz:%s:s3\"\n", in.scaleway.access, in.scaleway.secret, scalewayRegion)
	if err := config.Close(); err != nil {
		return 0, nil, err
	}
	out := filepath.Join(filepath.Dir(config.Name()), filepath.Base(config.Name())+".body")
	defer os.Remove(out)
	send := []string{"-H", "Content-Length: 0"}
	if payload != nil {
		file := filepath.Join(filepath.Dir(config.Name()), filepath.Base(config.Name())+".payload")
		if err := os.WriteFile(file, payload, 0o600); err != nil {
			return 0, nil, err
		}
		defer os.Remove(file)
		sum := md5.Sum(payload)
		send = []string{"-H", "Content-MD5: " + base64.StdEncoding.EncodeToString(sum[:]), "-H", "Content-Type: application/xml",
			"--data-binary", "@" + file}
	}
	args := append([]string{"-q", "-sS", "--proto", "=https", "-K", config.Name(), "-X", method}, send...)
	cmd := exec.CommandContext(ctx, "curl", append(args, "-o", out, "-w", "%{http_code}", address)...)
	code, err := cmd.Output()
	if err != nil {
		return 0, nil, fmt.Errorf("asking Scaleway %s %s: %w", method, address, err)
	}
	status, err := strconv.Atoi(strings.TrimSpace(string(code)))
	if err != nil {
		return 0, nil, err
	}
	body, err := os.ReadFile(out)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return 0, nil, err
	}
	return status, body, nil
}
