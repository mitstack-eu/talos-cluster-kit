package main

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/components"
)

const (
	harborKeySyncJob     = components.HarborBucketKeySyncJob
	harborLibraryJob     = components.HarborLibraryJob
	harborPullAccountJob = components.HarborPullAccountSyncJob
	checkJobWait         = 10 * time.Minute
)

// setupJobs are Harbor's setup Jobs in their sync order: the key Job is a Sync hook at wave -1, the other two PostSync.
var setupJobs = []string{harborKeySyncJob, harborLibraryJob, harborPullAccountJob}

// judgeSetupJobs names each setup Job missing from the repository or the cluster, and each PostSync Job that started
// before the key Job, else lists each Job's start time in sync order.
func judgeSetupJobs(inRepository map[string]bool, started map[string]time.Time) ([]string, error) {
	var lines, problems []string
	for _, job := range setupJobs {
		at, ran := started[job]
		switch {
		case !inRepository[job] && !ran:
			problems = append(problems, job+" is missing from the cluster repository and from the cluster")
		case !ran:
			problems = append(problems, job+" is in the cluster repository and never started on the cluster")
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

// readBucketAnswer reads Scaleway's answer to the bucket request, quoting its error document when it refused.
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

// checkHarbor reads the three setup Jobs from the repository and the cluster before any storage step, then asks
// Scaleway for the bucket and runs Harbor's check, whose log is printed whole.
func checkHarbor(ctx context.Context, in inputs, a *access) error {
	inRepository, err := setupJobsInRepository(ctx, newGitHub(in), string(in.label)+"-cluster")
	if err != nil {
		return err
	}
	started, err := setupJobsStarted(ctx, a)
	if err != nil {
		return err
	}
	lines, judged := judgeSetupJobs(inRepository, started)
	for _, line := range lines {
		say("%s", line)
	}
	if judged != nil {
		return fmt.Errorf("Harbor's setup Jobs: %w", judged)
	}
	created, refusal, err := askForBucket(ctx, in, http.MethodPut)
	if err != nil {
		return err
	}
	if created {
		say("Scaleway made the bucket %s", in.label.harborBucket())
	} else {
		say("Scaleway refused the bucket %s: %s; the run goes on without storage", in.label.harborBucket(), refusal)
	}
	log, err := runCheck(ctx, a, in)
	if err != nil {
		return err
	}
	say("the Harbor check's log:\n%s", log)
	return nil
}

// setupJobsInRepository reads which setup Jobs the cluster repository's Harbor files name.
func setupJobsInRepository(ctx context.Context, g gitHub, repo string) (map[string]bool, error) {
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
		for _, job := range setupJobs {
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

// runCheck starts Harbor's check from its CronJob and returns its pod's log once the Job ends.
func runCheck(ctx context.Context, a *access, in inputs) (string, error) {
	ns := "/apis/batch/v1/namespaces/" + components.HarborNamespace
	var cron struct {
		Spec struct {
			JobTemplate struct {
				Spec map[string]any `json:"spec"`
			} `json:"jobTemplate"`
		} `json:"spec"`
	}
	if err := a.get(ctx, ns+"/cronjobs/"+components.HarborCheckJob, &cron); err != nil {
		return "", fmt.Errorf("reading Harbor's check: %w", err)
	}
	name := components.HarborCheckJob + "-" + string(in.label) + "-" + strconv.FormatInt(time.Now().Unix(), 36)
	job := map[string]any{"apiVersion": "batch/v1", "kind": "Job",
		"metadata": map[string]any{"name": name, "labels": map[string]string{loopLabel: string(in.label)}},
		"spec":     cron.Spec.JobTemplate.Spec}
	if err := a.do(ctx, http.MethodPost, ns+"/jobs", job, nil); err != nil {
		return "", fmt.Errorf("starting Harbor's check: %w", err)
	}
	say("started the Harbor check as the Job %s", name)
	if err := a.watchJob(ctx, components.HarborNamespace, name, checkJobWait); err != nil {
		return "", err
	}
	var pods struct {
		Items []struct {
			Metadata struct {
				Name string `json:"name"`
			} `json:"metadata"`
		} `json:"items"`
	}
	podsPath := "/api/v1/namespaces/" + components.HarborNamespace + "/pods"
	if err := a.get(ctx, podsPath+"?labelSelector=job-name%3D"+name, &pods); err != nil || len(pods.Items) == 0 {
		return "", fmt.Errorf("finding the check's pod: %d found, %v", len(pods.Items), err)
	}
	var log string
	err := a.get(ctx, podsPath+"/"+pods.Items[len(pods.Items)-1].Metadata.Name+"/log", &log)
	return log, err
}

// askForBucket sends method for the run's bucket to Scaleway, signed by curl from a config file in memory, so neither
// key reaches a command line or a disk.
func askForBucket(ctx context.Context, in inputs, method string) (created bool, refusal string, err error) {
	status, body, err := scaleway(ctx, in, method, "https://"+in.label.harborBucket()+".s3."+scalewayRegion+".scw.cloud/")
	if err != nil {
		return false, "", err
	}
	created, refusal = readBucketAnswer(status, body)
	return created, refusal, nil
}

func scaleway(ctx context.Context, in inputs, method, address string) (int, []byte, error) {
	config, err := os.CreateTemp(shm(), "scratch-scw-")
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
	cmd := exec.CommandContext(ctx, "curl", "-q", "-sS", "--proto", "=https", "-K", config.Name(), "-X", method,
		"-H", "Content-Length: 0", "-o", out, "-w", "%{http_code}", address)
	code, err := cmd.Output()
	if err != nil {
		return 0, nil, fmt.Errorf("asking Scaleway %s %s: %w", method, address, err)
	}
	status, err := strconv.Atoi(strings.TrimSpace(string(code)))
	if err != nil {
		return 0, nil, err
	}
	body, _ := os.ReadFile(out)
	return status, body, nil
}
