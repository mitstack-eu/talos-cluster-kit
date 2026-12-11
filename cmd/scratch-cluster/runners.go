package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/components"
)

const (
	// runnerCheckPods is how many job pods the check starts one after another: the first also pulls the images, and the
	// later ones show the start on a server that holds them.
	runnerCheckPods = 3
	runnerCheckWait = 10 * time.Minute
	runnerContainer = "runner"
	dockerContainer = "dind"
)

// runnerServices switches the runner services on with the images the run names, in a scale set GitHub never sees, since
// the stand-in refuses the lease of the token the set registers with.
func runnerServices(in inputs) *components.RunnerInputs {
	return &components.RunnerInputs{Organization: in.githubOwner, Group: string(in.label), ScaleSet: string(in.label),
		RunnerImage: in.runnerImage, DindImage: in.dockerImage, LeaseResource: scratchBlock, IsolateJobs: true}
}

type container struct {
	Name         string         `json:"name"`
	Resources    resourceLimits `json:"resources"`
	StartupProbe *struct {
		PeriodSeconds int `json:"periodSeconds"`
	} `json:"startupProbe"`
}

type resourceLimits struct {
	Limits struct {
		CPU string `json:"cpu"`
	} `json:"limits"`
}

type containerStatus struct {
	Name    string `json:"name"`
	Started *bool  `json:"started"`
	State   struct {
		Waiting *struct {
			Reason  string `json:"reason"`
			Message string `json:"message"`
		} `json:"waiting"`
		Running *struct {
			StartedAt time.Time `json:"startedAt"`
		} `json:"running"`
		Terminated *struct {
			ExitCode   int       `json:"exitCode"`
			Reason     string    `json:"reason"`
			StartedAt  time.Time `json:"startedAt"`
			FinishedAt time.Time `json:"finishedAt"`
		} `json:"terminated"`
	} `json:"state"`
}

func (s containerStatus) startedAt() (time.Time, bool) {
	switch {
	case s.State.Running != nil:
		return s.State.Running.StartedAt, true
	case s.State.Terminated != nil:
		return s.State.Terminated.StartedAt, true
	}
	return time.Time{}, false
}

func (s containerStatus) waitingFor() string {
	w := s.State.Waiting
	if w == nil {
		return ""
	}
	if w.Message == "" {
		return ": " + w.Reason
	}
	return ": " + w.Reason + ": " + w.Message
}

type jobPod struct {
	Metadata struct {
		Name string `json:"name"`
	} `json:"metadata"`
	Spec struct {
		NodeName       string      `json:"nodeName"`
		InitContainers []container `json:"initContainers"`
	} `json:"spec"`
	Status struct {
		Conditions []struct {
			Type    string `json:"type"`
			Status  string `json:"status"`
			Reason  string `json:"reason"`
			Message string `json:"message"`
		} `json:"conditions"`
		InitContainerStatuses []containerStatus `json:"initContainerStatuses"`
		ContainerStatuses     []containerStatus `json:"containerStatuses"`
	} `json:"status"`
}

type podEvent struct {
	LastTimestamp time.Time `json:"lastTimestamp"`
	EventTime     time.Time `json:"eventTime"`
	Type          string    `json:"type"`
	Reason        string    `json:"reason"`
	Message       string    `json:"message"`
	Count         int       `json:"count"`
}

// when is the event's time, which an event written through the events.k8s.io API may carry in eventTime alone.
func (e podEvent) when() time.Time {
	if e.LastTimestamp.IsZero() {
		return e.EventTime
	}
	return e.LastTimestamp
}

type podEvents struct {
	Items []podEvent `json:"items"`
}

func podEventsPath(pod string) string {
	return "/api/v1/namespaces/" + components.RunnersNamespace + "/events?" +
		url.Values{"fieldSelector": {"involvedObject.name=" + pod}}.Encode()
}

// podEventLines quotes the pod's events oldest first, so a pod that never started shows what held it.
func podEventLines(events podEvents) []string {
	items := slices.Clone(events.Items)
	slices.SortStableFunc(items, func(a, b podEvent) int { return a.when().Compare(b.when()) })
	lines := make([]string, 0, len(items))
	for _, e := range items {
		times := ""
		if e.Count > 1 {
			times = fmt.Sprintf(" (%d times)", e.Count)
		}
		lines = append(lines, fmt.Sprintf("event %s %s %s%s: %s", e.when().UTC().Format(time.RFC3339), e.Type, e.Reason, times, e.Message))
	}
	return lines
}

// runnerCheckJob is a Job of the scale set's own pod template whose runner asks the pod's Docker daemon in place of
// the runner program, which needs a registration GitHub gives.
func runnerCheckJob(name string, label runLabel, template map[string]any) (map[string]any, error) {
	data, err := json.Marshal(template)
	if err != nil {
		return nil, err
	}
	var own map[string]any
	if err := json.Unmarshal(data, &own); err != nil {
		return nil, err
	}
	spec, _ := own["spec"].(map[string]any)
	containers, _ := spec["containers"].([]any)
	i := slices.IndexFunc(containers, func(c any) bool {
		fields, _ := c.(map[string]any)
		return fields["name"] == runnerContainer
	})
	if i < 0 {
		return nil, fmt.Errorf("the scale set's pod template has no container %s", runnerContainer)
	}
	containers[i].(map[string]any)["command"] = []string{"docker", "info"}
	return map[string]any{"apiVersion": "batch/v1", "kind": "Job",
		"metadata": map[string]any{"name": name, "labels": map[string]string{loopLabel: string(label)}},
		"spec":     map[string]any{"backoffLimit": 0, "template": own}}, nil
}

// judgeJobPod returns how long each step of the pod's start took, to the second Kubernetes records, with an error
// naming each container that did not end well.
func judgeJobPod(pod jobPod) ([]string, error) {
	lines := []string{"job pod " + pod.Metadata.Name + " on " + pod.Spec.NodeName}
	var problems []string
	if pod.Spec.NodeName == "" {
		answer := "the scheduler gave no answer"
		for _, c := range pod.Status.Conditions {
			if c.Type == "PodScheduled" && c.Status != "True" {
				answer = c.Reason + ": " + c.Message
			}
		}
		return lines, errors.New("no server took the pod: " + answer)
	}
	ended := map[string]containerStatus{}
	for _, s := range slices.Concat(pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses) {
		ended[s.Name] = s
	}
	runnerStarted, runnerRan := ended[runnerContainer].startedAt()
	// held is set once an earlier step explains why the runner never ran, so the runner's own wait adds nothing.
	held := false
	for _, c := range pod.Spec.InitContainers {
		status := ended[c.Name]
		if c.Name == dockerContainer {
			period := 0
			if c.StartupProbe != nil {
				period = c.StartupProbe.PeriodSeconds
			}
			daemonStarted, daemonRan := status.startedAt()
			switch {
			case !daemonRan:
				problems, held = append(problems, c.Name+" never started"+status.waitingFor()), true
			case runnerRan:
				// The runner starts only once the Docker daemon's startup probe passes, so its start marks the daemon ready.
				lines = append(lines, fmt.Sprintf("%s: CPU limit %s, probed every %ds, ready and the runner started %s after it started",
					c.Name, c.Resources.Limits.CPU, period, runnerStarted.Sub(daemonStarted)))
			case status.Started != nil && *status.Started:
				lines = append(lines, fmt.Sprintf("%s: CPU limit %s, probed every %ds, ready", c.Name, c.Resources.Limits.CPU, period))
			default:
				problems, held = append(problems, c.Name+" never became ready, so the runner never ran"), true
			}
			continue
		}
		state := status.State.Terminated
		if state == nil {
			problems, held = append(problems, c.Name+" never ended"+status.waitingFor()), true
			continue
		}
		lines = append(lines, fmt.Sprintf("%s: CPU limit %s, took %s, exit %d", c.Name, c.Resources.Limits.CPU,
			state.FinishedAt.Sub(state.StartedAt), state.ExitCode))
		if state.ExitCode != 0 {
			problems = append(problems, fmt.Sprintf("%s exited %d: %s", c.Name, state.ExitCode, state.Reason))
		}
	}
	if !runnerRan && !held {
		problems = append(problems, runnerContainer+" never started"+ended[runnerContainer].waitingFor())
	}
	if runner := ended[runnerContainer].State.Terminated; runner != nil && runner.ExitCode != 0 {
		problems = append(problems, fmt.Sprintf("%s exited %d: %s", runnerContainer, runner.ExitCode, runner.Reason))
	}
	if len(problems) > 0 {
		return lines, errors.New(strings.Join(problems, "; "))
	}
	return lines, nil
}

// earlierRunnerChecks selects the check Jobs an earlier run on the cluster left, whose waiting pods would take the room
// of the new ones.
func earlierRunnerChecks(label runLabel) string {
	return "/apis/batch/v1/namespaces/" + components.RunnersNamespace + "/jobs?" + url.Values{
		"labelSelector": {loopLabel + "=" + string(label)}, "propagationPolicy": {"Background"}}.Encode()
}

// checkRunners starts job pods of the cluster's own scale set and judges each.
func checkRunners(ctx context.Context, in inputs, a *access) error {
	if err := a.do(ctx, http.MethodDelete, earlierRunnerChecks(in.label), nil, nil); err != nil {
		return fmt.Errorf("deleting the runner checks of an earlier run: %w", err)
	}
	var set struct {
		Spec struct {
			Template map[string]any `json:"template"`
		} `json:"spec"`
	}
	scaleSet := "/apis/actions.github.com/v1alpha1/namespaces/" + components.RunnersNamespace + "/autoscalingrunnersets/" + string(in.label)
	if err := a.get(ctx, scaleSet, &set); err != nil {
		return fmt.Errorf("reading the runner scale set: %w", err)
	}
	var failed error
	for n := range runnerCheckPods {
		name := string(in.label) + "-check-" + strconv.FormatInt(time.Now().Unix(), 36) + "-" + strconv.Itoa(n)
		job, err := runnerCheckJob(name, in.label, set.Spec.Template)
		if err != nil {
			return err
		}
		if err := a.do(ctx, http.MethodPost, "/apis/batch/v1/namespaces/"+components.RunnersNamespace+"/jobs", job, nil); err != nil {
			return fmt.Errorf("starting the runner check: %w", err)
		}
		say("started the runner check as the Job %s", name)
		watched := a.watchJob(ctx, components.RunnersNamespace, name, runnerCheckWait)
		var pods struct {
			Items []jobPod `json:"items"`
		}
		path := "/api/v1/namespaces/" + components.RunnersNamespace + "/pods?labelSelector=job-name%3D" + name
		if err := a.get(ctx, path, &pods); err != nil {
			return errors.Join(watched, fmt.Errorf("finding the pod of %s: %w", name, err))
		}
		if len(pods.Items) != 1 {
			return errors.Join(watched, fmt.Errorf("finding the pod of %s: %d found", name, len(pods.Items)))
		}
		lines, judged := judgeJobPod(pods.Items[0])
		if judged != nil {
			lines = append(lines, judged.Error())
			var events podEvents
			if err := a.get(ctx, podEventsPath(pods.Items[0].Metadata.Name), &events); err != nil {
				lines = append(lines, "reading the pod's events: "+err.Error())
			}
			lines = append(lines, podEventLines(events)...)
		}
		for _, line := range lines {
			say("%s", line)
		}
		failed = errors.Join(failed, watched, judged)
	}
	return failed
}
