// Each object of a cluster is judged by what it serves, and a reason says why.
package watcher_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/mitstack-eu/talos-cluster-kit/cmd/state-watcher/watcher"
)

const (
	digestA = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	digestB = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	// logLine stands for text a program printed, which Kubernetes and Argo CD copy into messages of their own.
	logLine = "panic: login with s3cr3t-marker refused"
)

var (
	cluster = watcher.Cluster{Subscription: "sub_cluster", Resource: "example.cluster", ArgoCDNamespace: "argocd", Applications: []string{"cluster", "component-*"}}
	noon    = time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)
	yes     = true
)

// meta names an object of subscription sub_app that belongs to resource, and one of no resource carries no label.
func meta(name, resource string) metav1.ObjectMeta {
	m := metav1.ObjectMeta{Name: name, Namespace: "app-shop", Generation: 1}
	if resource != "" {
		m.Labels = map[string]string{"mitstack.dev/subscription": "sub_app", "mitstack.dev/resource": resource}
	}
	return m
}

func ownedBy(m metav1.ObjectMeta, kind, name string) metav1.ObjectMeta {
	m.OwnerReferences = []metav1.OwnerReference{{Kind: kind, Name: name, Controller: &yes}}
	return m
}

func template(digest string) corev1.PodTemplateSpec {
	return corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "registry.example.com/shop@" + digest}}}}
}

// deployment is a rolled out Deployment of which ready of want pods are ready.
func deployment(name string, ready, want int32) *appsv1.Deployment {
	return &appsv1.Deployment{ObjectMeta: meta(name, "web"), Spec: appsv1.DeploymentSpec{Replicas: &want, Template: template(digestA)},
		Status: appsv1.DeploymentStatus{ObservedGeneration: 1, Replicas: want, UpdatedReplicas: want, ReadyReplicas: ready, AvailableReplicas: ready,
			Conditions: []appsv1.DeploymentCondition{{Type: appsv1.DeploymentProgressing, Status: corev1.ConditionTrue, Reason: "NewReplicaSetAvailable"}}}}
}

func progressing(d *appsv1.Deployment, status corev1.ConditionStatus, reason string) *appsv1.Deployment {
	d.Status.Conditions[0].Status, d.Status.Conditions[0].Reason = status, reason
	return d
}

func refused(d *appsv1.Deployment, message string) *appsv1.Deployment {
	d.Status.Conditions = append(d.Status.Conditions, appsv1.DeploymentCondition{Type: appsv1.DeploymentReplicaFailure, Status: corev1.ConditionTrue, Reason: "FailedCreate", Message: message})
	return d
}

// podOf is a pod of the Deployment web whose app container is in state and was last in the state before.
func podOf(name string, ready bool, state, before corev1.ContainerState) *corev1.Pod {
	m := ownedBy(meta(name, "web"), "ReplicaSet", "web-5d4f8c7b9")
	m.Labels["pod-template-hash"] = "5d4f8c7b9"
	return podWith(m, ready, state, before)
}

func podWith(m metav1.ObjectMeta, ready bool, state, before corev1.ContainerState) *corev1.Pod {
	status := corev1.ConditionFalse
	if ready {
		status = corev1.ConditionTrue
	}
	return &corev1.Pod{ObjectMeta: m, Spec: corev1.PodSpec{NodeName: "node-a"}, Status: corev1.PodStatus{Phase: corev1.PodRunning, Message: logLine,
		Conditions:        []corev1.PodCondition{{Type: corev1.PodReady, Status: status, Message: logLine}},
		ContainerStatuses: []corev1.ContainerStatus{{Name: "app", Ready: ready, State: state, LastTerminationState: before}}}}
}

func running() corev1.ContainerState {
	return corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}
}

func waiting(reason string) corev1.ContainerState {
	return corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason, Message: logLine}}
}

func exited(code int32, reason string) corev1.ContainerState {
	return corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: code, Reason: reason, Message: logLine}}
}

func node(name string, status corev1.ConditionStatus, since time.Time) *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, CreationTimestamp: metav1.NewTime(noon)},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: status, LastTransitionTime: metav1.NewTime(since), Message: logLine}}}}
}

func threeNodes(third corev1.ConditionStatus) []*corev1.Node {
	later := noon.Add(time.Hour)
	return []*corev1.Node{node("node-a", corev1.ConditionTrue, later), node("node-b", corev1.ConditionTrue, later), node("node-c", third, later)}
}

// application is an Application of resource, or one the cluster's kit rendered when it has none.
func application(name, resource string, status map[string]any) *unstructured.Unstructured {
	metadata := map[string]any{"name": name, "namespace": "argocd"}
	if resource != "" {
		metadata["labels"] = map[string]any{"mitstack.dev/subscription": "sub_app", "mitstack.dev/resource": resource}
	}
	return &unstructured.Unstructured{Object: map[string]any{"apiVersion": "argoproj.io/v1alpha1", "kind": "Application", "metadata": metadata, "status": status}}
}

func health(status string) map[string]any {
	return map[string]any{"health": map[string]any{"status": status}}
}

func withCondition(kind, message string) map[string]any {
	status := health("Healthy")
	status["conditions"] = []any{map[string]any{"type": kind, "message": message}}
	return status
}

func cronJob(name string, m metav1.ObjectMeta) *batchv1.CronJob {
	m.Name = name
	return &batchv1.CronJob{ObjectMeta: m}
}

// finishedRun is a run of the CronJob owner, or a job of its own when owner is empty, that ended at noon and minutes with condition.
func finishedRun(name, owner string, minutes int, condition batchv1.JobConditionType, reason string) *batchv1.Job {
	m := meta(name, "backup")
	if owner != "" {
		m = ownedBy(m, "CronJob", owner)
	}
	at := metav1.NewTime(noon.Add(time.Duration(minutes) * time.Minute))
	m.CreationTimestamp = at
	return &batchv1.Job{ObjectMeta: m, Status: batchv1.JobStatus{Conditions: []batchv1.JobCondition{
		{Type: condition, Status: corev1.ConditionTrue, Reason: reason, Message: logLine, LastTransitionTime: at}}}}
}

// said is the message about resource of sub_app, or about the cluster itself when resource is the cluster's.
func said(t *testing.T, objects watcher.Objects, resource string) contract.StateMessage {
	t.Helper()
	subscription := "sub_app"
	if resource == cluster.Resource {
		subscription = cluster.Subscription
	}
	var found []contract.StateMessage
	for _, message := range cluster.States(objects) {
		if message.Subscription == subscription && message.Resource == resource {
			found = append(found, message)
		}
	}
	require.Len(t, found, 1, "the messages about %s", resource)
	return found[0]
}

func TestStates_JudgesAnAppByWhatItServes(t *testing.T) {
	crashed := podOf("web-1", false, waiting("CrashLoopBackOff"), exited(1, "Error"))
	good := podOf("web-2", true, running(), corev1.ContainerState{})
	unschedulable := podOf("web-3", false, corev1.ContainerState{}, corev1.ContainerState{})
	unschedulable.Status.ContainerStatuses = nil
	unschedulable.Status.Conditions = append(unschedulable.Status.Conditions, corev1.PodCondition{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: "Unschedulable"})
	none, stale := deployment("web", 0, 0), deployment("web", 3, 3)
	stale.Generation = 2
	stateful := &appsv1.StatefulSet{ObjectMeta: meta("db", "web"), Spec: appsv1.StatefulSetSpec{Template: template(digestA)},
		Status: appsv1.StatefulSetStatus{ObservedGeneration: 1, CurrentRevision: "db-1", UpdateRevision: "db-1"}}
	rollingStateful := stateful.DeepCopy()
	rollingStateful.Status.UpdateRevision = "db-2"
	agents := &appsv1.DaemonSet{ObjectMeta: meta("agent", "web"), Spec: appsv1.DaemonSetSpec{Template: template(digestA)},
		Status: appsv1.DaemonSetStatus{ObservedGeneration: 1, DesiredNumberScheduled: 3, UpdatedNumberScheduled: 3, NumberReady: 2, NumberAvailable: 2}}
	rollingAgents := agents.DeepCopy()
	rollingAgents.Status.UpdatedNumberScheduled = 1
	restarted := func(times int32) *corev1.Pod {
		pod := podWith(ownedBy(meta("db-0", "web"), "StatefulSet", "db"), false, running(), exited(2, "Error"))
		pod.Status.ContainerStatuses[0].RestartCount = times
		return pod
	}
	for name, tc := range map[string]struct {
		objects watcher.Objects
		state   contract.MessageState
		reason  string
	}{
		"every pod is ready": {watcher.Objects{Deployments: []*appsv1.Deployment{deployment("web", 3, 3)}}, contract.StateOK, ""},
		"no pod is ready, since its container crashes": {watcher.Objects{Deployments: []*appsv1.Deployment{deployment("web", 0, 1)}, Pods: []*corev1.Pod{crashed}},
			contract.StateDown, "No pod of web is ready: the app container exited with code 1"},
		"one pod of two restarted": {watcher.Objects{Deployments: []*appsv1.Deployment{deployment("web", 1, 2)},
			Pods: []*corev1.Pod{good, podOf("web-1", false, running(), exited(137, "OOMKilled"))}}, contract.StateDegraded, "Only 1 of 2 pods of web is ready: the app container ran out of memory"},
		"its image cannot be pulled": {watcher.Objects{Deployments: []*appsv1.Deployment{deployment("web", 0, 1)}, Pods: []*corev1.Pod{podOf("web-1", false, waiting("ErrImagePull"), corev1.ContainerState{})}},
			contract.StateDown, "No pod of web is ready: the image of the app container cannot be pulled"},
		"its readiness check fails": {watcher.Objects{Deployments: []*appsv1.Deployment{deployment("web", 0, 1)}, Pods: []*corev1.Pod{podOf("web-1", false, running(), corev1.ContainerState{})}},
			contract.StateDown, "No pod of web is ready: the app container does not pass its readiness check"},
		"no node has room": {watcher.Objects{Deployments: []*appsv1.Deployment{deployment("web", 0, 1)}, Pods: []*corev1.Pod{unschedulable}},
			contract.StateDown, "No pod of web is ready: no node has room for a pod"},
		"its node is lost": {watcher.Objects{Deployments: []*appsv1.Deployment{deployment("web", 0, 1)}, Pods: []*corev1.Pod{podOf("web-1", false, running(), corev1.ContainerState{})},
			Nodes: []*corev1.Node{node("node-a", corev1.ConditionUnknown, noon.Add(time.Hour))}}, contract.StateDown, "No pod of web is ready: its node is not ready"},
		"it is set to run nothing":                    {watcher.Objects{Deployments: []*appsv1.Deployment{none}}, contract.StateDown, "web is set to run no pod"},
		"a new version is rolling out":                {watcher.Objects{Deployments: []*appsv1.Deployment{progressing(deployment("web", 2, 3), corev1.ConditionTrue, "ReplicaSetUpdated")}}, contract.StateChanging, "A new version of web is rolling out"},
		"a new version has not been taken up yet":     {watcher.Objects{Deployments: []*appsv1.Deployment{stale}}, contract.StateChanging, "A new version of web is rolling out"},
		"a new version failed and the old one serves": {watcher.Objects{Deployments: []*appsv1.Deployment{progressing(deployment("web", 2, 2), corev1.ConditionFalse, "ProgressDeadlineExceeded")}, Pods: []*corev1.Pod{good, crashed}}, contract.StateDegraded, "The new version of web did not become ready in time: the app container exited with code 1"},
		"a StatefulSet lost its pod":                  {watcher.Objects{StatefulSets: []*appsv1.StatefulSet{stateful}, Pods: []*corev1.Pod{podWith(ownedBy(meta("db-0", "web"), "StatefulSet", "db"), false, exited(2, "Error"), corev1.ContainerState{})}}, contract.StateDown, "No pod of db is ready: the app container exited with code 2"},
		"a StatefulSet is rolling out":                {watcher.Objects{StatefulSets: []*appsv1.StatefulSet{rollingStateful}}, contract.StateChanging, "A new version of db is rolling out"},
		"a StatefulSet's new version crashes": {watcher.Objects{StatefulSets: []*appsv1.StatefulSet{rollingStateful}, Pods: []*corev1.Pod{podWith(ownedBy(meta("db-0", "web"), "StatefulSet", "db"), false, waiting("CrashLoopBackOff"), exited(2, "Error"))}},
			contract.StateDown, "No pod of db is ready: the app container exited with code 2"},
		"a StatefulSet's new version is starting": {watcher.Objects{StatefulSets: []*appsv1.StatefulSet{rollingStateful}, Pods: []*corev1.Pod{podWith(ownedBy(meta("db-0", "web"), "StatefulSet", "db"), false, running(), corev1.ContainerState{})}},
			contract.StateChanging, "A new version of db is rolling out"},
		"a StatefulSet's new version restarted once": {watcher.Objects{StatefulSets: []*appsv1.StatefulSet{rollingStateful}, Pods: []*corev1.Pod{restarted(1)}},
			contract.StateChanging, "A new version of db is rolling out"},
		"a StatefulSet's new version restarts on": {watcher.Objects{StatefulSets: []*appsv1.StatefulSet{rollingStateful}, Pods: []*corev1.Pod{restarted(2)}},
			contract.StateDown, "No pod of db is ready: the app container exited with code 2"},
		"a DaemonSet's new version has no image": {watcher.Objects{DaemonSets: []*appsv1.DaemonSet{rollingAgents}, Pods: []*corev1.Pod{podWith(ownedBy(meta("agent-x", "web"), "DaemonSet", "agent"), false, waiting("ImagePullBackOff"), corev1.ContainerState{})}},
			contract.StateDegraded, "Only 2 of 3 pods of agent are ready: the image of the app container cannot be pulled"},
		"a DaemonSet misses a pod": {watcher.Objects{DaemonSets: []*appsv1.DaemonSet{agents}}, contract.StateDegraded, "Only 2 of 3 pods of agent are ready"},
		"the worst of two workloads counts": {watcher.Objects{Deployments: []*appsv1.Deployment{deployment("web", 0, 1), deployment("api", 1, 1)}},
			contract.StateDown, "No pod of web is ready"},
	} {
		t.Run(name, func(t *testing.T) {
			got := said(t, tc.objects, "web")

			assert.Equal(t, tc.state, got.State)
			assert.Equal(t, tc.reason, got.Reason)
			assert.Equal(t, digestA, got.JudgedAgainst, "the image the state was judged against")
		})
	}
}

func TestStates_NamesTheImageOfTheWorkloadThatDecides(t *testing.T) {
	web := deployment("web", 0, 1)
	web.Spec.Template = template(digestB)

	got := said(t, watcher.Objects{Deployments: []*appsv1.Deployment{deployment("api", 1, 1), web}}, "web")

	assert.Equal(t, contract.StateDown, got.State)
	assert.Equal(t, digestB, got.JudgedAgainst)
}

// An operator's database pods have no controller the watcher follows, so they are judged on their own.
func TestStates_JudgesPodsWithNoWorkloadOfTheirOwnTogether(t *testing.T) {
	pod := func(name string, ready bool) *corev1.Pod {
		return podWith(ownedBy(meta(name, "database"), "Cluster", "shop-db"), ready, running(), corev1.ContainerState{})
	}
	evicted := pod("db-1", false)
	evicted.Status.Phase, evicted.Status.ContainerStatuses = corev1.PodFailed, nil
	leaving := func(kind, node string) *corev1.Pod {
		stopping := podWith(ownedBy(meta("db-1", "database"), kind, "shop-db"), false, running(), corev1.ContainerState{})
		stopping.DeletionTimestamp, stopping.Spec.NodeName = &metav1.Time{Time: noon}, node
		return stopping
	}
	nodes := threeNodes(corev1.ConditionUnknown)
	for name, tc := range map[string]struct {
		pods   []*corev1.Pod
		state  contract.MessageState
		reason string
	}{
		"both are ready":                    {[]*corev1.Pod{pod("db-1", true), pod("db-2", true)}, contract.StateOK, ""},
		"one is ready":                      {[]*corev1.Pod{pod("db-1", true), pod("db-2", false)}, contract.StateDegraded, "Only 1 of 2 pods is ready: the app container does not pass its readiness check"},
		"neither is":                        {[]*corev1.Pod{pod("db-1", false), pod("db-2", false)}, contract.StateDown, "None of the 2 pods is ready: the app container does not pass its readiness check"},
		"the only one is":                   {[]*corev1.Pod{pod("db-1", false)}, contract.StateDown, "Its pod is not ready: the app container does not pass its readiness check"},
		"the only one hangs on a lost node": {[]*corev1.Pod{leaving("Cluster", "node-c")}, contract.StateDown, "Its pod is not ready: its node is not ready"},
		"one hangs on a lost node":          {[]*corev1.Pod{leaving("Cluster", "node-c"), pod("db-2", true)}, contract.StateDegraded, "Only 1 of 2 pods is ready: its node is not ready"},
		"one hangs there and is replaced":   {[]*corev1.Pod{leaving("ReplicaSet", "node-c"), pod("db-2", true)}, contract.StateOK, ""},
		"one is stopping":                   {[]*corev1.Pod{leaving("Cluster", "node-a"), pod("db-2", true)}, contract.StateOK, ""},
		"an evicted one is replaced":        {[]*corev1.Pod{evicted, pod("db-2", true)}, contract.StateOK, ""},
		"the only one is evicted":           {[]*corev1.Pod{evicted}, contract.StateDown, "Its pod is not ready"},
	} {
		t.Run(name, func(t *testing.T) {
			got := said(t, watcher.Objects{Pods: tc.pods, Nodes: nodes}, "database")

			assert.Equal(t, tc.state, got.State)
			assert.Equal(t, tc.reason, got.Reason)
		})
	}
}

func TestStates_NamesTheAdmissionRuleThatRefusesAnAppsPodsAndNothingElseOfTheRefusal(t *testing.T) {
	for name, tc := range map[string]struct{ message, reason string }{
		"an admission policy": {`pods "web-5d4f8c7b9-" is forbidden: ValidatingAdmissionPolicy 'mitstack-own-images' with binding 'own' denied request: ` + logLine,
			"the admission rule mitstack-own-images refuses it"},
		"the pod security level": {`pods "web-5d4f8c7b9-x2x4q" is forbidden: violates PodSecurity "restricted:latest": ` + logLine, "the admission rule PodSecurity restricted:latest refuses it"},
		"a Kyverno policy": {"admission webhook \"validate.kyverno.svc-fail\" denied the request: \n\nresource Pod/app-shop/web-5d4f8c7b9-x2x4q was blocked due to the following policies \n\nmitstack-verify-images:\n  check: '" + logLine + "'\n",
			"the admission rule mitstack-verify-images refuses it"},
		"another webhook": {`admission webhook "deny.example.com" denied the request: ` + logLine, "the admission rule deny.example.com refuses it"},
		"a full quota":    {`pods "web-5d4f8c7b9-x2x4q" is forbidden: exceeded quota: app, requested: pods=1, used: pods=9, limited: pods=9`, "the resource quota app leaves no room for it"},
		"anything else":   {logLine, "the API server refuses it"},
	} {
		t.Run(name, func(t *testing.T) {
			stopped := said(t, watcher.Objects{Deployments: []*appsv1.Deployment{refused(deployment("web", 0, 1), tc.message)}}, "web")
			serving := said(t, watcher.Objects{Deployments: []*appsv1.Deployment{refused(progressing(deployment("web", 1, 2), corev1.ConditionTrue, "ReplicaSetUpdated"), tc.message)}}, "web")

			assert.Equal(t, []string{"down", "No pod of web is ready: a new pod cannot start, since " + tc.reason}, []string{string(stopped.State), stopped.Reason})
			assert.Equal(t, []string{"degraded", "Only 1 of 2 pods of web is ready: a new pod cannot start, since " + tc.reason}, []string{string(serving.State), serving.Reason})
		})
	}
}

func TestStates_JudgesAnArgoCDApplicationByItsHealthAndSaysItsOwnConditionsMessage(t *testing.T) {
	token := "ghs_" + strings.Repeat("Ab3", 12)
	missing := health("Missing")
	missing["operationState"] = map[string]any{"phase": "Running"}
	failed := health("Healthy")
	failed["operationState"] = map[string]any{"phase": "Failed", "message": logLine}
	degraded := health("Degraded")
	degraded["resources"] = []any{map[string]any{"kind": "Deployment", "name": "web", "health": map[string]any{"status": "Degraded", "message": logLine}}}
	// The kit has Argo CD read a database that needs a person, or was put to sleep, as Suspended.
	suspended := health("Suspended")
	suspended["resources"] = []any{map[string]any{"kind": "Cluster", "name": "orders", "health": map[string]any{"status": "Suspended", "message": logLine}}}
	for name, tc := range map[string]struct {
		status map[string]any
		state  contract.MessageState
		reason string
	}{
		"healthy":                {health("Healthy"), contract.StateOK, ""},
		"stopped by a part":      {suspended, contract.StateDegraded, "The Argo CD application shop is Suspended: Cluster orders is Suspended"},
		"progressing":            {health("Progressing"), contract.StateChanging, "The Argo CD application shop is rolling out"},
		"syncing the first time": {missing, contract.StateChanging, "The Argo CD application shop is rolling out"},
		"missing":                {health("Missing"), contract.StateDegraded, "The Argo CD application shop is Missing"},
		"degraded":               {health("Degraded"), contract.StateDegraded, "The Argo CD application shop is Degraded"},
		"degraded by a part":     {degraded, contract.StateDegraded, "The Argo CD application shop is Degraded: Deployment web is Degraded"},
		"its last sync failed":   {failed, contract.StateDegraded, "The last sync of the Argo CD application shop failed"},
		"its repository cannot be read": {withCondition("ComparisonError", "Failed to load target state: authentication required: Repository not found."),
			contract.StateDegraded, "The Argo CD application shop reports: Failed to load target state: authentication required: Repository not found."},
		"a command's output": {withCondition("ComparisonError", "failed to generate manifest: `helm template . --set key=s3cr3t-marker` failed exit status 1: Error: "+logLine),
			contract.StateDegraded, "The Argo CD application shop reports: failed to generate manifest: a command failed exit status 1"},
		"credentials in its text": {withCondition("SyncError", "https://bot:s3cr3t-marker@git.example.com/shop?key=s3cr3t-marker refused password=s3cr3t-marker and "+token+" (retried 4 times).\n"+logLine),
			contract.StateDegraded, "The Argo CD application shop reports: https://git.example.com/shop refused password=(hidden) and (hidden)"},
		"a credential given as a flag": {withCondition("ComparisonError", "plugin failed: login --username bot --password s3cr3t-marker -p 's3cr3t-marker x' refused"),
			contract.StateDegraded, "The Argo CD application shop reports: plugin failed: login --username (hidden) --password (hidden) -p (hidden) refused"},
		"a warning alone": {withCondition("OrphanedResourceWarning", "3 orphaned resources"), contract.StateOK, ""},
	} {
		t.Run(name, func(t *testing.T) {
			got := said(t, watcher.Objects{Applications: []*unstructured.Unstructured{application("shop", "web", tc.status)}}, "web")

			assert.Equal(t, tc.state, got.State)
			assert.Equal(t, tc.reason, got.Reason)
		})
	}
}

func TestStates_AScheduledJobIsDegradedOnceItsLastFinishedRunFailed(t *testing.T) {
	jobs := []*batchv1.CronJob{cronJob("nightly", meta("", "backup"))}
	ok, failed := finishedRun("nightly-1", "nightly", 1, batchv1.JobComplete, "CompletionsReached"), finishedRun("nightly-2", "nightly", 2, batchv1.JobFailed, "BackoffLimitExceeded")
	begun := &batchv1.Job{ObjectMeta: ownedBy(meta("nightly-3", "backup"), "CronJob", "nightly")}
	recovered := finishedRun("nightly-4", "nightly", 4, batchv1.JobComplete, "CompletionsReached")
	alone := finishedRun("import", "", 5, batchv1.JobFailed, "DeadlineExceeded")
	for name, tc := range map[string]struct {
		objects watcher.Objects
		state   contract.MessageState
		reason  string
	}{
		"it never ran":           {watcher.Objects{CronJobs: jobs}, contract.StateOK, ""},
		"its last run succeeded": {watcher.Objects{CronJobs: jobs, Jobs: []*batchv1.Job{failed, recovered, ok}}, contract.StateOK, ""},
		"its last run failed":    {watcher.Objects{CronJobs: jobs, Jobs: []*batchv1.Job{failed, ok}}, contract.StateDegraded, "The last run of nightly failed (BackoffLimitExceeded)"},
		"the next run goes on":   {watcher.Objects{CronJobs: jobs, Jobs: []*batchv1.Job{ok, failed, begun}}, contract.StateDegraded, "The last run of nightly failed (BackoffLimitExceeded)"},
		"a job of no schedule":   {watcher.Objects{Jobs: []*batchv1.Job{alone}}, contract.StateDegraded, "The job import failed (DeadlineExceeded)"},
	} {
		t.Run(name, func(t *testing.T) {
			got := said(t, tc.objects, "backup")

			assert.Equal(t, tc.state, got.State)
			assert.Equal(t, tc.reason, got.Reason)
		})
	}
}

func TestStates_JudgesTheClusterByEachConditionOfItsNodesPoolsAndOwnPartsItCanSee(t *testing.T) {
	later := noon.Add(time.Hour)
	twoWithOne := func(condition corev1.NodeConditionType) watcher.Objects {
		unwell := node("node-c", corev1.ConditionTrue, later)
		unwell.Status.Conditions = append(unwell.Status.Conditions, corev1.NodeCondition{Type: condition, Status: corev1.ConditionTrue})
		return watcher.Objects{Nodes: []*corev1.Node{node("node-a", corev1.ConditionTrue, later), unwell}}
	}
	leaving := node("pool-2", corev1.ConditionUnknown, later)
	leaving.Spec.Taints = []corev1.Taint{{Key: "ToBeDeletedByClusterAutoscaler"}}
	labeller := meta("", "")
	labeller.Labels = map[string]string{"mitstack.dev/subscription": cluster.Subscription, "mitstack.dev/resource": cluster.Resource}
	report := func(status batchv1.JobStatus) *batchv1.Job {
		asked := *labeller.DeepCopy()
		asked.Name, asked.Annotations = "node-report-asked", map[string]string{"argocd.argoproj.io/ignore-healthcheck": "true"}
		return &batchv1.Job{ObjectMeta: asked, Status: status}
	}
	runner := func(phase, reason string) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{"name": "runner-x2x4q", "namespace": "mitstack-runners"},
			"status": map[string]any{"phase": phase, "reason": reason, "message": logLine}}}
	}
	registry := deployment("harbor-core", 0, 3)
	registry.Labels = labeller.Labels
	updated := registry.DeepCopy()
	updated.Generation++
	for name, tc := range map[string]struct {
		objects watcher.Objects
		state   contract.MessageState
		reason  string
	}{
		"all is well":          {watcher.Objects{Nodes: threeNodes(corev1.ConditionTrue)}, contract.StateOK, ""},
		"a disk is full":       {twoWithOne(corev1.NodeDiskPressure), contract.StateDegraded, "1 of 2 nodes is short of disk space: node-c"},
		"memory runs out":      {twoWithOne(corev1.NodeMemoryPressure), contract.StateDegraded, "1 of 2 nodes is short of memory: node-c"},
		"process ids run out":  {twoWithOne(corev1.NodePIDPressure), contract.StateDegraded, "1 of 2 nodes is short of process ids: node-c"},
		"a network is missing": {twoWithOne(corev1.NodeNetworkUnavailable), contract.StateDegraded, "1 of 2 nodes is without a network: node-c"},
		"no node is ready":     {watcher.Objects{Nodes: []*corev1.Node{node("node-a", corev1.ConditionUnknown, later), node("node-b", corev1.ConditionFalse, later)}}, contract.StateDown, "None of the 2 nodes is ready"},
		"a pool's node joins":  {watcher.Objects{Nodes: append(threeNodes(corev1.ConditionTrue), node("pool-1", corev1.ConditionFalse, noon))}, contract.StateOK, ""},
		"a pool's node leaves": {watcher.Objects{Nodes: append(threeNodes(corev1.ConditionTrue), leaving)}, contract.StateOK, ""},
		"a job whose health is to be ignored waits or fails": {watcher.Objects{Nodes: threeNodes(corev1.ConditionTrue),
			Jobs: []*batchv1.Job{report(batchv1.JobStatus{}), report(finishedRun("", "", 1, batchv1.JobFailed, "BackoffLimitExceeded").Status)}}, contract.StateOK, ""},
		"a part of its own has no ready pod":           {watcher.Objects{Nodes: threeNodes(corev1.ConditionTrue), Deployments: []*appsv1.Deployment{registry}}, contract.StateDegraded, "No pod of harbor-core is ready"},
		"a part of its own rolls out":                  {watcher.Objects{Nodes: threeNodes(corev1.ConditionTrue), Deployments: []*appsv1.Deployment{updated}}, contract.StateOK, ""},
		"a part of its own is degraded":                {watcher.Objects{Applications: []*unstructured.Unstructured{application("component-runner-caches", "", health("Degraded"))}}, contract.StateDegraded, "The Argo CD application component-runner-caches is Degraded"},
		"a part of its own starts on a new node":       {watcher.Objects{Applications: []*unstructured.Unstructured{application("component-cilium", "", health("Progressing"))}}, contract.StateOK, ""},
		"an application of neither the kit nor an app": {watcher.Objects{Applications: []*unstructured.Unstructured{application("other", "", health("Degraded"))}}, contract.StateOK, ""},
		"a runner could not start":                     {watcher.Objects{Runners: []*unstructured.Unstructured{runner("Failed", "TooManyPodFailures"), runner("Failed", "TooManyPodFailures"), runner("Running", "")}}, contract.StateDegraded, "A runner could not start (TooManyPodFailures)"},
		"a runner's reason is no word":                 {watcher.Objects{Runners: []*unstructured.Unstructured{runner("Failed", logLine)}}, contract.StateDegraded, "A runner could not start"},
		"two things at once": {watcher.Objects{Nodes: threeNodes(corev1.ConditionUnknown), Runners: []*unstructured.Unstructured{runner("Failed", "TooManyPodFailures")}},
			contract.StateDegraded, "1 of 3 nodes is not ready: node-c; A runner could not start (TooManyPodFailures)"},
	} {
		t.Run(name, func(t *testing.T) {
			got := said(t, tc.objects, cluster.Resource)

			assert.Equal(t, tc.state, got.State)
			assert.Equal(t, tc.reason, got.Reason)
		})
	}
}

func TestStates_LeavesOutAnObjectThatNamesNoResourceOrNoSubscription(t *testing.T) {
	half := deployment("half", 0, 1)
	delete(half.Labels, "mitstack.dev/subscription")
	unlabelled := deployment("unlabelled", 0, 1)
	unlabelled.Labels = nil

	got := cluster.States(watcher.Objects{Deployments: []*appsv1.Deployment{half, unlabelled}})

	assert.Equal(t, []contract.StateMessage{{Subscription: "sub_cluster", Resource: "example.cluster", State: contract.StateOK}}, got)
}

func TestStates_NoReasonHoldsTextAProgramPrinted(t *testing.T) {
	var objects watcher.Objects
	states := []corev1.ContainerState{waiting("CrashLoopBackOff"), waiting("CreateContainerConfigError"), waiting(logLine), exited(1, logLine), running()}
	for i, state := range states {
		pod := podWith(meta(fmt.Sprintf("pod-%d", i), fmt.Sprintf("resource-%d", i)), false, state, corev1.ContainerState{})
		pod.Status.Reason = logLine
		objects.Pods = append(objects.Pods, pod)
	}
	objects.Nodes = threeNodes(corev1.ConditionFalse)
	objects.Jobs = []*batchv1.Job{finishedRun("import", "", 1, batchv1.JobFailed, logLine)}

	got := cluster.States(objects)

	require.Len(t, got, len(states)+2, "one state for each pod, the job and the cluster")
	for _, message := range got {
		assert.NotEmpty(t, message.Reason, "the reason of %s", message.Resource)
		assert.NotContains(t, message.Reason, "s3cr3t-marker", "the reason of %s", message.Resource)
	}
}
