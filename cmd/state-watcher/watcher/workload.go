package watcher

import (
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/mitstack-eu/block-kit/contract"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// controller names the workload that runs a pod.
type controller struct{ kind, namespace, name string }

// workload is what a Deployment, a StatefulSet and a DaemonSet have in common.
type workload struct {
	controller
	labels      map[string]string
	template    corev1.PodTemplateSpec
	ready, want int32
	// rolling is whether a new version is on its way, and late whether one did not become ready in time.
	rolling, late bool
	// progress changes as a rollout moves on, and is not kept for a Deployment.
	progress string
	// refusal is why the API server takes no new pod of it.
	refusal string
}

func (w workload) verdict(faults map[string]int, p *patience) verdict {
	fault := firstByRank(faults)
	// Kubernetes sets only a Deployment a deadline, so any other rollout that cannot go on would do so for ever.
	if w.rolling && w.kind != "Deployment" {
		late := p.lost(fmt.Sprint(w.controller), w.progress, patient)
		// Waiting does not make such a pod ready, so its fault is told at once.
		cannotStart := w.ready < w.want && fault != "" && faults[fault] < rankFirstExit
		w.rolling, w.late = !late && !cannotStart, late && !cannotStart
	}
	state, reason := w.judge(fault)
	return verdict{state: state, reason: reason, digest: digestOf(w.template.Spec)}
}

func (w workload) judge(fault string) (contract.MessageState, string) {
	if w.refusal != "" {
		fault = "a new pod cannot start, since " + w.refusal
	}
	switch {
	case w.want == 0 && w.kind == "DaemonSet":
		return contract.StateOK, ""
	case w.want == 0:
		return contract.StateDown, w.name + " is set to run no pod"
	case w.rolling && w.refusal == "":
		return contract.StateChanging, "A new version of " + w.name + " is rolling out"
	case w.late && w.refusal == "" && w.ready > 0:
		return contract.StateDegraded, "The new version of " + w.name + " did not become ready in time" + because(fault)
	case w.late && w.refusal == "":
		return contract.StateDown, "The new version of " + w.name + " did not become ready in time" + because(fault)
	case w.ready == 0:
		return contract.StateDown, "No pod of " + w.name + " is ready" + because(fault)
	case w.ready < w.want:
		return contract.StateDegraded, "Only " + share(int(w.ready), int(w.want), "pods of "+w.name) + " ready" + because(fault)
	case w.refusal != "":
		return contract.StateDegraded, w.name + " serves, but " + fault
	}
	return contract.StateOK, ""
}

func because(fault string) string {
	if fault == "" {
		return ""
	}
	return ": " + fault
}

func ofDeployment(d *appsv1.Deployment) workload {
	w := workload{controller: controller{"Deployment", d.Namespace, d.Name}, labels: d.Labels, template: d.Spec.Template,
		ready: d.Status.ReadyReplicas, want: wanted(d.Spec.Replicas), rolling: d.Status.ObservedGeneration < d.Generation}
	for _, condition := range d.Status.Conditions {
		switch {
		case condition.Type == appsv1.DeploymentProgressing && condition.Status == corev1.ConditionTrue && condition.Reason != "NewReplicaSetAvailable":
			w.rolling = true
		case condition.Type == appsv1.DeploymentProgressing && condition.Status == corev1.ConditionFalse:
			w.late = true
		case condition.Type == appsv1.DeploymentReplicaFailure && condition.Status == corev1.ConditionTrue:
			w.refusal = refusalOf(condition.Message)
		}
	}
	return w
}

func ofStatefulSet(s *appsv1.StatefulSet) workload {
	strategy := s.Spec.UpdateStrategy
	byItself := strategy.Type != appsv1.OnDeleteStatefulSetStrategyType && (strategy.RollingUpdate == nil || wantedOr(strategy.RollingUpdate.Partition, 0) == 0)
	return workload{controller: controller{"StatefulSet", s.Namespace, s.Name}, labels: s.Labels, template: s.Spec.Template,
		ready: s.Status.ReadyReplicas, want: wanted(s.Spec.Replicas), progress: fmt.Sprint(s.Generation, s.Status.UpdatedReplicas),
		rolling: s.Status.ObservedGeneration < s.Generation || byItself && s.Status.UpdateRevision != s.Status.CurrentRevision}
}

func ofDaemonSet(d *appsv1.DaemonSet) workload {
	byItself := d.Spec.UpdateStrategy.Type != appsv1.OnDeleteDaemonSetStrategyType
	return workload{controller: controller{"DaemonSet", d.Namespace, d.Name}, labels: d.Labels, template: d.Spec.Template,
		ready: d.Status.NumberReady, want: d.Status.DesiredNumberScheduled, progress: fmt.Sprint(d.Generation, d.Status.UpdatedNumberScheduled),
		rolling: d.Status.ObservedGeneration < d.Generation || byItself && d.Status.UpdatedNumberScheduled < d.Status.DesiredNumberScheduled}
}

func wanted(replicas *int32) int32 { return wantedOr(replicas, 1) }

func wantedOr(count *int32, otherwise int32) int32 {
	if count == nil {
		return otherwise
	}
	return *count
}

func digestOf(pod corev1.PodSpec) string {
	if len(pod.Containers) == 0 {
		return ""
	}
	_, digest, _ := strings.Cut(pod.Containers[0].Image, "@")
	return digest
}

func workloadsOf(seen Objects) []workload {
	var workloads []workload
	for _, d := range seen.Deployments {
		workloads = append(workloads, ofDeployment(d))
	}
	for _, s := range seen.StatefulSets {
		workloads = append(workloads, ofStatefulSet(s))
	}
	for _, d := range seen.DaemonSets {
		workloads = append(workloads, ofDaemonSet(d))
	}
	return workloads
}

// judgeWorkloads judges each workload with what is wrong with its pods, and the pods that no workload seen runs by themselves.
func judgeWorkloads(seen Objects, judge func(map[string]string, verdict)) {
	workloads := workloadsOf(seen)
	faults := map[controller]map[string]int{}
	for _, w := range workloads {
		faults[w.controller] = map[string]int{}
	}
	lost := lostNodes(seen.Nodes)
	alone := map[resource][]*corev1.Pod{}
	for _, pod := range seen.Pods {
		by := controllerOf(pod)
		ofWorkload, seenWorkload := faults[by]
		// A pod on a lost node hangs in its deletion, and only a ReplicaSet runs another one in its place meanwhile.
		missed := lost[pod.Spec.NodeName] && !seenWorkload && by.kind != "Deployment" && by.kind != "ReplicaSet"
		if pod.DeletionTimestamp != nil && !missed || pod.Status.Phase == corev1.PodSucceeded || by.kind == "Job" {
			continue
		}
		if !seenWorkload {
			alone[resourceOf(pod.Labels)] = append(alone[resourceOf(pod.Labels)], pod)
		} else if fault, rank := faultOf(pod, lost); fault != "" && pod.Status.Phase != corev1.PodFailed {
			ofWorkload[fault] = rank
		}
	}
	for _, w := range workloads {
		judge(w.labels, w.verdict(faults[w.controller], seen.patience))
	}
	for _, pods := range alone {
		judge(pods[0].Labels, judgePods(pods, lost))
	}
}

// controllerOf is the workload that runs pod, a Deployment being named by the ReplicaSet it makes.
func controllerOf(pod *corev1.Pod) controller {
	owner := metav1.GetControllerOf(pod)
	if owner == nil {
		return controller{}
	}
	if hash := pod.Labels["pod-template-hash"]; owner.Kind == "ReplicaSet" && hash != "" {
		return controller{"Deployment", pod.Namespace, strings.TrimSuffix(owner.Name, "-"+hash)}
	}
	return controller{owner.Kind, pod.Namespace, owner.Name}
}

func judgePods(pods []*corev1.Pod, lost map[string]bool) verdict {
	replaced := func(pod *corev1.Pod) bool {
		return pod.Status.Phase == corev1.PodFailed && metav1.GetControllerOf(pod) != nil
	}
	if left := slices.DeleteFunc(slices.Clone(pods), replaced); len(left) > 0 {
		pods = left
	}
	ready, faults := 0, map[string]int{}
	for _, pod := range pods {
		if podReady(pod) {
			ready++
		} else if fault, rank := faultOf(pod, lost); fault != "" {
			faults[fault] = rank
		}
	}
	v := verdict{state: contract.StateDown, digest: digestOf(pods[0].Spec)}
	switch {
	case ready == len(pods):
		v.state = contract.StateOK
		return v
	case ready > 0:
		v.state, v.reason = contract.StateDegraded, "Only "+share(ready, len(pods), "pods")+" ready"
	case len(pods) == 1:
		v.reason = "Its pod is not ready"
	default:
		v.reason = fmt.Sprintf("None of the %d pods is ready", len(pods))
	}
	v.reason += because(firstByRank(faults))
	return v
}

func podReady(pod *corev1.Pod) bool {
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady {
			return condition.Status == corev1.ConditionTrue
		}
	}
	return false
}

// The faults of a pod in the order they are named, the one most likely behind the others first.
const (
	rankNode = iota
	rankMemory
	rankExit
	rankImage
	rankStart
	rankRoom
	// From here on a pod may still become ready by itself.
	rankFirstExit
	rankReadiness
)

// faultOf says what keeps pod from being ready in words of the watcher's own, since the messages Kubernetes keeps can repeat what a program printed.
func faultOf(pod *corev1.Pod, lost map[string]bool) (string, int) {
	if podReady(pod) {
		return "", 0
	}
	if lost[pod.Spec.NodeName] {
		return "its node is not ready", rankNode
	}
	found := map[string]int{}
	for _, status := range pod.Status.InitContainerStatuses {
		if fault, rank := startFault(status); fault != "" {
			found[fault] = rank
		}
	}
	for _, status := range pod.Status.ContainerStatuses {
		if fault, rank := startFault(status); fault != "" {
			found[fault] = rank
		} else if status.State.Running != nil && !status.Ready {
			found["the "+status.Name+" container does not pass its readiness check"] = rankReadiness
		}
	}
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodScheduled && condition.Status == corev1.ConditionFalse && condition.Reason == corev1.PodReasonUnschedulable {
			found["no node has room for a pod"] = rankRoom
		}
	}
	fault := firstByRank(found)
	return fault, found[fault]
}

// startFault is why a container does not run, the same in each phase of a crash loop.
func startFault(status corev1.ContainerStatus) (string, int) {
	container := "the " + status.Name + " container"
	ended := status.State.Terminated
	if ended == nil && !status.Ready {
		ended = status.LastTerminationState.Terminated
	}
	waiting := status.State.Waiting
	again := status.RestartCount > 1 || waiting != nil && waiting.Reason == "CrashLoopBackOff"
	rank := func(repeated int) int {
		if again {
			return repeated
		}
		return rankFirstExit
	}
	if ended != nil && ended.Reason == "OOMKilled" {
		return container + " ran out of memory", rank(rankMemory)
	}
	if ended != nil && ended.ExitCode != 0 {
		return fmt.Sprintf("%s exited with code %d", container, ended.ExitCode), rank(rankExit)
	}
	if waiting == nil {
		return "", 0
	}
	switch waiting.Reason {
	case "ErrImagePull", "ImagePullBackOff", "InvalidImageName", "ErrImageNeverPull", "ImageInspectError", "RegistryUnavailable":
		return "the image of " + container + " cannot be pulled", rankImage
	case "CreateContainerConfigError", "CreateContainerError", "RunContainerError":
		return container + " cannot be started", rankStart
	case "CrashLoopBackOff":
		return container + " stops again and again", rankExit
	}
	return "", 0
}

// refusals are the forms in which the API server refuses a pod, each with the name that is safe to repeat.
var refusals = []struct {
	form         *regexp.Regexp
	before, then string
}{
	{regexp.MustCompile(`ValidatingAdmissionPolicy '([\w.:-]+)'`), "the admission rule ", " refuses it"},
	{regexp.MustCompile(`violates PodSecurity "([\w.:-]+)"`), "the admission rule PodSecurity ", " refuses it"},
	{regexp.MustCompile(`blocked due to the following policies\s+([\w.-]+):`), "the admission rule ", " refuses it"},
	{regexp.MustCompile(`admission webhook "([\w.-]+)" denied the request`), "the admission rule ", " refuses it"},
	{regexp.MustCompile(`exceeded quota: ([\w.-]+)`), "the resource quota ", " leaves no room for it"},
}

func refusalOf(message string) string {
	for _, r := range refusals {
		if name := r.form.FindStringSubmatch(message); name != nil {
			return r.before + name[1] + r.then
		}
	}
	return "the API server refuses it"
}
