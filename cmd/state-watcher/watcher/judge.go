// Package watcher judges each object a cluster runs from what the API server says of it, and has block-kit's sender tell mitstack.
package watcher

import (
	"cmp"
	"fmt"
	"maps"
	"path"
	"regexp"
	"slices"
	"strings"

	"github.com/mitstack-eu/block-kit/contract"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

const (
	subscriptionLabel = "mitstack.dev/subscription"
	resourceLabel     = "mitstack.dev/resource"
)

// Cluster is what the watcher needs to know of the cluster it runs in.
type Cluster struct {
	// Subscription and Resource name the cluster itself.
	Subscription, Resource string
	// ArgoCDNamespace holds the Argo CD applications, and is empty in a cluster without Argo CD.
	ArgoCDNamespace string
	// Applications are the name patterns of the cluster's own Argo CD applications, which carry no label.
	Applications []string
	// RunnersNamespace holds the runners, and is empty in a cluster without a runner pool.
	RunnersNamespace string
}

// Objects is all the watcher reads of a cluster.
type Objects struct {
	Deployments  []*appsv1.Deployment
	StatefulSets []*appsv1.StatefulSet
	DaemonSets   []*appsv1.DaemonSet
	CronJobs     []*batchv1.CronJob
	Jobs         []*batchv1.Job
	Pods         []*corev1.Pod
	Nodes        []*corev1.Node
	Applications []*unstructured.Unstructured
	Runners      []*unstructured.Unstructured

	patience *patience
}

type resource struct{ subscription, name string }

func resourceOf(labels map[string]string) resource {
	return resource{subscription: labels[subscriptionLabel], name: labels[resourceLabel]}
}

func (r resource) named() bool { return r.subscription != "" && r.name != "" }

type verdict struct {
	state  contract.MessageState
	reason string
	// digest is the image the object runs, and is empty when it runs none or names it by tag alone.
	digest string
}

// worstFirst orders the states a resource can have, so the worst of its objects decides.
var worstFirst = []contract.MessageState{contract.StateDown, contract.StateDegraded, contract.StateChanging, contract.StateOK}

// States is the state of the cluster and of each resource whose objects name it, in the order of their names.
func (c Cluster) States(seen Objects) []contract.StateMessage {
	own := resource{subscription: c.Subscription, name: c.Resource}
	found := map[resource][]verdict{own: judgeNodes(seen.Nodes)}
	add := func(of resource, v verdict) {
		if of == own {
			// The cluster still serves its apps while a part of its own changes or is down.
			if v.state == contract.StateChanging {
				return
			}
			if v.state == contract.StateDown {
				v.state = contract.StateDegraded
			}
		}
		if of.named() {
			found[of] = append(found[of], v)
		}
	}
	judge := func(labels map[string]string, v verdict) { add(resourceOf(labels), v) }
	judgeWorkloads(seen, judge)
	judgeJobs(seen, judge)
	for _, application := range seen.Applications {
		of := resourceOf(application.GetLabels())
		if !of.named() && c.owns(application.GetName()) {
			of = own
		}
		add(of, judgeApplication(application, seen.patience))
	}
	found[own] = append(found[own], judgeComparing(seen)...)
	found[own] = append(found[own], judgeRunners(seen.Runners)...)

	var states []contract.StateMessage
	for of, verdicts := range found {
		message := combined(verdicts)
		message.Subscription, message.Resource = of.subscription, of.name
		if of == own {
			// A cluster runs many images, so no one of them is what it was judged against.
			message.JudgedAgainst = ""
		}
		states = append(states, message)
	}
	slices.SortFunc(states, func(a, b contract.StateMessage) int {
		return cmp.Or(cmp.Compare(a.Subscription, b.Subscription), cmp.Compare(a.Resource, b.Resource))
	})
	return states
}

func (c Cluster) owns(application string) bool {
	return slices.ContainsFunc(c.Applications, func(pattern string) bool {
		matches, _ := path.Match(pattern, application)
		return matches
	})
}

// combined is the worst state of verdicts with each reason for it, and ok when there is none.
func combined(verdicts []verdict) contract.StateMessage {
	message := contract.StateMessage{State: contract.StateOK}
	for _, v := range verdicts {
		if slices.Index(worstFirst, v.state) < slices.Index(worstFirst, message.State) {
			message.State = v.state
		}
	}
	var reasons []string
	for _, v := range verdicts {
		if v.state != message.State {
			continue
		}
		message.JudgedAgainst = cmp.Or(message.JudgedAgainst, v.digest)
		if v.reason != "" && !slices.Contains(reasons, v.reason) {
			reasons = append(reasons, v.reason)
		}
	}
	message.Reason = strings.Join(reasons, "; ")
	return message
}

// oneWord is a reason Kubernetes gives by name, where any other text may be what a program printed.
var oneWord = regexp.MustCompile(`^[A-Za-z]{1,64}$`)

func inBrackets(reason string) string {
	if !oneWord.MatchString(reason) {
		return ""
	}
	return " (" + reason + ")"
}

func judgeRunners(runners []*unstructured.Unstructured) []verdict {
	var failed []verdict
	for _, runner := range runners {
		if phase, _, _ := unstructured.NestedString(runner.Object, "status", "phase"); phase == "Failed" {
			reason, _, _ := unstructured.NestedString(runner.Object, "status", "reason")
			failed = append(failed, verdict{state: contract.StateDegraded, reason: "A runner could not start" + inBrackets(reason)})
		}
	}
	return failed
}

// share is "1 of 3 <things>", with the verb that fits the count.
func share(count, all int, things string) string {
	verb := "are"
	if count == 1 {
		verb = "is"
	}
	return fmt.Sprintf("%d of %d %s %s", count, all, things, verb)
}

// firstByRank is the text of the lowest rank, the same one whatever order the texts were found in.
func firstByRank(ranks map[string]int) string {
	texts := slices.SortedFunc(maps.Keys(ranks), func(a, b string) int { return cmp.Or(cmp.Compare(ranks[a], ranks[b]), cmp.Compare(a, b)) })
	if len(texts) == 0 {
		return ""
	}
	return texts[0]
}
