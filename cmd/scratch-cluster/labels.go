package main

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator/clusterrepo"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
)

const (
	// scratchBlock is the block id the run's cluster carries, which no released operator uses, so its labels and
	// repository topics never match a real cluster's.
	scratchBlock = "scratch-cluster"
	// loopLabel marks a resource the run makes beside the kit's own, which the cluster's labels do not cover.
	loopLabel = "mitstack.dev/loop"
	// appLabel is the label the kit's app-label policy asks of every pod outside the namespaces it skips.
	appLabel             = "mitstack.dev/app"
	toolsTagCommitLength = 12
)

var labelPattern = regexp.MustCompile(`^[a-z][a-z0-9-]{2,29}$`)

// runLabel names one run, and every resource the run makes carries it, so a teardown finds the run's alone.
type runLabel string

func (l runLabel) valid() bool { return labelPattern.MatchString(string(l)) }

func (l runLabel) subscription() string { return "sub_" + string(l) }

func (l runLabel) ownsHetznerResource(labels map[string]string) bool {
	if labels[loopLabel] == string(l) {
		return true
	}
	return labels[controlplane.KeyBlock] == scratchBlock &&
		(labels[controlplane.KeySubscription] == l.subscription() || labels[robotcluster.KeyHelperOf] == l.subscription())
}

// refuseForeign refuses a Hetzner resource of a name the run gives its own that does not carry the run's label, since
// the run would use it, and its teardown would leave it.
func (l runLabel) refuseForeign(what, name string, labels map[string]string) error {
	if l.ownsHetznerResource(labels) {
		return nil
	}
	return fmt.Errorf("the %s %s at Hetzner is not one a run labelled %s made, and the run would use it as its own: delete it "+
		"or choose another -label", what, name, l)
}

func (l runLabel) ownsRepository(topics []string) bool {
	return clusterrepo.CarriesMark(topics, scratchBlock, l.subscription())
}

func (l runLabel) toolsTag(commit string) string {
	return string(l) + "." + commit[:min(len(commit), toolsTagCommitLength)]
}

func (l runLabel) ownsToolsTag(tag string) bool {
	rest, found := strings.CutPrefix(tag, string(l)+".")
	return found && len(rest) == toolsTagCommitLength && isHex(rest)
}

func (l runLabel) harborBucket() string { return string(l) + "-harbor" }

func (l runLabel) ownsBucket(name string) bool { return name == l.harborBucket() }

func isHex(s string) bool {
	return s != "" && strings.Trim(s, "0123456789abcdef") == ""
}

// repository is one repository of the test organisation, with the topics read from its own endpoint.
type repository struct {
	Name   string
	Topics []string
}

// refuseTakenRepository refuses an owner holding a repository of the name the kit gives the run's repository that the
// run never marked, since the kit would write into it; every other repository the owner holds is left alone.
func refuseTakenRepository(l runLabel, repos []repository) error {
	name := clusterrepo.For("", string(l)).Name
	for _, r := range repos {
		if strings.EqualFold(r.Name, name) && !l.ownsRepository(r.Topics) {
			return fmt.Errorf("the organisation %s names holds a repository %s that no run labelled %s marked, and the run "+
				"would write into it: choose another -label", keyGitHubOwner, r.Name, l)
		}
	}
	return nil
}
