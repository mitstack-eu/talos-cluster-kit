package main

import (
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator/clusterrepo"
)

const (
	// scratchBlock is the block id the run's cluster carries, which no released operator uses, so its labels and
	// repository topics never match a real cluster's.
	scratchBlock = "scratch-cluster"
	// loopLabel marks a resource the run makes beside the kit's own, as every hand-made resource on the scratch account is.
	loopLabel            = "mitstack.dev/loop"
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
	return labels[controlplane.KeyBlock] == scratchBlock && labels[controlplane.KeySubscription] == l.subscription()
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

// refuseForeignRepositories refuses an owner holding a repository no scratch run made, so a key pointing at a real
// organisation stops the run before it writes anything there.
func refuseForeignRepositories(repos []repository) error {
	var foreign []string
	for _, r := range repos {
		if !slices.Contains(r.Topics, clusterrepo.Mark(scratchBlock, "")[0]) {
			foreign = append(foreign, r.Name)
		}
	}
	if len(foreign) == 0 {
		return nil
	}
	return fmt.Errorf("the organisation %s names holds repositories no scratch run made (%s), so it is no test organisation",
		keyGitHubOwner, strings.Join(foreign, ", "))
}
