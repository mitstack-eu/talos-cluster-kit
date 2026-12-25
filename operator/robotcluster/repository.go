package robotcluster

import (
	"context"
	"log"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/helpers/events"
	"github.com/mitstack-eu/block-kit/observe"
	"github.com/mitstack-eu/talos-cluster-kit/operator/clusterrepo"
)

type githubAccess struct {
	*clusterrepo.Access
	k *Cluster
	// held keeps each listed commit's blob SHAs by path, which never change for a commit.
	held map[string]map[string]string
}

func (k *Cluster) dialGitHub(d contract.Desired, appName string) (*githubAccess, error) {
	a, err := k.dialRepository(d, appName)
	if err != nil {
		return nil, err
	}
	return &githubAccess{Access: a, k: k}, nil
}

func (k *Cluster) dialRepository(d contract.Desired, appName string) (*clusterrepo.Access, error) {
	return clusterrepo.Dial(d, k.cfg.Block, appName, k.cfg.GitHubClient)
}

func (g *githubAccess) commit(ctx context.Context, head, message string, changes map[string]*string) error {
	_, err := g.land(ctx, head, message, changes)
	return err
}

// land lands changes on head under message and the subscription's trailer, returns main's new head, and tells the
// platform of a commit it lands so Argo CD reads it at once; a report that fails is only logged, since Argo CD's timed
// read is the backstop.
func (g *githubAccess) land(ctx context.Context, head, message string, changes map[string]*string) (string, error) {
	repository := g.Repo.FullName()
	landed, err := g.Client.CommitChanges(ctx, repository, head, message+"\n\n"+observe.GitHubSubscriptionTrailer(g.SubscriptionID()), changes)
	if err != nil || landed == head {
		return landed, err
	}
	if err := events.ReportCommit(ctx, repository, landed); err != nil {
		log.Printf("%s: subscription %s: Argo CD takes the commit at its next timed read: %v", g.k.cfg.Block, g.SubscriptionID(), err)
	}
	return landed, nil
}
