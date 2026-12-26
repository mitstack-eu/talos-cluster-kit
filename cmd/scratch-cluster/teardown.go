package main

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/hetznercloud/hcloud-go/v2/hcloud"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
)

type labelled struct {
	name   string
	labels map[string]string
	del    func(context.Context) error
}

type hetznerKind struct {
	name string
	list func(ctx context.Context, selector string) ([]labelled, error)
}

// teardown deletes what the run made beside the kit before the kit deletes its cluster, then sweeps what still carries
// the label, and fails unless each provider reads zero, or each but a GitHub it was asked to keep.
func teardown(ctx context.Context, in inputs) error {
	hc := hetzner(in)
	kinds := hetznerKinds(hc)
	if err := sweepHetzner(ctx, in, kinds, loopSelector(in)); err != nil {
		return err
	}
	if err := deleteCluster(ctx, in); err != nil {
		return err
	}
	for _, selector := range runSelectors(in) {
		if err := sweepHetzner(ctx, in, kinds, selector); err != nil {
			return err
		}
	}
	gh := newGitHub(in)
	if !in.keepGitHub {
		if err := sweepGitHub(ctx, in, gh); err != nil {
			return err
		}
	}
	if err := deleteBucket(ctx, in); err != nil {
		return err
	}
	left, atGitHub, err := readLabelled(ctx, in, kinds, gh)
	if err != nil {
		return err
	}
	if in.keepGitHub {
		sayKept(in, atGitHub)
	} else {
		left += atGitHub.count()
	}
	if left > 0 {
		return fmt.Errorf("%d resources still carry the label %s", left, in.label)
	}
	return removeState(ctx, in)
}

// gitHubLeft is what GitHub still holds of the run.
type gitHubLeft struct {
	repositories []string
	versions     []packageVersion
}

func (l gitHubLeft) count() int { return len(l.repositories) + len(l.versions) }

func sayKept(in inputs, left gitHubLeft) {
	for _, name := range left.repositories {
		say("left at GitHub: a person has to delete the repository %s/%s", in.githubOwner, name)
		say("a new build with the label %s may not finish while that repository holds an earlier cluster's %s, so delete it first or "+
			"take another -label", in.label, robotcluster.OpenBaoInitFile)
	}
	for _, v := range left.versions {
		say("left at GitHub: a person has to delete the image version %s:%s", toolsRepository, strings.Join(v.Metadata.Container.Tags, ", "))
	}
}

// leftRepositoryAlone is whether err is the kit's refusal once it has deleted everything of a cluster but its repository.
func leftRepositoryAlone(err error) bool {
	var refused *handler.Refused
	return errors.As(err, &refused) && refused.Class == "repository-left-in-place"
}

func deleteCluster(ctx context.Context, in inputs) error {
	recipient, err := os.ReadFile(filepath.Join(stateDir(in.label), "recipient.asc"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	cluster := robotcluster.New(scratchConfig(in, ""))
	request := scratchRequest(in, recipient, nil, ingressBalancer{})
	if in.keepGitHub {
		// The kit deletes the repository itself unless the request carries no GitHub connection.
		delete(request.Secrets, "github")
	}
	deadline := time.Now().Add(ensureDeadline)
	for asked := 0; time.Now().Before(deadline); asked++ {
		_, err := cluster.Delete(ctx, request)
		if in.keepGitHub && leftRepositoryAlone(err) {
			return nil
		}
		var waiting *handler.Waiting
		if !errors.As(err, &waiting) {
			return err
		}
		say("the kit's delete waits: %v", err)
		if err := askAgain(ctx, askDelay(err, false, asked, 0)); err != nil {
			return err
		}
	}
	return fmt.Errorf("the kit's delete still waited after %s", ensureDeadline)
}

func sweepHetzner(ctx context.Context, in inputs, kinds []hetznerKind, selector string) error {
	for _, kind := range kinds {
		found, err := kind.list(ctx, selector)
		if err != nil {
			return fmt.Errorf("listing Hetzner %s by %s: %w", kind.name, selector, err)
		}
		for _, r := range found {
			if !in.label.ownsHetznerResource(r.labels) {
				continue
			}
			say("deleting the Hetzner %s %s", kind.name, r.name)
			if err := r.del(ctx); err != nil {
				return fmt.Errorf("deleting the Hetzner %s %s: %w", kind.name, r.name, err)
			}
		}
	}
	return nil
}

func sweepGitHub(ctx context.Context, in inputs, gh gitHub) error {
	repos, err := gh.repositories(ctx)
	if err != nil {
		return err
	}
	for _, r := range repos {
		if in.label.ownsRepository(r.Topics) {
			say("deleting the repository %s", r.Name)
			if _, err := gh.call(ctx, http.MethodDelete, "/repos/"+url.PathEscape(gh.owner)+"/"+url.PathEscape(r.Name), nil); err != nil {
				return err
			}
		}
	}
	versions, err := gh.toolsVersions(ctx)
	if err != nil {
		return err
	}
	owned, shared := ownedVersions(in.label, versions)
	sayShared(shared)
	for _, v := range owned {
		if _, err := gh.call(ctx, http.MethodDelete, fmt.Sprintf("%s/versions/%d", gh.toolsPackagePath(), v.ID), nil); err != nil {
			return err
		}
	}
	return nil
}

// ownedVersions gives the run a version only when every tag on it is the run's, so a version that also carries a
// release or another run's tag is shared and left alone.
func ownedVersions(label runLabel, versions []packageVersion) (owned, shared []packageVersion) {
	for _, v := range versions {
		runs, others := 0, 0
		for _, tag := range v.Metadata.Container.Tags {
			if label.ownsToolsTag(tag) {
				runs++
			} else {
				others++
			}
		}
		switch {
		case runs > 0 && others == 0:
			owned = append(owned, v)
		case runs > 0:
			shared = append(shared, v)
		}
	}
	return owned, shared
}

func sayShared(shared []packageVersion) {
	for _, v := range shared {
		say("leaving the %s version %d, which also carries the tags %s", toolsPackage, v.ID,
			strings.Join(v.Metadata.Container.Tags, ", "))
	}
}

// readLabelled counts what Hetzner and Scaleway still hold of the run, and lists what GitHub does.
func readLabelled(ctx context.Context, in inputs, kinds []hetznerKind, gh gitHub) (int, gitHubLeft, error) {
	total := 0
	var atGitHub gitHubLeft
	for _, selector := range runSelectors(in) {
		for _, kind := range kinds {
			found, err := kind.list(ctx, selector)
			if err != nil {
				return 0, atGitHub, err
			}
			say("Hetzner %s with %s: %d", kind.name, selector, len(found))
			total += len(found)
		}
	}
	repos, err := gh.repositories(ctx)
	if err != nil {
		return 0, atGitHub, err
	}
	for _, r := range repos {
		if in.label.ownsRepository(r.Topics) {
			atGitHub.repositories = append(atGitHub.repositories, r.Name)
		}
	}
	versions, err := gh.toolsVersions(ctx)
	if err != nil {
		return 0, atGitHub, err
	}
	owned, shared := ownedVersions(in.label, versions)
	atGitHub.versions = owned
	sayShared(shared)
	say("GitHub repositories marked %s: %d; %s versions tagged %s.*: %d", in.label.subscription(), len(atGitHub.repositories),
		toolsPackage, in.label, len(owned))
	status, body, err := scaleway(ctx, in, http.MethodGet, "https://s3."+scalewayRegion+".scw.cloud/")
	if err != nil {
		return 0, atGitHub, err
	}
	var listed struct {
		Buckets []struct {
			Name string `xml:"Name"`
		} `xml:"Buckets>Bucket"`
	}
	if status != http.StatusOK || xml.Unmarshal(body, &listed) != nil {
		return 0, atGitHub, fmt.Errorf("listing the Scaleway buckets answered HTTP %d: %s", status, body)
	}
	buckets := 0
	for _, b := range listed.Buckets {
		if in.label.ownsBucket(b.Name) {
			buckets++
		}
	}
	say("Scaleway buckets named %s: %d", in.label.harborBucket(), buckets)
	return total + buckets, atGitHub, nil
}

func removeState(ctx context.Context, in inputs) error {
	dir := stateDir(in.label)
	tree := filepath.Join(dir, "kit")
	if common, err := output(ctx, tree, "git", "rev-parse", "--path-format=absolute", "--git-common-dir"); err == nil {
		if _, err := output(ctx, filepath.Dir(common), "git", "worktree", "remove", "--force", tree); err != nil {
			return err
		}
	}
	return os.RemoveAll(dir)
}

func hetznerKinds(hc *hcloud.Client) []hetznerKind {
	opts := func(selector string) hcloud.ListOpts { return hcloud.ListOpts{LabelSelector: selector} }
	return []hetznerKind{
		{"servers", func(ctx context.Context, s string) ([]labelled, error) {
			all, err := hc.Server.AllWithOpts(ctx, hcloud.ServerListOpts{ListOpts: opts(s)})
			return each(all, err, func(x *hcloud.Server) labelled {
				return labelled{x.Name, x.Labels, func(ctx context.Context) error {
					res, _, err := hc.Server.DeleteWithResult(ctx, x)
					if err != nil {
						return err
					}
					return hc.Action.WaitFor(ctx, res.Action)
				}}
			})
		}},
		{"load balancers", func(ctx context.Context, s string) ([]labelled, error) {
			all, err := hc.LoadBalancer.AllWithOpts(ctx, hcloud.LoadBalancerListOpts{ListOpts: opts(s)})
			return each(all, err, func(x *hcloud.LoadBalancer) labelled {
				return labelled{x.Name, x.Labels, func(ctx context.Context) error { _, err := hc.LoadBalancer.Delete(ctx, x); return err }}
			})
		}},
		{"firewalls", func(ctx context.Context, s string) ([]labelled, error) {
			all, err := hc.Firewall.AllWithOpts(ctx, hcloud.FirewallListOpts{ListOpts: opts(s)})
			return each(all, err, func(x *hcloud.Firewall) labelled {
				return labelled{x.Name, x.Labels, func(ctx context.Context) error { return deleteFirewall(ctx, hc, x) }}
			})
		}},
		{"networks", func(ctx context.Context, s string) ([]labelled, error) {
			all, err := hc.Network.AllWithOpts(ctx, hcloud.NetworkListOpts{ListOpts: opts(s)})
			return each(all, err, func(x *hcloud.Network) labelled {
				return labelled{x.Name, x.Labels, func(ctx context.Context) error { _, err := hc.Network.Delete(ctx, x); return err }}
			})
		}},
		{"snapshots", func(ctx context.Context, s string) ([]labelled, error) {
			all, err := hc.Image.AllWithOpts(ctx, hcloud.ImageListOpts{ListOpts: opts(s), Type: []hcloud.ImageType{hcloud.ImageTypeSnapshot}})
			return each(all, err, func(x *hcloud.Image) labelled {
				return labelled{x.Description, x.Labels, func(ctx context.Context) error { _, err := hc.Image.Delete(ctx, x); return err }}
			})
		}},
		{"primary IPs", func(ctx context.Context, s string) ([]labelled, error) {
			all, err := hc.PrimaryIP.AllWithOpts(ctx, hcloud.PrimaryIPListOpts{ListOpts: opts(s)})
			return each(all, err, func(x *hcloud.PrimaryIP) labelled {
				return labelled{x.Name, x.Labels, func(ctx context.Context) error { _, err := hc.PrimaryIP.Delete(ctx, x); return err }}
			})
		}},
		{"SSH keys", func(ctx context.Context, s string) ([]labelled, error) {
			all, err := hc.SSHKey.AllWithOpts(ctx, hcloud.SSHKeyListOpts{ListOpts: opts(s)})
			return each(all, err, func(x *hcloud.SSHKey) labelled {
				return labelled{x.Name, x.Labels, func(ctx context.Context) error { _, err := hc.SSHKey.Delete(ctx, x); return err }}
			})
		}},
		{"volumes", func(ctx context.Context, s string) ([]labelled, error) {
			all, err := hc.Volume.AllWithOpts(ctx, hcloud.VolumeListOpts{ListOpts: opts(s)})
			return each(all, err, func(x *hcloud.Volume) labelled {
				return labelled{x.Name, x.Labels, func(ctx context.Context) error { _, err := hc.Volume.Delete(ctx, x); return err }}
			})
		}},
		{"floating IPs", func(ctx context.Context, s string) ([]labelled, error) {
			all, err := hc.FloatingIP.AllWithOpts(ctx, hcloud.FloatingIPListOpts{ListOpts: opts(s)})
			return each(all, err, func(x *hcloud.FloatingIP) labelled {
				return labelled{x.Name, x.Labels, func(ctx context.Context) error { _, err := hc.FloatingIP.Delete(ctx, x); return err }}
			})
		}},
		{"placement groups", func(ctx context.Context, s string) ([]labelled, error) {
			all, err := hc.PlacementGroup.AllWithOpts(ctx, hcloud.PlacementGroupListOpts{ListOpts: opts(s)})
			return each(all, err, func(x *hcloud.PlacementGroup) labelled {
				return labelled{x.Name, x.Labels, func(ctx context.Context) error { _, err := hc.PlacementGroup.Delete(ctx, x); return err }}
			})
		}},
	}
}

// firewallRounds bounds the detachments teardown waits through for one firewall before it names the firewall in use.
const firewallRounds = 5

// deleteFirewall asks again for a firewall Hetzner keeps in use once the actions detaching it finish, since Hetzner
// lets a deleted server hold its firewall a while, and stops when nothing is left to wait on.
func deleteFirewall(ctx context.Context, hc *hcloud.Client, fw *hcloud.Firewall) error {
	for round := 0; ; round++ {
		_, err := hc.Firewall.Delete(ctx, fw)
		if !hcloud.IsError(err, hcloud.ErrorCodeResourceInUse) {
			return err
		}
		if round == firewallRounds {
			return fmt.Errorf("the firewall %s stayed in use after %d detachments: %w", fw.Name, firewallRounds, err)
		}
		detaching, readErr := firewallDetachment(ctx, hc, fw)
		if readErr != nil {
			return errors.Join(err, readErr)
		}
		if len(detaching) == 0 {
			return err
		}
		if err := hc.Action.WaitFor(ctx, detaching...); err != nil {
			return fmt.Errorf("waiting for Hetzner to detach the firewall %s: %w", fw.Name, err)
		}
	}
}

// firewallDetachment asks Hetzner to detach the firewall from all it still lists, and returns those actions with any
// already running on the firewall; a resource Hetzner no longer finds leaves the running ones alone to wait on.
func firewallDetachment(ctx context.Context, hc *hcloud.Client, fw *hcloud.Firewall) ([]*hcloud.Action, error) {
	current, _, err := hc.Firewall.GetByID(ctx, fw.ID)
	if err != nil || current == nil {
		return nil, err
	}
	var actions []*hcloud.Action
	if len(current.AppliedTo) > 0 {
		removing, _, err := hc.Firewall.RemoveResources(ctx, current, current.AppliedTo)
		if err != nil && !hcloud.IsError(err, hcloud.ErrorCodeFirewallResourceNotFound, hcloud.ErrorCodeNotFound) {
			return nil, err
		}
		actions = append(actions, removing...)
	}
	running, err := hc.Firewall.Action.AllFor(ctx, current, hcloud.ActionListOpts{Status: []hcloud.ActionStatus{hcloud.ActionStatusRunning}})
	if err != nil {
		return nil, err
	}
	return append(actions, running...), nil
}

func each[T any](all []T, err error, of func(T) labelled) ([]labelled, error) {
	if err != nil {
		return nil, err
	}
	out := make([]labelled, 0, len(all))
	for _, x := range all {
		out = append(out, of(x))
	}
	return out, nil
}
