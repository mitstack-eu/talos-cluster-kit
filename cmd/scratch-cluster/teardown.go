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
// the label, and fails unless each provider reads zero.
func teardown(ctx context.Context, in inputs) error {
	hc := hetzner(in)
	kinds := hetznerKinds(hc)
	if err := sweepHetzner(ctx, in, kinds, loopSelector(in)); err != nil {
		return err
	}
	if err := deleteCluster(ctx, in); err != nil {
		return err
	}
	for _, selector := range []string{clusterSelector(in), loopSelector(in)} {
		if err := sweepHetzner(ctx, in, kinds, selector); err != nil {
			return err
		}
	}
	gh := newGitHub(in)
	if err := sweepGitHub(ctx, in, gh); err != nil {
		return err
	}
	if err := deleteBucket(ctx, in); err != nil {
		return err
	}
	left, err := readLabelled(ctx, in, kinds, gh)
	if err != nil {
		return err
	}
	if left > 0 {
		return fmt.Errorf("%d resources still carry the label %s", left, in.label)
	}
	return removeState(ctx, in)
}

func deleteCluster(ctx context.Context, in inputs) error {
	recipient, err := os.ReadFile(filepath.Join(stateDir(in.label), "recipient.asc"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	cluster := robotcluster.New(scratchConfig(in, ""))
	deadline := time.Now().Add(ensureDeadline)
	for asked := 0; time.Now().Before(deadline); asked++ {
		_, err := cluster.Delete(ctx, scratchRequest(in, recipient, nil))
		var waiting *handler.Waiting
		if !errors.As(err, &waiting) {
			return err
		}
		say("the kit's delete waits: %v", err)
		if err := askAgain(ctx, askDelay(err, false, asked)); err != nil {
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
	wholePackage, owned, shared := toolsCleanup(in.label, versions)
	sayShared(shared)
	if wholePackage {
		say("deleting the package %s, whose every version is the run's", toolsPackage)
		_, err := gh.call(ctx, http.MethodDelete, gh.toolsPackagePath(), nil)
		return err
	}
	for _, v := range owned {
		if _, err := gh.call(ctx, http.MethodDelete, fmt.Sprintf("%s/versions/%d", gh.toolsPackagePath(), v.ID), nil); err != nil {
			return err
		}
	}
	return nil
}

// toolsCleanup names the whole package for deletion when every version is the run's, since GitHub refuses to delete a
// package's last version.
func toolsCleanup(label runLabel, versions []packageVersion) (wholePackage bool, owned, shared []packageVersion) {
	owned, shared = ownedVersions(label, versions)
	return len(owned) > 0 && len(owned) == len(versions), owned, shared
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

func readLabelled(ctx context.Context, in inputs, kinds []hetznerKind, gh gitHub) (int, error) {
	total := 0
	for _, selector := range []string{clusterSelector(in), loopSelector(in)} {
		for _, kind := range kinds {
			found, err := kind.list(ctx, selector)
			if err != nil {
				return 0, err
			}
			say("Hetzner %s with %s: %d", kind.name, selector, len(found))
			total += len(found)
		}
	}
	repos, err := gh.repositories(ctx)
	if err != nil {
		return 0, err
	}
	marked := 0
	for _, r := range repos {
		if in.label.ownsRepository(r.Topics) {
			marked++
		}
	}
	versions, err := gh.toolsVersions(ctx)
	if err != nil {
		return 0, err
	}
	owned, shared := ownedVersions(in.label, versions)
	sayShared(shared)
	say("GitHub repositories marked %s: %d; %s versions tagged %s.*: %d", in.label.subscription(), marked, toolsPackage, in.label,
		len(owned))
	status, body, err := scaleway(ctx, in, http.MethodGet, "https://s3."+scalewayRegion+".scw.cloud/")
	if err != nil {
		return 0, err
	}
	var listed struct {
		Buckets []struct {
			Name string `xml:"Name"`
		} `xml:"Buckets>Bucket"`
	}
	if status != http.StatusOK || xml.Unmarshal(body, &listed) != nil {
		return 0, fmt.Errorf("listing the Scaleway buckets answered HTTP %d: %s", status, body)
	}
	buckets := 0
	for _, b := range listed.Buckets {
		if in.label.ownsBucket(b.Name) {
			buckets++
		}
	}
	say("Scaleway buckets named %s: %d", in.label.harborBucket(), buckets)
	return total + marked + len(owned) + buckets, nil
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
				return labelled{x.Name, x.Labels, func(ctx context.Context) error { _, err := hc.Firewall.Delete(ctx, x); return err }}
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
