package report

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/mitstack-eu/talos-cluster-kit/rollout"
)

const applicationsResource = "applications.argoproj.io"

type applicationSource struct {
	RepoURL string `json:"repoURL"`
}

// Applications leaves out an Application that already carries a refresh annotation, since Argo CD takes the annotation
// off as it reads, and a hard refresh someone asked for must not become a normal one.
func (k KubectlCluster) Applications(ctx context.Context) (map[string][]string, error) {
	out, err := k.Run(ctx, nil, "kubectl", "get", applicationsResource, "--namespace", rollout.ArgoCDNamespace, "--output", "json")
	if err != nil {
		return nil, err
	}
	var listed struct {
		Items []struct {
			Metadata struct {
				Name        string            `json:"name"`
				Annotations map[string]string `json:"annotations"`
			} `json:"metadata"`
			Spec struct {
				Source  applicationSource   `json:"source"`
				Sources []applicationSource `json:"sources"`
			} `json:"spec"`
		} `json:"items"`
	}
	if err := json.Unmarshal(out, &listed); err != nil {
		return nil, fmt.Errorf("reading the Applications kubectl listed: %w", err)
	}
	repositories := map[string][]string{}
	for _, app := range listed.Items {
		if _, asked := app.Metadata.Annotations[refreshAnnotation]; asked {
			continue
		}
		for _, source := range append(app.Spec.Sources, app.Spec.Source) {
			if source.RepoURL != "" {
				repositories[app.Metadata.Name] = append(repositories[app.Metadata.Name], source.RepoURL)
			}
		}
	}
	return repositories, nil
}

// Refresh runs one kubectl for each name, so that each has a time limit of its own however many a cluster holds.
func (k KubectlCluster) Refresh(ctx context.Context, names []string) error {
	var refused []error
	for _, name := range names {
		if err := k.refreshOne(ctx, name); err != nil {
			refused = append(refused, fmt.Errorf("refreshing %s: %w", name, err))
		}
	}
	return errors.Join(refused...)
}

// refreshOne sets the annotation without --overwrite, so it fails on a hard refresh someone asked for since the list.
func (k KubectlCluster) refreshOne(ctx context.Context, name string) error {
	ctx, cancel := context.WithTimeout(ctx, clusterCallLimit)
	defer cancel()
	_, err := k.Run(ctx, nil, "kubectl", "annotate", applicationsResource, name, refreshAnnotation+"=normal",
		"--namespace", rollout.ArgoCDNamespace, "--field-manager", PushListener)
	return err
}
