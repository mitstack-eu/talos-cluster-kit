// Package talossecrets renders the two CronJobs that commit a hosting cluster's Talos secrets bundle to its repository
// as a PGP message to the owner's recovery key.
package talossecrets

import (
	_ "embed"
	"errors"
	"fmt"

	"github.com/mitstack-eu/talos-cluster-kit/internal/check"
	"github.com/mitstack-eu/talos-cluster-kit/internal/tmpl"
	"github.com/mitstack-eu/talos-cluster-kit/openbaoinit"
)

var (
	//go:embed talos-secrets.yaml
	manifestTemplate string
	//go:embed scripts/talos-secrets-seal.sh
	sealScript string
	//go:embed scripts/talos-secrets-push.sh
	pushScript string
)

var manifests = tmpl.Must("the Talos secrets CronJobs", manifestTemplate)

const (
	// Name is the manifest's and the ConfigMap's name; the ConfigMap holds the sealed bundle and nothing else.
	Name = "mitstack-talos-secrets"
	// File is the cluster repository's file, and the ConfigMap's item, that holds the bundle as a PGP message.
	File = "talos-secrets.asc"
	// SealName names the CronJob, and its identities, that derives and encrypts the bundle.
	SealName = "mitstack-talos-secrets-seal"
	// PushName names the CronJob, and its identity, that commits the message.
	PushName = "mitstack-talos-secrets-push"
	// The push runs five minutes after each seal, so a new cluster's first message is committed within one round.
	sealSchedule = "*/15 * * * *"
	pushSchedule = "5-59/15 * * * *"
)

type Inputs struct {
	// ToolsImage is the image built from tools/Dockerfile, by digest.
	ToolsImage string
	// Repository is the cluster repository as owner/name.
	Repository string
	// Subscription is the cluster's subscription, and Resource the name the block's manifest declares the cluster by; each
	// CronJob carries both as labels.
	Subscription, Resource string
}

// Manifests renders the ConfigMap, the identities and the two CronJobs.
func Manifests(in Inputs) ([]byte, error) {
	if err := in.validate(); err != nil {
		return nil, err
	}
	return tmpl.Execute(manifests, map[string]string{
		"Name":            Name,
		"File":            File,
		"SealName":        SealName,
		"PushName":        PushName,
		"SealSchedule":    sealSchedule,
		"PushSchedule":    pushSchedule,
		"Namespace":       openbaoinit.DeployKeyNamespace,
		"DeployKeySecret": openbaoinit.DeployKeySecret,
		"DeployKeyItem":   openbaoinit.DeployKeyItem,
		"InitConfigMap":   openbaoinit.ConfigMap,
		"RecipientItem":   openbaoinit.RecipientItem,
		"KnownHostsItem":  openbaoinit.KnownHostsItem,
		"Subscription":    in.Subscription,
		"Resource":        in.Resource,
		"Image":           in.ToolsImage,
		"RepositoryURL":   openbaoinit.RepositoryURL(in.Repository),
		"SealScript":      sealScript,
		"PushScript":      pushScript,
	})
}

func (in Inputs) validate() error {
	var errs []error
	if err := check.DigestRef(in.ToolsImage); err != nil {
		errs = append(errs, fmt.Errorf("tools image: %w", err))
	}
	if err := openbaoinit.CheckRepository(in.Repository); err != nil {
		errs = append(errs, err)
	}
	if err := check.LabelValue(in.Subscription); err != nil {
		errs = append(errs, fmt.Errorf("subscription: %w", err))
	}
	if err := check.LabelValue(in.Resource); err != nil {
		errs = append(errs, fmt.Errorf("resource: %w", err))
	}
	return errors.Join(errs...)
}
