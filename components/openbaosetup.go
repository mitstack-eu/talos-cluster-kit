package components

import (
	"bytes"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"regexp"

	"go.yaml.in/yaml/v4"

	"github.com/mitstack-eu/talos-cluster-kit/internal/check"
	"github.com/mitstack-eu/talos-cluster-kit/internal/tmpl"
	"github.com/mitstack-eu/talos-cluster-kit/openbaoinit"
)

// OpenBaoSetupName is the manifest and the CronJob that keep OpenBao at the kit's declared policies and roles.
const OpenBaoSetupName = "mitstack-openbao-setup"

var (
	//go:embed openbao-setup/openbao-setup.yaml
	openBaoSetupTemplate string
	openBaoSetup         = tmpl.Must("the OpenBao setup", openBaoSetupTemplate)
	// The characters an OpenBao token is made of, which the setup Job checks the tokens it handles against.
	rootTokenRe = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)
)

// OpenBaoSetup renders the hourly Job that logs in to OpenBao through its own role and writes the declared policies
// and roles, and once adopts the root token an owner sealed into repository; a set running no OpenBao renders none.
func (s Set) OpenBaoSetup(subscription, repository, toolsImage string) ([]Manifest, error) {
	if s.openBaoMembers() == nil {
		return nil, nil
	}
	var errs []error
	if !subscriptionKey.MatchString(subscription) {
		errs = append(errs, fmt.Errorf("the subscription %q cannot label the OpenBao setup Job", subscription))
	}
	if err := openbaoinit.CheckRepository(repository); err != nil {
		errs = append(errs, err)
	}
	if err := check.DigestRef(toolsImage); err != nil {
		errs = append(errs, fmt.Errorf("the OpenBao setup Job's tools image: %w", err))
	}
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	out, err := tmpl.Execute(openBaoSetup, map[string]any{
		"Name":               OpenBaoSetupName,
		"Namespace":          openbaoinit.DeployKeyNamespace,
		"Subscription":       subscription,
		"Image":              toolsImage,
		"Script":             openbaoinit.SetupScript(),
		"Role":               openbaoinit.SetupRole,
		"ServiceAccount":     openbaoinit.SetupServiceAccount,
		"Declared":           openbaoinit.Declared(),
		"RepositoryURL":      RepositorySSHURL(repository),
		"DeployKeySecret":    DeployKeySecret,
		"DeployKeyItem":      DeployKeyItem,
		"InitConfigMap":      openbaoinit.ConfigMap,
		"RecipientItem":      openbaoinit.RecipientItem,
		"KnownHostsItem":     openbaoinit.KnownHostsItem,
		"RootTokenPath":      openbaoinit.RootTokenFile,
		"RootTokenSecret":    openbaoinit.RootTokenSecret,
		"RootTokenItem":      openbaoinit.RootTokenItem,
		"CertificatePath":    openbaoinit.CertificateFile,
		"SealedToAnnotation": openbaoinit.SealedToAnnotation,
	})
	if err != nil {
		return nil, err
	}
	return []Manifest{{Name: OpenBaoSetupName, Path: "components/openbao-setup/openbao-setup.yaml", Bytes: out}}, nil
}

// SealRootToken seals token to the Sealed Secrets certificate certPEM, so only the setup Job's Secret opens it, and
// returns the SealedSecret manifest an owner commits as openbaoinit.RootTokenFile.
func SealRootToken(certPEM, token []byte) ([]byte, error) {
	if len(token) == 0 {
		return nil, errors.New("the root token is empty")
	}
	if !rootTokenRe.Match(token) {
		return nil, errors.New("the root token holds a character no OpenBao token holds, such as a space or a second line")
	}
	sealed, err := SealValue(certPEM, openbaoinit.DeployKeyNamespace, openbaoinit.RootTokenSecret, token)
	if err != nil {
		return nil, err
	}
	// SealValue parsed the certificate, so it is PEM.
	block, _ := pem.Decode(certPEM)
	sum := sha256.Sum256(block.Bytes)
	var s struct {
		APIVersion string `yaml:"apiVersion"`
		Kind       string `yaml:"kind"`
		Metadata   struct {
			Name        string            `yaml:"name"`
			Namespace   string            `yaml:"namespace"`
			Annotations map[string]string `yaml:"annotations"`
		} `yaml:"metadata"`
		Spec struct {
			EncryptedData map[string]string `yaml:"encryptedData"`
		} `yaml:"spec"`
	}
	s.APIVersion, s.Kind = "bitnami.com/v1alpha1", "SealedSecret"
	s.Metadata.Name, s.Metadata.Namespace = openbaoinit.RootTokenSecret, openbaoinit.DeployKeyNamespace
	s.Metadata.Annotations = map[string]string{openbaoinit.SealedToAnnotation: hex.EncodeToString(sum[:])}
	s.Spec.EncryptedData = map[string]string{openbaoinit.RootTokenItem: sealed}
	var out bytes.Buffer
	enc := yaml.NewEncoder(&out)
	if err := enc.Encode(s); err != nil {
		return nil, fmt.Errorf("encoding the sealed root token: %w", err)
	}
	if err := enc.Close(); err != nil {
		return nil, fmt.Errorf("encoding the sealed root token: %w", err)
	}
	return out.Bytes(), nil
}
