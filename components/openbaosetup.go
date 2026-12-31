package components

import (
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"regexp"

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
// and roles, and the GitHub login and Harbor engine roles of each repository harbor lists, and once adopts the root
// token an owner sealed into repository; a set running no OpenBao renders none. The Job carries subscription and
// resource, the name the block's manifest declares the cluster by, as labels.
func (s Set) OpenBaoSetup(subscription, resource, repository, toolsImage string, harbor *HarborInputs) ([]Manifest, error) {
	if s.openBaoMembers() == nil {
		return nil, nil
	}
	pushers, audience := []HarborPusher{}, ""
	if harbor != nil && len(harbor.Pushers) > 0 {
		pushers, audience = harbor.Pushers, harbor.LoginAddress()
	}
	listed, err := json.Marshal(pushers)
	if err != nil {
		return nil, err
	}
	errs := checkPushers(pushers)
	if !subscriptionKey.MatchString(subscription) {
		errs = append(errs, fmt.Errorf("the subscription %q cannot label the OpenBao setup Job", subscription))
	}
	if err := check.LabelValue(resource); err != nil {
		errs = append(errs, fmt.Errorf("the OpenBao setup Job's resource: %w", err))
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
		"Resource":           resource,
		"Image":              toolsImage,
		"Script":             openbaoinit.SetupScript(),
		"OpenBaoAddress":     OpenBaoActiveAddress,
		"Members":            openBaoMemberAddresses(),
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
		"KnownValuePath":     openbaoinit.KnownValuePath,
		"KnownValue":         openbaoinit.KnownValue,
		"Pushers":            string(listed),
		"Audience":           audience,
		"Issuer":             GitHubActionsIssuer,
		"Engine":             HarborEngine,
		"EngineFile":         harborEngineSource,
		"EngineVersion":      HarborEngineVersion,
		"EngineAccount":      HarborEngineJob,
		"EngineRole":         HarborEngineRole,
		"HarborNamespace":    HarborNamespace,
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
	block, _ := pem.Decode(certPEM)
	if block == nil {
		return nil, errors.New("the Sealed Secrets certificate is not PEM")
	}
	sum := sha256.Sum256(block.Bytes)
	return sealAnnotated(certPEM, openbaoinit.DeployKeyNamespace, openbaoinit.RootTokenSecret, openbaoinit.RootTokenItem, token,
		map[string]string{openbaoinit.SealedToAnnotation: hex.EncodeToString(sum[:])}, nil)
}
