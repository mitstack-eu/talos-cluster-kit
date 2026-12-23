// Package openbaoinit holds OpenBao's init Job and the script and declaration its setup Job runs.
package openbaoinit

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/ProtonMail/go-crypto/openpgp"
	"github.com/ProtonMail/go-crypto/openpgp/armor"

	"github.com/mitstack-eu/talos-cluster-kit/internal/check"
	"github.com/mitstack-eu/talos-cluster-kit/internal/tmpl"
)

var (
	//go:embed openbao-init.yaml
	jobTemplate string
	//go:embed scripts/openbao-lib.sh
	libScript string
	//go:embed scripts/openbao-init.sh
	initScript string
	//go:embed scripts/openbao-engine.sh
	engineScript string
	//go:embed scripts/openbao-setup.sh
	setupScript string
	//go:embed scripts/openbao-engine-rollout.sh
	engineRolloutScript string
	//go:embed declared.json
	declared []byte
)

var job = tmpl.Must("OpenBao's init Job", jobTemplate)

const InitFile = "openbao-init.asc"

// The ConfigMap that carries the recipient key and GitHub's host keys, which the Talos secrets CronJobs mount too.
const (
	ConfigMap      = "mitstack-openbao-init"
	RecipientItem  = "recipient.asc"
	KnownHostsItem = "known_hosts"
)

// The write deploy key the Job pushes InitFile with, sealed into the namespace the Job runs in.
const (
	DeployKeyNamespace = "mitstack-node"
	DeployKeySecret    = "github-deploy-key"
	DeployKeyItem      = "ssh-privatekey"
)

// The role and service account through which the setup Job logs in to keep OpenBao at the declared policies and roles.
const (
	SetupRole           = "cluster-setup"
	SetupServiceAccount = "mitstack-openbao-setup"
)

// The secret the setup Job writes once so the node report can tell that each OpenBao member serves a secret, public in
// its text and read through KnownValueRole.
const (
	KnownValueRole = "known-value-reader"
	KnownValuePath = "probe/known"
	KnownValue     = "openbao serves this value"
)

// The root token an owner seals once into the cluster repository, which the setup Job replaces with one only the
// recipient key opens, and the Secret Sealed Secrets opens it into.
const (
	RootTokenFile   = "cluster/openbao-root-token.yaml"
	RootTokenSecret = "mitstack-openbao-root-token"
	RootTokenItem   = "token"
	// SealedToAnnotation names the SHA-256 of the DER certificate the root token was sealed to.
	SealedToAnnotation = "mitstack.dev/sealed-to"
	// CertificateFile is the cluster repository's copy of the Sealed Secrets certificate.
	CertificateFile = "sealed-secrets.crt"
)

// Declared is the policies and roles OpenBao holds, and those it no longer holds, as compact JSON.
func Declared() string {
	var out bytes.Buffer
	if err := json.Compact(&out, declared); err != nil {
		panic(fmt.Sprintf("openbaoinit: declared.json is not JSON: %v", err))
	}
	return out.String()
}

// SetupScript is the script the setup Job runs.
func SetupScript() string {
	return withoutCommentLines(libScript + engineScript + setupScript)
}

// EngineRolloutScript is the script of the two Jobs that keep the Harbor engine answering through OpenBao's rollout.
func EngineRolloutScript() string {
	return withoutCommentLines(libScript + engineScript + engineRolloutScript)
}

// withoutCommentLines drops every comment-only line after the first, since the init Job's script travels in the serving
// server's user data, which Hetzner caps; it would drop a heredoc's line too, and no script here holds one.
func withoutCommentLines(script string) string {
	lines := strings.SplitAfter(script, "\n")
	kept := []string{lines[0]}
	for _, line := range lines[1:] {
		if !strings.HasPrefix(strings.TrimLeft(line, " \t"), "#") {
			kept = append(kept, line)
		}
	}
	return strings.Join(kept, "")
}

type Inputs struct {
	// ToolsImage is the image built from tools/Dockerfile, by digest.
	ToolsImage string
	Repository string
	// Recipient is the ASCII-armored OpenPGP public key behind openbaoSealKeyRecipient, which the Job encrypts to.
	Recipient []byte
	// KnownHosts are the host keys the Job accepts for GitHub's SSH endpoint, in known_hosts form.
	KnownHosts string
}

var repositoryRe = regexp.MustCompile(`^[A-Za-z0-9-]{1,39}/[A-Za-z0-9._-]{1,100}$`)

// CheckRepository fails unless repository names a GitHub repository as owner/name.
func CheckRepository(repository string) error {
	if !repositoryRe.MatchString(repository) {
		return fmt.Errorf("repository %q is not owner/name", repository)
	}
	return nil
}

// RepositoryURL reaches a GitHub repository over SSH on port 443, since the gateway forwards no other port.
func RepositoryURL(repository string) string {
	return "ssh://git@ssh.github.com:443/" + repository + ".git"
}

func Manifests(in Inputs) ([]byte, error) {
	if err := in.validate(); err != nil {
		return nil, err
	}
	return tmpl.Execute(job, map[string]string{
		"Namespace":       DeployKeyNamespace,
		"ConfigMap":       ConfigMap,
		"RecipientItem":   RecipientItem,
		"KnownHostsItem":  KnownHostsItem,
		"DeployKeySecret": DeployKeySecret,
		"DeployKeyItem":   DeployKeyItem,
		"Image":           in.ToolsImage,
		"RepositoryURL":   RepositoryURL(in.Repository),
		"Recipient":       string(in.Recipient),
		"KnownHosts":      in.KnownHosts,
		"Script":          withoutCommentLines(libScript + initScript),
		"Declared":        Declared(),
	})
}

func (in Inputs) validate() error {
	var errs []error
	if err := check.DigestRef(in.ToolsImage); err != nil {
		errs = append(errs, fmt.Errorf("tools image: %w", err))
	}
	if err := CheckRepository(in.Repository); err != nil {
		errs = append(errs, err)
	}
	if strings.TrimSpace(in.KnownHosts) == "" {
		errs = append(errs, errors.New("no host key is known for GitHub's SSH endpoint"))
	}
	if err := canEncryptTo(in.Recipient); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// canEncryptTo also refuses any private key, since the ConfigMap that carries the recipient is no place for one.
func canEncryptTo(recipient []byte) error {
	block, err := armor.Decode(bytes.NewReader(recipient))
	if err != nil || block.Type != openpgp.PublicKeyType {
		return errors.New("the recipient is not an armored OpenPGP public key")
	}
	keys, err := openpgp.ReadKeyRing(block.Body)
	if err != nil || len(keys) != 1 || keys[0].PrivateKey != nil {
		return errors.New("the recipient is not an armored OpenPGP public key")
	}
	if _, ok := keys[0].EncryptionKey(time.Now()); !ok {
		return errors.New("the recipient key has no key that can encrypt")
	}
	return nil
}
