package testutil

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/binary"
	"encoding/pem"
	"math/big"
	"os/exec"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	texttemplate "text/template"
	"time"

	"github.com/ProtonMail/go-crypto/openpgp"
	"github.com/ProtonMail/go-crypto/openpgp/armor"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/ssh"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/openbaoinit"
)

// HostingImages are the images the hosting set's charts pull, each by the digest its registry serves for the tag.
var HostingImages = []string{
	"quay.io/openbao/openbao:2.7.1@sha256:6d2b93856e3fcf7b18ad855a0b51eaba474dc8b79cf554379ea32034797d2acf",
	"quay.io/jetstack/cert-manager-controller:v1.21.2@sha256:70f532fd9cfde0b09d55687200942399d89838bc2d5d5b45152eb799a15912b8",
	"quay.io/jetstack/cert-manager-webhook:v1.21.2@sha256:a60e2dac46dbb8a7f3df95c54ce941012f54c2fe022f0ee55aaa1ab40ed957ae",
	"quay.io/jetstack/cert-manager-cainjector:v1.21.2@sha256:c85268c64f2e0e76684bf5fe8906caff34b82523561c6affe0fae3546bd87562",
	"quay.io/jetstack/cert-manager-acmesolver:v1.21.2@sha256:699b40d622211ab7accad8a21b04c5fbaa1841ef7a12621e8de492dbe27b2503",
	"quay.io/jetstack/trust-manager:v0.25.0@sha256:0521921c2a46d14d0417336b20bcde69215ef3164f2977cc939d53c6e5224a17",
	"ghcr.io/external-secrets/external-secrets:v2.11.0@sha256:66fb710878cbf3eba4a927e35c5d75e29a202c9bab238aad64bfb23b786b962b",
	"docker.io/bitnami/sealed-secrets-controller:0.40.0@sha256:b1ff382e9300dc9e74991f3177b18cafc06ce43b5c21349c86adbdd1d1c177d3",
	"docker.io/library/traefik:v3.7.13@sha256:24841fe2de7304c149343d877d2923b4c8800a38ba015dea9174c23b20e344a0",
	"ghcr.io/cloudnative-pg/plugin-barman-cloud:v0.16.0@sha256:6404a416718bd7aad943c67a25a7bb20d0558b43edfeab0bf167f013ca435882",
	"ghcr.io/cloudnative-pg/plugin-barman-cloud-sidecar:v0.16.0@sha256:c669259e20ed1e11fad821f735c396c19d929985aa05b9544b13ecc8b5a386d0",
}

var HostingNodes = []string{"shop-node-fsn1", "shop-node-nbg1", "shop-node-hel1"}

// hostingKeyPair is minted once per test binary, since an RSA key takes the longest of any fixture to make.
var hostingKeyPair struct {
	sync.Once
	key             *rsa.PrivateKey
	keyPEM, certPEM []byte
}

// HostingInputs returns throwaway hosting inputs: a seal key, a Sealed Secrets key pair, WriteKey and ReadKey sealed to it, the nodes and InitInputs.
func HostingInputs(t *testing.T) components.HostingInputs {
	t.Helper()
	sealKey := make([]byte, components.SealKeyBytes)
	_, err := rand.Read(sealKey)
	require.NoError(t, err)
	hostingKeyPair.Do(func() { hostingKeyPair.key, hostingKeyPair.keyPEM, hostingKeyPair.certPEM = SealedSecretsKeyPair(t) })
	keyPEM, certPEM := hostingKeyPair.keyPEM, hostingKeyPair.certPEM
	return components.HostingInputs{
		SealKey:              sealKey,
		SealedSecretsKeyPEM:  keyPEM,
		SealedSecretsCertPEM: certPEM,
		SealedWriteKey:       SealedWriteKey(t, certPEM, WriteKey(t)),
		SealedReadKey:        SealedReadKey(t, certPEM, ReadKey(t)),
		Nodes:                HostingNodes,
		Init:                 InitInputs(t),
	}
}

var deployKeys struct {
	sync.Once
	write, read string
}

func WriteKey(t *testing.T) string {
	t.Helper()
	deployKeys.Do(func() { deployKeys.write, deployKeys.read = DeployKey(t), DeployKey(t) })
	return deployKeys.write
}

// ReadKey is the throwaway OpenSSH private key HostingInputs seals as Argo CD's read-only deploy key.
func ReadKey(t *testing.T) string {
	t.Helper()
	deployKeys.Do(func() { deployKeys.write, deployKeys.read = DeployKey(t), DeployKey(t) })
	return deployKeys.read
}

func DeployKey(t *testing.T) string {
	t.Helper()
	_, private, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	block, err := ssh.MarshalPrivateKey(private, "")
	require.NoError(t, err)
	return string(pem.EncodeToMemory(block))
}

// AuthorizedKey is the public half of an OpenSSH private key in the authorized_keys form GitHub lists a deploy key in.
func AuthorizedKey(t *testing.T, private string) string {
	t.Helper()
	signer, err := ssh.ParsePrivateKey([]byte(private))
	require.NoError(t, err)
	return strings.TrimSpace(string(ssh.MarshalAuthorizedKey(signer.PublicKey())))
}

const InitRepository = "mitstack-eu/shop-cluster"

func InitInputs(t *testing.T) openbaoinit.Inputs {
	t.Helper()
	_, armored := Recipient(t)
	return openbaoinit.Inputs{ToolsImage: ToolsImage, Repository: InitRepository, Recipient: armored, KnownHosts: GitHubKnownHosts}
}

// GitHubKnownHosts is GitHub's published Ed25519 host key for its SSH endpoint on port 443.
const GitHubKnownHosts = "[ssh.github.com]:443 ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOMqqnkVzrm0SdG6UOoqKLsabgH5C9okWi0dh2l9GKJl\n"

// recipientKey is minted once per test binary, since an OpenPGP key takes about as long to make as an RSA one.
var recipientKey struct {
	sync.Once
	entity  *openpgp.Entity
	armored []byte
}

// Recipient returns a throwaway OpenPGP key, which decrypts what the init Job encrypts, and its armored public key.
func Recipient(t *testing.T) (*openpgp.Entity, []byte) {
	t.Helper()
	recipientKey.Do(func() {
		entity, err := openpgp.NewEntity("Shop cluster owner", "fixture", "owner@example.com", nil)
		require.NoError(t, err)
		// OpenPGP writes the second of Go's primes as p, and gpg fails some decryptions by a key whose p is the larger.
		key := entity.Subkeys[0].PrivateKey.PrivateKey.(*rsa.PrivateKey)
		if key.Primes[1].Cmp(key.Primes[0]) > 0 {
			slices.Reverse(key.Primes)
			key.Precomputed = rsa.PrecomputedValues{}
			key.Precompute()
		}
		recipientKey.entity, recipientKey.armored = entity, ArmoredPublicKey(t, entity)
	})
	return recipientKey.entity, recipientKey.armored
}

func ArmoredPublicKey(t *testing.T, entity *openpgp.Entity) []byte {
	t.Helper()
	var out bytes.Buffer
	w, err := armor.Encode(&out, openpgp.PublicKeyType, nil)
	require.NoError(t, err)
	require.NoError(t, entity.Serialize(w))
	require.NoError(t, w.Close())
	return append(out.Bytes(), '\n')
}

// RecipientDecryptions returns what gpg, holding Recipient's private key, decrypts each armored PGP message in file to.
func RecipientDecryptions(t *testing.T, file string) []string {
	t.Helper()
	owner, _ := Recipient(t)
	home := t.TempDir()
	gpg := func(stdin string, args ...string) string {
		cmd := exec.Command("gpg", append([]string{"--batch", "--quiet", "--homedir", home}, args...)...)
		cmd.Stdin = strings.NewReader(stdin)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		out, err := cmd.Output()
		require.NoError(t, err, "gpg %v: %s", args, &stderr)
		return string(out)
	}
	gpg(string(ArmoredPrivateKey(t, owner, openpgp.PrivateKeyType)), "--import")
	var plain []string
	for _, m := range regexp.MustCompile(`(?s)-----BEGIN PGP MESSAGE-----\n.*?-----END PGP MESSAGE-----\n`).FindAllString(file, -1) {
		plain = append(plain, gpg(m, "--decrypt"))
	}
	return plain
}

// ArmoredPrivateKey returns entity's private key armored under blockType, which gpg writes as openpgp.PrivateKeyType.
func ArmoredPrivateKey(t *testing.T, entity *openpgp.Entity, blockType string) []byte {
	t.Helper()
	var out bytes.Buffer
	w, err := armor.Encode(&out, blockType, nil)
	require.NoError(t, err)
	require.NoError(t, entity.SerializePrivate(w, nil))
	require.NoError(t, w.Close())
	return out.Bytes()
}

// SignOnlyRecipient returns Recipient's armored public key without its encryption subkey, so nothing encrypts to it.
func SignOnlyRecipient(t *testing.T) []byte {
	t.Helper()
	entity, _ := Recipient(t)
	signOnly := *entity
	signOnly.Subkeys = nil
	return ArmoredPublicKey(t, &signOnly)
}

// SealedSecretsKeyPair mints a throwaway RSA key and the self-signed certificate Sealed Secrets seals to.
func SealedSecretsKeyPair(t *testing.T) (*rsa.PrivateKey, []byte, []byte) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "sealed-secret"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	return key, keyPEM, certPEM
}

// SealedWriteKey seals the write deploy key to certPEM's key in its strict scope, and returns the SealedSecret manifest.
func SealedWriteKey(t *testing.T, certPEM []byte, value string) []byte {
	t.Helper()
	sealed, err := components.Seal(certPEM, components.DeployKeyNamespace, components.DeployKeySecret, components.DeployKeyItem, []byte(value))
	require.NoError(t, err)
	return sealed
}

// SealedReadKey seals Argo CD's read-only deploy key to certPEM's key in its strict scope, and returns the SealedSecret manifest.
func SealedReadKey(t *testing.T, certPEM []byte, value string) []byte {
	t.Helper()
	sealed, err := components.Seal(certPEM, components.RepositoryCredentialNamespace, components.RepositoryCredentialName, components.RepositoryCredentialItem, []byte(value))
	require.NoError(t, err)
	return sealed
}

type OpenedSecret struct {
	Namespace, Name string
	Data            map[string]string
}

// Unseal opens a SealedSecret document as the controller does, and any other document to nothing.
func Unseal(t *testing.T, keyPEM []byte, doc map[string]any) OpenedSecret {
	t.Helper()
	if doc["kind"] != "SealedSecret" {
		return OpenedSecret{}
	}
	block, _ := pem.Decode(keyPEM)
	require.NotNil(t, block, "the Sealed Secrets key is not PEM")
	key, err := x509.ParsePKCS1PrivateKey(block.Bytes)
	require.NoError(t, err)
	namespace, nsOK := Field(t, doc, "metadata", "namespace").(string)
	name, nameOK := Field(t, doc, "metadata", "name").(string)
	require.True(t, nsOK && nameOK, "the SealedSecret's namespace or name is not a string")
	opened := OpenedSecret{Namespace: namespace, Name: name, Data: map[string]string{}}
	label := []byte(namespace + "/" + name)
	spec, _ := doc["spec"].(map[string]any)
	encrypted, _ := spec["encryptedData"].(map[string]any)
	for item, value := range encrypted {
		sealed, ok := value.(string)
		require.True(t, ok, "encryptedData %s is not a string", item)
		opened.Data[item] = openSealedValue(t, key, label, sealed)
	}
	template, _ := spec["template"].(map[string]any)
	plain, _ := template["data"].(map[string]any)
	for item, value := range plain {
		if _, sealed := encrypted[item]; sealed {
			continue
		}
		text, ok := value.(string)
		require.True(t, ok, "template.data %s is not a string", item)
		parsed, err := texttemplate.New(item).Parse(text)
		require.NoError(t, err, "template.data %s", item)
		var out strings.Builder
		require.NoError(t, parsed.Execute(&out, opened.Data))
		opened.Data[item] = out.String()
	}
	return opened
}

func openSealedValue(t *testing.T, key *rsa.PrivateKey, label []byte, value string) string {
	t.Helper()
	raw, err := base64.StdEncoding.DecodeString(value)
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(raw), 2)
	n := 2 + int(binary.BigEndian.Uint16(raw))
	require.GreaterOrEqual(t, len(raw), n)
	sessionKey, err := rsa.DecryptOAEP(sha256.New(), nil, key, raw[2:n], label)
	require.NoError(t, err, "the value is not sealed to the key pair under %s", label)
	block, err := aes.NewCipher(sessionKey)
	require.NoError(t, err)
	gcm, err := cipher.NewGCM(block)
	require.NoError(t, err)
	plain, err := gcm.Open(nil, make([]byte, gcm.NonceSize()), raw[n:], nil)
	require.NoError(t, err)
	return string(plain)
}
