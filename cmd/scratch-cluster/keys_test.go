// The run's kept recovery key is one the kit accepts and that opens what the cluster encrypts to it.
package main

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ProtonMail/go-crypto/openpgp"
	"github.com/ProtonMail/go-crypto/openpgp/armor"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestKeptRecipient_IsAKeyTheKitEncryptsToAndTheKeptPrivateKeyOpens(t *testing.T) {
	dir := t.TempDir()

	recipient, err := keptRecipient(dir)
	require.NoError(t, err)
	message, err := robotcluster.EncryptTo(recipient, []byte("unseal key"))
	require.NoError(t, err, "the kit refuses a recipient it cannot encrypt to")

	private, err := os.ReadFile(filepath.Join(dir, "recovery-key.asc"))
	require.NoError(t, err)
	keyBlock, err := armor.Decode(bytes.NewReader(private))
	require.NoError(t, err, "the recovery key is armored")
	keys, err := openpgp.ReadKeyRing(keyBlock.Body)
	require.NoError(t, err)
	msgBlock, err := armor.Decode(strings.NewReader(message))
	require.NoError(t, err)
	md, err := openpgp.ReadMessage(msgBlock.Body, keys, nil, nil)
	require.NoError(t, err)
	plain, err := io.ReadAll(md.UnverifiedBody)
	require.NoError(t, err)
	assert.Equal(t, "unseal key", string(plain))
}

func TestKeptRecipient_ReturnsTheSameKeyOnTheNextRun(t *testing.T) {
	dir := t.TempDir()

	first, err := keptRecipient(dir)
	require.NoError(t, err)
	again, err := keptRecipient(dir)
	require.NoError(t, err)

	assert.Equal(t, first, again)
}

func TestKeptRecipient_StopsOnAKeptFileItCannotRead(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(dir, "recipient.asc"), 0o700))

	_, err := keptRecipient(dir)

	assert.Error(t, err, "a kept key that cannot be read is never replaced")
	_, statErr := os.Stat(filepath.Join(dir, "recovery-key.asc"))
	assert.ErrorIs(t, statErr, os.ErrNotExist, "no second recovery key is minted")
}

func TestKeptSSHKey_StopsOnAKeptFileItCannotRead(t *testing.T) {
	file := filepath.Join(t.TempDir(), "jump")
	require.NoError(t, os.Mkdir(file+".pub", 0o700))

	_, err := keptSSHKey(file)

	assert.Error(t, err)
	_, statErr := os.Stat(file)
	assert.ErrorIs(t, statErr, os.ErrNotExist, "no second SSH key is minted")
}

func TestObjectPath_EscapesEachSegmentAndKeepsTheSlashes(t *testing.T) {
	assert.Equal(t, "docker/registry/v2/a%20b/c%3Fd", objectPath("docker/registry/v2/a b/c?d"))
}

func TestFreeLocalAddress_IsALoopbackPortAskedOfTheSystem(t *testing.T) {
	address, err := freeLocalAddress()
	require.NoError(t, err)

	assert.True(t, strings.HasPrefix(address, "127.0.0.1:"), address)
	assert.NotEqual(t, "127.0.0.1:0", address)
}
