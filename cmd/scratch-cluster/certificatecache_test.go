// The workstation keeps each stand-in address's certificate, so a new server on that address serves it again.
package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var cacheNow = time.Date(2026, 12, 10, 21, 0, 0, 0, time.UTC)

// fakeCopies puts an ssh and an scp on PATH that act on remote, a directory standing in for the stand-in's server,
// and logs each call to the returned file.
func fakeCopies(t *testing.T) (remote, calls string) {
	t.Helper()
	bin, remote := t.TempDir(), t.TempDir()
	calls = filepath.Join(t.TempDir(), "calls")
	ssh := `#!/bin/sh
echo "ssh $*" >> "$FAKE_CALLS"
for last; do :; done
mkdir -p "$FAKE_REMOTE${last##* }"
`
	scp := `#!/bin/sh
echo "scp $*" >> "$FAKE_CALLS"
n=$#; i=0; sources=""
for a; do
	i=$((i+1))
	case "$a" in *@*:*) a="$FAKE_REMOTE${a#*:}" ;; esac
	if [ $i -eq $n ]; then dest="$a"; else sources="$sources $a"; fi
done
exec cp $sources "$dest"
`
	require.NoError(t, os.WriteFile(filepath.Join(bin, "ssh"), []byte(ssh), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(bin, "scp"), []byte(scp), 0o755))
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("FAKE_REMOTE", remote)
	t.Setenv("FAKE_CALLS", calls)
	return remote, calls
}

// certificatePair is a certificate naming address, an IP address or a host name, that ends at notAfter, and its key.
func certificatePair(t *testing.T, address string, notAfter time.Time) (cert, key []byte) {
	t.Helper()
	private, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{SerialNumber: big.NewInt(3), Subject: pkix.Name{CommonName: address},
		NotBefore: notAfter.Add(-160 * time.Hour), NotAfter: notAfter}
	if ip := net.ParseIP(address); ip != nil {
		template.IPAddresses = []net.IP{ip}
	} else {
		template.DNSNames = []string{address}
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &private.PublicKey, private)
	require.NoError(t, err)
	keyDER, err := x509.MarshalECPrivateKey(private)
	require.NoError(t, err)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
}

func writePair(t *testing.T, dir string, cert, key []byte) {
	t.Helper()
	require.NoError(t, os.MkdirAll(dir, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "certificate.pem"), cert, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "key.pem"), key, 0o600))
}

func readCalls(t *testing.T, calls string) string {
	t.Helper()
	data, err := os.ReadFile(calls)
	if os.IsNotExist(err) {
		return ""
	}
	require.NoError(t, err)
	return string(data)
}

func TestCertificateCacheDir_LiesOutsideEveryLabelsStateSoATeardownKeepsIt(t *testing.T) {
	userCache := t.TempDir()
	t.Setenv("XDG_CACHE_HOME", userCache)

	dir := certificateCacheDir("203.0.113.7")

	assert.Equal(t, "203.0.113.7", filepath.Base(dir), "one directory per address")
	assert.True(t, strings.HasPrefix(dir, userCache+string(filepath.Separator)), "%s lies under the user's cache %s", dir, userCache)
	runs := filepath.Dir(stateDir(runLabel("worker")))
	assert.False(t, strings.HasPrefix(dir, runs+string(filepath.Separator)), "%s lies under the runs' states in %s", dir, runs)
}

func TestSeedCertificate_CopiesACachedCertificateWithADayLeftOntoTheStandIn(t *testing.T) {
	remote, calls := fakeCopies(t)
	cache := filepath.Join(t.TempDir(), "203.0.113.7")
	cert, key := certificatePair(t, "203.0.113.7", cacheNow.Add(48*time.Hour))
	writePair(t, cache, cert, key)

	seeded, err := seedCertificate(context.Background(), nil, "root@203.0.113.7", cache, cacheNow)

	require.NoError(t, err)
	assert.True(t, seeded)
	for name, want := range map[string][]byte{"certificate.pem": cert, "key.pem": key} {
		got, err := os.ReadFile(filepath.Join(remote, standInState, name))
		require.NoError(t, err, name)
		assert.Equal(t, want, got, name)
	}
	assert.Contains(t, readCalls(t, calls), "ssh root@203.0.113.7 install -d -m 700 "+standInState,
		"the state directory the stand-in reads, made readable by root alone")
}

func TestSeedCertificate_LeavesTheStandInToOrderWhenTheCachedCertificateHasLessThanADayLeft(t *testing.T) {
	remote, calls := fakeCopies(t)
	cache := filepath.Join(t.TempDir(), "203.0.113.7")
	cert, key := certificatePair(t, "203.0.113.7", cacheNow.Add(time.Hour))
	writePair(t, cache, cert, key)

	seeded, err := seedCertificate(context.Background(), nil, "root@203.0.113.7", cache, cacheNow)

	require.NoError(t, err)
	assert.False(t, seeded)
	assert.Empty(t, readCalls(t, calls), "no call to the server")
	assert.NoFileExists(t, filepath.Join(remote, standInState, "certificate.pem"))
}

func TestSeedCertificate_LeavesTheStandInToOrderWhenNothingIsCached(t *testing.T) {
	_, calls := fakeCopies(t)

	seeded, err := seedCertificate(context.Background(), nil, "root@203.0.113.7", filepath.Join(t.TempDir(), "203.0.113.7"), cacheNow)

	require.NoError(t, err)
	assert.False(t, seeded)
	assert.Empty(t, readCalls(t, calls), "no call to the server")
}

func TestSeedCertificate_StopsOnACopyThatFails(t *testing.T) {
	fakeCopies(t)
	cache := filepath.Join(t.TempDir(), "203.0.113.7")
	cert, _ := certificatePair(t, "203.0.113.7", cacheNow.Add(48*time.Hour))
	require.NoError(t, os.MkdirAll(cache, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(cache, "certificate.pem"), cert, 0o600))

	seeded, err := seedCertificate(context.Background(), nil, "root@203.0.113.7", cache, cacheNow)

	assert.Error(t, err, "the key is missing, so the copy fails")
	assert.False(t, seeded)
}

func TestCacheCertificate_KeepsTheServedCertificateAndKeyReadableByTheUserAlone(t *testing.T) {
	remote, _ := fakeCopies(t)
	cert, key := certificatePair(t, "203.0.113.7", cacheNow.Add(80*24*time.Hour))
	writePair(t, filepath.Join(remote, standInState), cert, key)
	cache := filepath.Join(t.TempDir(), "certificates", "203.0.113.7")

	require.NoError(t, cacheCertificate(context.Background(), nil, "root@203.0.113.7", cache))

	for name, want := range map[string][]byte{"certificate.pem": cert, "key.pem": key} {
		file := filepath.Join(cache, name)
		got, err := os.ReadFile(file)
		require.NoError(t, err, name)
		assert.Equal(t, want, got, name)
		info, err := os.Stat(file)
		require.NoError(t, err)
		assert.Equal(t, os.FileMode(0o600), info.Mode().Perm(), name)
	}
	info, err := os.Stat(cache)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o700), info.Mode().Perm(), "the cache directory")
}

func TestCacheCertificate_ReplacesAnOlderCachedCertificate(t *testing.T) {
	remote, _ := fakeCopies(t)
	cache := filepath.Join(t.TempDir(), "203.0.113.7")
	oldCert, oldKey := certificatePair(t, "203.0.113.7", cacheNow.Add(time.Hour))
	writePair(t, cache, oldCert, oldKey)
	cert, key := certificatePair(t, "203.0.113.7", cacheNow.Add(80*24*time.Hour))
	writePair(t, filepath.Join(remote, standInState), cert, key)

	require.NoError(t, cacheCertificate(context.Background(), nil, "root@203.0.113.7", cache))

	got, err := os.ReadFile(filepath.Join(cache, "certificate.pem"))
	require.NoError(t, err)
	assert.Equal(t, cert, got)
}

func TestCacheCertificate_RefusesAKeyThatIsNotTheCertificatesAndKeepsTheCachedPair(t *testing.T) {
	remote, _ := fakeCopies(t)
	cache := filepath.Join(t.TempDir(), "203.0.113.7")
	keptCert, keptKey := certificatePair(t, "203.0.113.7", cacheNow.Add(48*time.Hour))
	writePair(t, cache, keptCert, keptKey)
	cert, _ := certificatePair(t, "203.0.113.7", cacheNow.Add(80*24*time.Hour))
	_, otherKey := certificatePair(t, "203.0.113.7", cacheNow.Add(80*24*time.Hour))
	writePair(t, filepath.Join(remote, standInState), cert, otherKey)

	err := cacheCertificate(context.Background(), nil, "root@203.0.113.7", cache)

	require.Error(t, err)
	assert.NotContains(t, err.Error(), "PRIVATE KEY", "the error never quotes a key")
	got, err := os.ReadFile(filepath.Join(cache, "certificate.pem"))
	require.NoError(t, err)
	assert.Equal(t, keptCert, got, "the cached pair stays")
}
