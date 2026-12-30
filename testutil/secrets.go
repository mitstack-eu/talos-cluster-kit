package testutil

import (
	"sync"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
)

// minted names a key bundle by the start time of its cluster and the instance of an operator that mints it.
type minted struct {
	now      time.Time
	instance int
}

var (
	sharedSecretsMu sync.Mutex
	sharedSecrets   = map[minted]*nodeconfig.Secrets{}
)

// SharedSecrets hands every cluster a test binary installs one key bundle per start time, minted on first use and never
// written, since minting a bundle's RSA keys dominates an install under the race detector.
func SharedSecrets(now time.Time) (*nodeconfig.Secrets, error) { return sharedBy(now, 0) }

// SharedSecretsOf is SharedSecrets for one instance of several, each of which mints other keys.
func SharedSecretsOf(instance int) func(time.Time) (*nodeconfig.Secrets, error) {
	return func(now time.Time) (*nodeconfig.Secrets, error) { return sharedBy(now, instance) }
}

func sharedBy(now time.Time, instance int) (*nodeconfig.Secrets, error) {
	sharedSecretsMu.Lock()
	defer sharedSecretsMu.Unlock()
	by := minted{now, instance}
	if s, ok := sharedSecrets[by]; ok {
		return s, nil
	}
	s, err := nodeconfig.NewSecrets(now)
	if err == nil {
		sharedSecrets[by] = s
	}
	return s, err
}
