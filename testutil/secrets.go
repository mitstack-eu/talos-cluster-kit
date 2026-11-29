package testutil

import (
	"sync"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
)

var (
	sharedSecretsMu sync.Mutex
	sharedSecrets   = map[time.Time]*nodeconfig.Secrets{}
)

// SharedSecrets hands every cluster a test binary installs one key bundle per start time, minted on first use and never
// written, since minting a bundle's RSA keys dominates an install under the race detector.
func SharedSecrets(now time.Time) (*nodeconfig.Secrets, error) {
	sharedSecretsMu.Lock()
	defer sharedSecretsMu.Unlock()
	if s, ok := sharedSecrets[now]; ok {
		return s, nil
	}
	s, err := nodeconfig.NewSecrets(now)
	if err == nil {
		sharedSecrets[now] = s
	}
	return s, err
}
