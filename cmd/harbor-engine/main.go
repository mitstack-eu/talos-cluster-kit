// Command harbor-engine is the secrets engine OpenBao runs to give each build a Harbor robot account of its own, which
// it deletes once the build's login ends.
package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/openbao/openbao/sdk/v2/framework"
	"github.com/openbao/openbao/sdk/v2/logical"
	"github.com/openbao/openbao/sdk/v2/plugin"
)

// harborTimeout ends well inside a build's default wait for its login, so the build hears why Harbor failed.
const harborTimeout = 10 * time.Second

func main() {
	// The engine reports no version of its own, since the kit registers its file at an earlier release's version too
	// while a cluster moves, and OpenBao refuses a file that reports another version than the one asked for.
	if err := plugin.ServeMultiplex(&plugin.ServeOpts{BackendFactoryFunc: factory(harborTimeout)}); err != nil {
		fmt.Fprintln(os.Stderr, "harbor-engine:", err)
		os.Exit(1)
	}
}

// backend answers OpenBao's requests from the Harbor account and the roles OpenBao stores for it.
type backend struct {
	*framework.Backend
	harbor *harborClient
}

// factory makes engines that wait at most timeout for each answer of Harbor.
func factory(timeout time.Duration) logical.Factory {
	return func(ctx context.Context, config *logical.BackendConfig) (logical.Backend, error) {
		b := &backend{harbor: newHarborClient(timeout)}
		b.Backend = &framework.Backend{
			BackendType:  logical.TypeLogical,
			Help:         "Makes a Harbor robot account for each login and deletes it once the login's lease ends.",
			PathsSpecial: &logical.Paths{SealWrapStorage: []string{accountKey, roleKeys + "*"}},
			Paths:        []*framework.Path{b.configPath(), b.rolesPath(), b.credsPath()},
			Secrets:      []*framework.Secret{b.robotSecret()},
		}
		if err := b.Setup(ctx, config); err != nil {
			return nil, fmt.Errorf("setting up the engine: %w", err)
		}
		return b, nil
	}
}

// load reads the value stored at key, or nil when none is.
func load[T any](ctx context.Context, store logical.Storage, key string) (*T, error) {
	entry, err := store.Get(ctx, key)
	if err != nil {
		return nil, fmt.Errorf("reading %s: %w", key, err)
	}
	if entry == nil {
		return nil, nil
	}
	value := new(T)
	if err := entry.DecodeJSON(value); err != nil {
		return nil, fmt.Errorf("decoding %s: %w", key, err)
	}
	return value, nil
}

func save(ctx context.Context, store logical.Storage, key string, value any) error {
	entry, err := logical.StorageEntryJSON(key, value)
	if err != nil {
		return fmt.Errorf("encoding %s: %w", key, err)
	}
	if err := store.Put(ctx, entry); err != nil {
		return fmt.Errorf("storing %s: %w", key, err)
	}
	return nil
}
