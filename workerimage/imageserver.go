package workerimage

import (
	_ "embed"
	"fmt"
	"net/netip"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/image"
	"github.com/mitstack-eu/talos-cluster-kit/serve"
)

//go:embed scripts/build-and-serve.sh
var buildAndServeScript string

const (
	// ServeConfigPath is where the image server holds the configuration its image embeds.
	ServeConfigPath = serve.Dir + "/config.yaml"
	serveScriptPath = "/usr/local/bin/mitstack-build-and-serve"
	servedImage     = "/var/lib/mitstack-image/image.raw"
)

func newServeKey(now time.Time) (serve.Key, error) {
	return serve.NewKey("mitstack Robot worker image", now)
}

// imageServerUserData reaches the image server over the Cloud API, the one path into the install that an on-path
// attacker cannot impersonate, and carries the worker configuration gzipped, since as text it is over Hetzner's limit.
func imageServerUserData(config []byte, key serve.Key, network netip.Prefix, worker netip.Addr, port int) (string, error) {
	zipped, err := serve.Gzipped(config)
	if err != nil {
		return "", fmt.Errorf("compressing the worker configuration: %w", err)
	}
	router := network.Masked().Addr().Next()
	files := append(key.Files(),
		serve.File{Path: ServeConfigPath, Permissions: "0600", Content: zipped, Encoding: serve.GzipBase64},
		serve.File{Path: serveScriptPath, Permissions: "0755", Content: buildAndServeScript},
	)
	build := append([]string{serveScriptPath, image.PinnedImager, ServeConfigPath, router.String()}, serve.Command(worker, port, servedImage)...)
	userData, err := serve.UserData(files, build)
	if err != nil {
		return "", fmt.Errorf("the image server: %w", err)
	}
	return userData, nil
}
