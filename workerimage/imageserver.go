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

// imageServer is what an image server builds and serves: the worker's configuration, the key it serves under, the
// network it reaches the worker on, the worker's address and port, and the system extensions the image carries.
type imageServer struct {
	config     []byte
	key        serve.Key
	network    netip.Prefix
	worker     netip.Addr
	port       int
	extensions []string
}

// imageServerUserData reaches the image server over the Cloud API, the one path into the install that an on-path
// attacker cannot impersonate, and carries the worker configuration gzipped, since as text it is over Hetzner's limit.
func imageServerUserData(s imageServer) (string, error) {
	zipped, err := serve.Gzipped(s.config)
	if err != nil {
		return "", fmt.Errorf("compressing the worker configuration: %w", err)
	}
	router := s.network.Masked().Addr().Next()
	files := append(s.key.Files(),
		serve.File{Path: ServeConfigPath, Permissions: "0600", Content: zipped, Encoding: serve.GzipBase64},
		serve.File{Path: serveScriptPath, Permissions: "0755", Content: buildAndServeScript},
	)
	build := []string{serveScriptPath, image.PinnedImager, ServeConfigPath, router.String()}
	for _, extension := range s.extensions {
		build = append(build, "--system-extension-image", extension)
	}
	build = append(build, serve.Command(s.worker, s.port, servedImage)...)
	userData, err := serve.UserData(files, build)
	if err != nil {
		return "", fmt.Errorf("the image server: %w", err)
	}
	return userData, nil
}
