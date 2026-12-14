// Command installed-images prints each image from another project that a cluster the kit builds may pull, one
// name:tag@digest reference per line, so CI scans every one of them before a release.
//
// Usage: go run ./cmd/installed-images
package main

import (
	"fmt"
	"io"
	"os"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
)

func main() { os.Exit(run(os.Stdout, os.Stderr)) }

func run(stdout, stderr io.Writer) int {
	refs, err := controlplane.InstalledImages()
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "installed-images: %v\n", err)
		return 1
	}
	for _, ref := range refs {
		if _, err := fmt.Fprintln(stdout, ref); err != nil {
			_, _ = fmt.Fprintf(stderr, "installed-images: writing the list: %v\n", err)
			return 1
		}
	}
	return 0
}
