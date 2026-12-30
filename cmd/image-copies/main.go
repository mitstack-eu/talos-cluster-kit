// Command image-copies prints each image of another registry the kit pins beside its copy on GitHub, one
// "<image> <copy>" pair per line, for scripts/image-copies.sh to copy, check and pull.
//
// Usage: go run ./cmd/image-copies [<image>...]
//
// Named images alone are printed when any are, and one GitHub already serves is its own copy.
package main

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/gateway"
	"github.com/mitstack-eu/talos-cluster-kit/internal/testimages"
	"github.com/mitstack-eu/talos-cluster-kit/mirror"
)

func main() { os.Exit(run(os.Args[1:], ".", os.Stdout, os.Stderr)) }

func run(args []string, root string, stdout, stderr io.Writer) int {
	refs, err := args, error(nil)
	if len(args) == 0 {
		refs, err = pinned(root)
	}
	var lines strings.Builder
	for _, ref := range refs {
		image, parseErr := components.ParseImage(ref)
		if parseErr != nil {
			err = parseErr
			break
		}
		if len(args) > 0 || image.Registry() != "ghcr.io" {
			fmt.Fprintf(&lines, "%s %s\n", ref, mirror.Source(image))
		}
	}
	if err == nil {
		_, err = io.WriteString(stdout, lines.String())
	}
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "image-copies: %v\n", err)
		return 1
	}
	return 0
}

// pinned is every image a cluster or a gateway pulls, a test starts or a Dockerfile under root builds on, sorted and
// each once.
func pinned(root string) ([]string, error) {
	refs, err := controlplane.InstalledImages()
	if err != nil {
		return nil, err
	}
	refs = append(slices.Clone(refs), testimages.All()...)
	for _, image := range gateway.StartImages() {
		refs = append(refs, image.Ref())
	}
	bases, err := baseImages(root)
	if err != nil {
		return nil, err
	}
	refs = append(refs, bases...)
	slices.Sort(refs)
	return slices.Compact(refs), nil
}

var fromRe = regexp.MustCompile(`(?m)^FROM (?:--\S+ )*(\S+)`)

// baseImages are the images the Dockerfile of each directory under root builds on.
func baseImages(root string) ([]string, error) {
	paths, err := filepath.Glob(filepath.Join(root, "*", "Dockerfile"))
	if err != nil {
		return nil, err
	}
	var refs []string
	for _, path := range paths {
		raw, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		for _, from := range fromRe.FindAllStringSubmatch(string(raw), -1) {
			refs = append(refs, from[1])
		}
	}
	return refs, nil
}
