// Command installed-images prints each image from another project that a cluster the kit builds may pull, one
// name:tag@digest reference per line, so CI scans every one of them before a release.
//
// Usage: go run ./cmd/installed-images [-base <the base commit's own list>]
//
// With -base each line goes on to name the images the base commit installed in that one's place.
package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
)

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }

func run(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("installed-images", flag.ContinueOnError)
	flags.SetOutput(stderr)
	baseFile := flags.String("base", "", "the list the base commit printed")
	if flags.Parse(args) != nil || flags.NArg() > 0 {
		return 2
	}
	refs, err := controlplane.InstalledImages()
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "installed-images: %v\n", err)
		return 1
	}
	var base []string
	if *baseFile != "" {
		raw, err := os.ReadFile(*baseFile)
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "installed-images: reading the base commit's list: %v\n", err)
			return 1
		}
		base = strings.Fields(string(raw))
	}
	for _, ref := range refs {
		if _, err := fmt.Fprintln(stdout, strings.Join(append([]string{ref}, predecessors(ref, base)...), " ")); err != nil {
			_, _ = fmt.Fprintf(stderr, "installed-images: writing the list: %v\n", err)
			return 1
		}
	}
	return 0
}

// predecessors returns ref itself when base holds it, else every image in base of ref's name.
func predecessors(ref string, base []string) []string {
	image, err := components.ParseImage(ref)
	var same []string
	for _, b := range base {
		if b == ref {
			return []string{ref}
		}
		if before, beforeErr := components.ParseImage(b); err == nil && beforeErr == nil && before.Name == image.Name {
			same = append(same, b)
		}
	}
	return same
}
