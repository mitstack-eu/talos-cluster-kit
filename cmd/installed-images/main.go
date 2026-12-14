// Command installed-images prints each image from another project that a cluster the kit builds may pull, one
// name:tag@digest reference per line, so CI scans every one of them before a release.
//
// Usage: go run ./cmd/installed-images [-base <file>]
//
// With -base, naming the list the base commit printed, each line goes on to name the images that one replaces: itself
// when the base commit installed it unchanged, else every image of the same repository the base commit installed. A
// scan then stops only on a finding none of them carried, and an image with none named is judged as new.
package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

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

// predecessors returns ref itself when base holds it, else every image in base of ref's repository.
func predecessors(ref string, base []string) []string {
	var same []string
	for _, b := range base {
		if b == ref {
			return []string{ref}
		}
		if repository(b) == repository(ref) {
			same = append(same, b)
		}
	}
	return same
}

// repository returns ref without its digest and tag.
func repository(ref string) string {
	ref, _, _ = strings.Cut(ref, "@")
	if colon := strings.LastIndex(ref, ":"); colon > strings.LastIndex(ref, "/") {
		return ref[:colon]
	}
	return ref
}
