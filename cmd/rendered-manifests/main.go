// Command rendered-manifests writes what the kit's templates render for a cluster to a directory, so CI scans the
// settings a cluster applies. A scan of the kit's tree reads no template, which is no YAML until it is rendered.
//
// Usage: go run ./cmd/rendered-manifests <directory>, from the kit's root
//
// Each file is named by the template or the vendored chart it is rendered from, so an exception of the tree holds for it.
package main

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

func main() { os.Exit(run(os.Args[1:], os.Stderr)) }

func run(args []string, stderr io.Writer) int {
	if len(args) != 1 {
		_, _ = fmt.Fprintln(stderr, "usage: rendered-manifests <directory>")
		return 2
	}
	if err := write(args[0]); err != nil {
		_, _ = fmt.Fprintf(stderr, "rendered-manifests: %v\n", err)
		return 1
	}
	return 0
}

func write(dir string) error {
	rendered, err := renderedDocuments()
	if err != nil {
		return err
	}
	for name, docs := range rendered {
		file := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(file, append(bytes.Join(docs, []byte("\n---\n")), '\n'), 0o600); err != nil {
			return err
		}
	}
	return nil
}
