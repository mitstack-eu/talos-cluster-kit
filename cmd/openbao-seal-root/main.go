// Command openbao-seal-root seals an OpenBao root token to a cluster's Sealed Secrets certificate.
//
// Usage: openbao-seal-root --certificate sealed-secrets.crt < token > cluster/openbao-root-token.yaml
//
// It reads the root token on stdin, so it never reaches the process list or the shell's history, drops one trailing
// newline, and writes the SealedSecret only the setup Job's Secret opens. It exits 2 on a wrong argument and 1 on any
// other failure, printing nothing on stdout. It exists so an owner hands a store an earlier kit release initialised
// its root token once, as the kit's README sets out, through a file Git may hold.
package main

import (
	"bytes"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/mitstack-eu/talos-cluster-kit/components"
)

const (
	exitSealed = 0
	exitFailed = 1
	exitUsage  = 2
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

func run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("openbao-seal-root", flag.ContinueOnError)
	flags.SetOutput(stderr)
	certificate := flags.String("certificate", "", "the cluster repository's Sealed Secrets certificate")
	if err := flags.Parse(args); err != nil {
		return exitUsage
	}
	switch {
	case *certificate == "":
		fmt.Fprintln(stderr, "openbao-seal-root: --certificate names no certificate")
		return exitUsage
	case flags.NArg() > 0:
		fmt.Fprintf(stderr, "openbao-seal-root: takes no argument beside --certificate, got %q\n", flags.Args())
		return exitUsage
	}
	certPEM, err := os.ReadFile(*certificate)
	if err != nil {
		fmt.Fprintf(stderr, "openbao-seal-root: read the certificate: %v\n", err)
		return exitFailed
	}
	token, err := io.ReadAll(stdin)
	if err != nil {
		fmt.Fprintf(stderr, "openbao-seal-root: read the root token on stdin: %v\n", err)
		return exitFailed
	}
	sealed, err := components.SealRootToken(certPEM, bytes.TrimSuffix(token, []byte("\n")))
	if err != nil {
		fmt.Fprintf(stderr, "openbao-seal-root: %v\n", err)
		return exitFailed
	}
	if _, err := stdout.Write(sealed); err != nil {
		fmt.Fprintf(stderr, "openbao-seal-root: write the sealed root token: %v\n", err)
		return exitFailed
	}
	return exitSealed
}
