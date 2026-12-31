package recovery

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os"
	"regexp"
	"slices"
	"strings"

	"github.com/mitstack-eu/talos-cluster-kit/internal/check"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
)

const (
	controlServers = 3
	// etcdPage divides the size of an etcd database, to which a snapshot appends a digest.
	etcdPage = 512
)

// An etcd copy holds a member as JSON, and a node's key there is followed by 0x10, the tag of the next field.
var (
	etcdMember = regexp.MustCompile(`"peerURLs":\["https://([0-9.]+):2380"`)
	etcdNode   = regexp.MustCompile(`/registry/minions/([a-z0-9.-]+)\x10`)
)

// inputs is what the recovery read from its files.
type inputs struct {
	secrets                       *nodeconfig.Secrets
	etcdSnapshot, openBaoSnapshot []byte
	// old are the addresses of the control servers in the etcd copy that none of the new ones has.
	old []netip.Addr
}

func (r Recovery) readInputs() (*inputs, error) {
	if err := r.checkNames(); err != nil {
		return nil, err
	}
	in := &inputs{}
	secrets, err := os.ReadFile(r.SecretsFile)
	if err != nil {
		return nil, fmt.Errorf("the cluster's secrets: %w", err)
	}
	// The parser's own error can quote the file.
	if in.secrets, err = nodeconfig.ParseSecrets(secrets); err != nil {
		return nil, fmt.Errorf("%s does not hold a cluster's Talos secrets", r.SecretsFile)
	}
	if in.etcdSnapshot, err = readSnapshot("etcd", r.EtcdSnapshot, checkEtcdSnapshot); err != nil {
		return nil, err
	}
	if in.openBaoSnapshot, err = readSnapshot("OpenBao", r.OpenBaoSnapshot, checkOpenBaoSnapshot); err != nil {
		return nil, err
	}
	if err := r.checkNodes(in.etcdSnapshot); err != nil {
		return nil, err
	}
	in.old, err = r.oldControls(in.etcdSnapshot)
	return in, err
}

func (r Recovery) checkNames() error {
	if len(r.Controls) != controlServers {
		return fmt.Errorf("a recovery takes three new control servers, not %d", len(r.Controls))
	}
	if !r.API.IsValid() {
		return errors.New("the address of the cluster's API is missing")
	}
	var names, addresses []string
	for _, control := range r.Controls {
		if err := check.DNS1123Label(control.Name); err != nil {
			return fmt.Errorf("the name of the control server at %s: %w", control.Address, err)
		}
		if !control.Address.Is4() {
			return fmt.Errorf("the control server %s has no IPv4 address", control.Name)
		}
		names, addresses = append(names, control.Name), append(addresses, control.Address.String())
	}
	for _, worker := range r.Workers {
		if err := check.DNS1123Label(worker); err != nil {
			return fmt.Errorf("the name of a worker: %w", err)
		}
		names = append(names, worker)
	}
	for _, given := range [][]string{names, addresses} {
		for i, value := range given {
			if slices.Contains(given[:i], value) {
				return fmt.Errorf("%s is given twice", value)
			}
		}
	}
	return nil
}

func readSnapshot(store, path string, whole func([]byte) error) ([]byte, error) {
	content, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("the copy of %s: %w", store, err)
	}
	if len(content) == 0 {
		return nil, fmt.Errorf("the copy of %s at %s is empty", store, path)
	}
	if err := whole(content); err != nil {
		return nil, fmt.Errorf("the copy of %s at %s is incomplete or no copy: %w", store, path, err)
	}
	return content, nil
}

func checkEtcdSnapshot(content []byte) error {
	if len(content)%etcdPage != sha256.Size {
		return errors.New("it does not end in a digest")
	}
	database := len(content) - sha256.Size
	if digest := sha256.Sum256(content[:database]); !bytes.Equal(digest[:], content[database:]) {
		return errors.New("its content does not match its digest")
	}
	return nil
}

func checkOpenBaoSnapshot(content []byte) error {
	unpacked, err := gzip.NewReader(bytes.NewReader(content))
	if err != nil {
		return err
	}
	digests, sums := map[string]string{}, ""
	archive := tar.NewReader(unpacked)
	for {
		header, err := archive.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		digest, text := sha256.New(), &strings.Builder{}
		to := io.Writer(digest)
		if header.Name == "SHA256SUMS" {
			to = text
		}
		if _, err := io.Copy(to, archive); err != nil {
			return err
		}
		sums += text.String()
		digests[header.Name] = hex.EncodeToString(digest.Sum(nil))
	}
	// The archive ends before the compressed stream does, whose own digest is read only at its end.
	if _, err := io.Copy(io.Discard, unpacked); err != nil {
		return err
	}
	if !strings.Contains(sums, "state.bin") {
		return errors.New("it holds no digest of its state")
	}
	for line := range strings.Lines(sums) {
		digest, name, _ := strings.Cut(strings.TrimSpace(line), "  ")
		if digests[name] != digest {
			return fmt.Errorf("its %s does not match its digest", name)
		}
	}
	return nil
}

func (r Recovery) checkNodes(etcdSnapshot []byte) error {
	known := map[string]bool{}
	for _, match := range etcdNode.FindAllSubmatch(etcdSnapshot, -1) {
		known[string(match[1])] = true
	}
	kept := slices.Clone(r.Workers)
	for _, control := range r.Controls {
		kept = append(kept, control.Name)
	}
	for _, name := range kept {
		if !known[name] {
			return fmt.Errorf("the copy of etcd knows no node %s, and a new control server takes the name of an old one", name)
		}
	}
	return nil
}

// oldControls reads the old control servers from the copy, since a server that kept an address of its own is one no
// check of the new servers would find.
func (r Recovery) oldControls(etcdSnapshot []byte) ([]netip.Addr, error) {
	members := etcdMember.FindAllSubmatch(etcdSnapshot, -1)
	if len(members) == 0 {
		return nil, errors.New("the copy of etcd names no control server")
	}
	var old []netip.Addr
	for _, match := range members {
		address, err := netip.ParseAddr(string(match[1]))
		if err != nil {
			return nil, fmt.Errorf("a control server's address in the copy of etcd: %w", err)
		}
		isNew := slices.ContainsFunc(r.Controls, func(c Control) bool { return c.Address == address })
		if !isNew && !slices.Contains(old, address) {
			old = append(old, address)
		}
	}
	return old, nil
}
