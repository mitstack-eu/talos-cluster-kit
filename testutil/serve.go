package testutil

import (
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/serve"
)

// Served is the serve program in its own directory, handing one file once it starts.
type Served struct {
	// Dir holds the program, its key and the file it hands.
	Dir    string
	Output strings.Builder
	// Exited receives the program's exit once it started and ended.
	Exited chan error
	t      *testing.T
	file   string
	cmd    *exec.Cmd
}

// ServeDir writes the serve program, key and a file name holding content into a new directory, ready to Start.
func ServeDir(t *testing.T, key serve.Key, name, content string) *Served {
	t.Helper()
	s := &Served{Dir: t.TempDir(), Exited: make(chan error, 1), t: t, file: name}
	for file, data := range map[string]string{"tls.crt": key.CertPEM, "tls.key": key.KeyPEM, name: content, "serve.py": serve.Program} {
		WriteFile(t, filepath.Join(s.Dir, file), data)
	}
	return s
}

// Start runs the program on 127.0.0.1:port until it handed its file once or the test ends.
func (s *Served) Start(port int) error {
	cmd := exec.Command("python3", "-I", filepath.Join(s.Dir, "serve.py"), "127.0.0.1", strconv.Itoa(port),
		filepath.Join(s.Dir, "tls.crt"), filepath.Join(s.Dir, "tls.key"), filepath.Join(s.Dir, s.file))
	cmd.Stdout, cmd.Stderr = &s.Output, &s.Output
	if err := cmd.Start(); err != nil {
		return err
	}
	s.cmd = cmd
	go func() { s.Exited <- cmd.Wait() }()
	s.t.Cleanup(func() { _ = cmd.Process.Kill() })
	return nil
}

// Stop gives a started program up to wait to exit on its own, then ends it.
func (s *Served) Stop(wait time.Duration) {
	if s.cmd == nil {
		return
	}
	var exit error
	select {
	case exit = <-s.Exited:
	case <-time.After(wait):
		_ = s.cmd.Process.Kill()
		exit = <-s.Exited
	}
	s.t.Logf("%s exited: %v", s.file, exit)
}
