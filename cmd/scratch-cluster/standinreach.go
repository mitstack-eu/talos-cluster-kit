package main

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/helpers/egressnames"
	"github.com/mitstack-eu/block-kit/helpers/reportproof"
	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/report"
)

// reachRetry is how long a caller waits, as the stand-in asks it, before fetching a set again while no report has
// brought the cluster's keys.
const reachRetry = "10"

// reachHosts maps each block to the hosts its copies may reach, in the order the run names them.
type reachHosts map[string][]report.ReachHost

// errNoKeys is the stand-in holding no report that carries the cluster's key set yet.
var errNoKeys = errors.New("no node report has brought the cluster's keys yet")

// readReachHosts reads one "<block> <host> <port>" a line, skipping blank lines and lines that start with #, and refuses,
// naming the line, a block id or a host on a port that the guard's own checks refuse.
func readReachHosts(r io.Reader) (reachHosts, error) {
	hosts := reachHosts{}
	scanner := bufio.NewScanner(r)
	for n := 1; scanner.Scan(); n++ {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 3 {
			return nil, fmt.Errorf("line %d holds %d fields, where it takes a block, a host and a port", n, len(fields))
		}
		if err := egressnames.CheckBlockID(fields[0]); err != nil {
			return nil, fmt.Errorf("line %d: %w", n, err)
		}
		port, err := strconv.Atoi(fields[2])
		if err != nil || !contract.IsReachHost(fields[1], port) {
			return nil, fmt.Errorf("line %d: %q on port %q is no exact host on a port a copy may reach", n, fields[1], fields[2])
		}
		hosts[fields[0]] = append(hosts[fields[0]], report.ReachHost{Host: fields[1], Port: port})
	}
	return hosts, scanner.Err()
}

func readReachHostsFile(file string) (reachHosts, error) {
	f, err := os.Open(file)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	return readReachHosts(f)
}

// checkReachHostsFlag makes the file a flag names absolute and refuses one the stand-in could not serve.
func checkReachHostsFlag(flag string, file *string) []string {
	if *file == "" {
		return nil
	}
	var err error
	if *file, err = filepath.Abs(*file); err == nil {
		_, err = readReachHostsFile(*file)
	}
	if err != nil {
		return []string{flag + ": " + err.Error()}
	}
	return nil
}

// stageReachHosts writes the hosts the run names, none when it names no file, into dir for the copy onto the stand-in,
// checking them again since the file may have changed since the run started.
func stageReachHosts(in inputs, dir string) (string, error) {
	var content []byte
	if in.reachHosts != "" {
		var err error
		if content, err = os.ReadFile(in.reachHosts); err != nil {
			return "", err
		}
		if _, err := readReachHosts(bytes.NewReader(content)); err != nil {
			return "", fmt.Errorf("-reach-hosts %s: %w", in.reachHosts, err)
		}
	}
	staged := filepath.Join(dir, "reach-hosts")
	return staged, os.WriteFile(staged, content, 0o600)
}

// reachCallers are the subjects whose tokens fetch the reach set: the guard and the policy writer.
func reachCallers() []string {
	return []string{
		"system:serviceaccount:" + components.EgressGuardNamespace + ":" + components.EgressGuardName,
		"system:serviceaccount:" + components.SnapshotNamespace + ":" + report.ReportAccount,
	}
}

// setReachHosts serves hosts from now on, wakes each fetch held on the set before, and returns the version it serves.
func (s *standIn) setReachHosts(hosts reachHosts) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hosts = hosts
	s.reachChangedLocked()
	job, err := s.reachJobLocked()
	if err != nil {
		return "-"
	}
	return job.Version
}

// reachChangedLocked wakes every fetch held on the current set; the caller holds s.mu.
func (s *standIn) reachChangedLocked() {
	close(s.reachChanged)
	s.reachChanged = make(chan struct{})
}

// reachJobLocked is the set the stand-in serves: the run's hosts, each block with the subject the newest report that
// carries the cluster's key set gives its copy, under that key set; the caller holds s.mu.
func (s *standIn) reachJobLocked() (report.ReachJob, error) {
	var newest struct {
		JWKS         json.RawMessage   `json:"jwks"`
		CopySubjects map[string]string `json:"copySubjects"`
	}
	found := false
	for i := len(s.reports) - 1; i >= 0 && !found; i-- {
		newest.JWKS, newest.CopySubjects = nil, nil
		found = json.Unmarshal(s.reports[i].Body, &newest) == nil && len(newest.JWKS) > 0 && string(newest.JWKS) != "null"
	}
	if !found {
		return report.ReachJob{}, errNoKeys
	}
	job := report.ReachJob{Keys: newest.JWKS, Blocks: []report.ReachBlock{}}
	for _, block := range slices.Sorted(maps.Keys(s.hosts)) {
		job.Blocks = append(job.Blocks, report.ReachBlock{Block: block, Subject: newest.CopySubjects[block], Hosts: s.hosts[block]})
	}
	content, err := json.Marshal(job)
	if err != nil {
		return report.ReachJob{}, err
	}
	digest := sha256.Sum256(content)
	job.Version = hex.EncodeToString(digest[:])
	return job, nil
}

// serveReach answers the guard and the policy writer with the reach set, holding a fetch whose after names the current
// set until the set changes or the hold ends, as the platform's route does; any token the reported keys do not verify as
// one of the two callers' is refused.
func (s *standIn) serveReach(w http.ResponseWriter, r *http.Request) {
	if r.PathValue("subscription") != s.subscription {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	s.mu.Lock()
	job, err := s.reachJobLocked()
	changed := s.reachChanged
	s.mu.Unlock()
	switch {
	case errors.Is(err, errNoKeys):
		w.Header().Set("Retry-After", reachRetry)
		answer(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
		return
	case err != nil:
		answer(w, http.StatusInternalServerError, map[string]string{"error": "the stand-in cannot build the reach set"})
		return
	}
	token, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	subject, err := reportproof.VerifySubject(token, job.Keys, report.ReachAudience, s.now())
	if err != nil || !slices.Contains(reachCallers(), subject) {
		answer(w, http.StatusUnauthorized, map[string]string{"error": "the reach set takes the guard's or the policy writer's token"})
		return
	}
	after := r.URL.Query().Get("after")
	hold := time.NewTimer(s.reachHold)
	defer hold.Stop()
	for held := false; after != "" && job.Version == after; held = true {
		if !held && s.onHold != nil {
			s.onHold()
		}
		select {
		case <-changed:
		case <-hold.C:
			after = ""
		case <-r.Context().Done():
			return
		}
		s.mu.Lock()
		job, err = s.reachJobLocked()
		changed = s.reachChanged
		s.mu.Unlock()
		if err != nil {
			answer(w, http.StatusInternalServerError, map[string]string{"error": "the stand-in cannot build the reach set"})
			return
		}
	}
	hostCount := 0
	for _, b := range job.Blocks {
		hostCount += len(b.Hosts)
	}
	s.logf("served the reach set %s, %d blocks and %d hosts, to %s as %s", job.Version, len(job.Blocks), hostCount, subject,
		callerName(r.URL.Query().Get("caller")))
	answer(w, http.StatusOK, job)
}

// callerName cuts a fetch's own name before any character a pod name lacks, so it cannot start a log line.
func callerName(caller string) string {
	end := strings.IndexFunc(caller, func(r rune) bool {
		return (r < 'a' || r > 'z') && (r < '0' || r > '9') && r != '-' && r != '.'
	})
	if end >= 0 {
		caller = caller[:end]
	}
	if caller == "" {
		return "-"
	}
	return caller
}

// reachHostsTaken opens the line the stand-in logs once it serves its hosts file again.
const reachHostsTaken = "took the reach hosts again"

// followReachHosts serves file again on each signal, keeping its hosts when the file names no exact host.
func (s *standIn) followReachHosts(file string, signals <-chan os.Signal) {
	for range signals {
		hosts, err := readReachHostsFile(file)
		if err != nil {
			s.logf("kept the reach hosts it serves, since %s does not read: %v", file, err)
			continue
		}
		count := 0
		for _, listed := range hosts {
			count += len(listed)
		}
		version := s.setReachHosts(hosts)
		s.logf("%s from %s: %d blocks and %d hosts, serving %s", reachHostsTaken, file, len(hosts), count, version)
	}
}
