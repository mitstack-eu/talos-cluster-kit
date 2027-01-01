package main

import (
	"compress/gzip"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/mitstack-eu/block-kit/helpers/egressnames"
	"github.com/mitstack-eu/block-kit/helpers/mailbox/mailboxtest"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"golang.org/x/crypto/acme"
)

const (
	// standInCommand is the first argument that runs this binary as the stand-in, on the server the run makes for it.
	standInCommand = "stand-in"
	// The platform keeps a subscription's newest 50 node reports of up to 256 KiB each.
	keptReports   = 50
	maxReportBody = 256 << 10
	// certificateMargin is how long a kept certificate must still last for the stand-in to serve it again.
	certificateMargin = 24 * time.Hour
	// shortLived is Let's Encrypt's profile that issues a certificate for an IP address.
	shortLived = acme.ProfileName("shortlived")
	// certificateStepLimit bounds one step's wait on Let's Encrypt, which answers in seconds, so a step that stalls, or
	// that the library retries on a rate limit, stops the stand-in naming it while the run still reads its log.
	certificateStepLimit = 3 * time.Minute
	// certificateName and certificateKeyName are the stand-in's certificate and key in its state directory, which the
	// workstation's cache keeps under the same names.
	certificateName    = "certificate.pem"
	certificateKeyName = "key.pem"
	// mailboxTokenName is the file in the stand-in's state directory that keeps the token the helpers' mailboxes open under.
	mailboxTokenName = "mailbox-token"
)

// certificateAuthority is the ACME directory the stand-in orders its certificate from, and how long one call may take.
type certificateAuthority struct {
	directory string
	stepLimit time.Duration
}

var letsEncrypt = certificateAuthority{directory: acme.LetsEncryptURL, stepLimit: certificateStepLimit}

type storedReport struct {
	ReceivedAt time.Time       `json:"receivedAt"`
	Body       json.RawMessage `json:"body"`
}

// standIn answers the calls a scratch cluster makes to the platform: it enrols the run's subscription once, keeps its node
// reports for the run alone to read back, streams the commits the run's kit reports to the push listener, takes Argo CD's
// verdicts and refuses every lease but the telemetry push token's.
type standIn struct {
	subscription string
	run          netip.Addr
	logf         func(format string, args ...any)
	now          func() time.Time
	mux          *http.ServeMux
	// keep holds the report token the stand-in mints where its next start reads it back; nil keeps none.
	keep func(token string) error
	// keepReports holds the reports the stand-in keeps where its next start reads them back; nil keeps none.
	keepReports func(reports []storedReport) error
	// pushToken is what the stand-in leases the cluster's Collector and takes pushes under; empty leases and takes none.
	pushToken string
	// keepArrivals adds one push's counts to those the next start reads back; nil keeps none.
	keepArrivals func([]arrival) error

	// reachHold is how long the reach route holds a fetch whose after names the current set, and the run's fetch of the
	// next report is held.
	reachHold time.Duration
	// onHold, when set, is called as a fetch starts to hold.
	onHold func()

	mu           sync.Mutex
	reports      []storedReport
	reportTokens map[string]bool
	arrivals     arrivalCounts
	hosts        reachHosts
	// reachChanged is closed, and replaced, each time the reach set may have changed.
	reachChanged chan struct{}
	signals      []landedSignal
	// signalled is closed, and replaced, at each commit the run's kit reports.
	signalled chan struct{}
	keepalive time.Duration
}

func newStandIn(subscription string, run netip.Addr, logf func(format string, args ...any)) *standIn {
	s := &standIn{subscription: subscription, run: run, logf: logf, now: time.Now, mux: http.NewServeMux(),
		reportTokens: map[string]bool{}, reachHold: egressnames.ReachHoldLimit, reachChanged: make(chan struct{}),
		signalled: make(chan struct{}), keepalive: signalKeepalive}
	s.mux.HandleFunc("POST /v1/cluster-enrolments", s.enrol)
	s.mux.HandleFunc("GET /v1/reach/{subscription}", s.serveReach)
	s.mux.HandleFunc("POST /v1/cluster-reports", s.takeReport)
	s.mux.HandleFunc("POST /v1/cluster-report-lists", s.takeLists)
	s.mux.HandleFunc("GET /v1/subscriptions/{subscription}/node-reports", s.listReports)
	s.mux.HandleFunc("GET /v1/subscriptions/{subscription}/node-reports/next", s.serveNextReport)
	s.mux.HandleFunc("POST /v1/cluster-leases", s.lease)
	taken := func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, io.LimitReader(r.Body, maxReportBody))
		w.WriteHeader(http.StatusOK)
	}
	s.mux.HandleFunc("POST /v1/gitops-notifications", taken)
	s.mux.HandleFunc("POST /v1/gitops-commits", s.takeCommit)
	s.mux.HandleFunc("GET /v1/cluster-signals/{subscription}", s.streamSignals)
	s.mux.HandleFunc("POST /v1/state-messages", s.takeStates)
	s.mux.HandleFunc("POST "+robotcluster.OperatorEventsPath, taken)
	return s
}

// serveMailboxes opens the platform's mailbox routes for the run's subscription under token, so a helper deposits a
// dedicated server's step in a mailbox the run's operator takes.
func (s *standIn) serveMailboxes(token string) {
	boxes := mailboxtest.NewHandler(s.subscription, token)
	s.mux.Handle("PUT /v1/mailboxes/{id}", boxes)
	s.mux.Handle("POST /v1/subscriptions/{subscription}/mailboxes", boxes)
	s.mux.Handle("POST /v1/subscriptions/{subscription}/mailboxes/{id}/take", boxes)
	s.mux.Handle("DELETE /v1/subscriptions/{subscription}/mailboxes/{id}", boxes)
}

// keptToken reads the token kept in file, minting one readable by the stand-in alone on its first start, so a restart
// serves the token the run or the cluster already read.
func keptToken(file string) (string, error) {
	kept, err := os.ReadFile(file)
	if errors.Is(err, os.ErrNotExist) {
		token := mintToken()
		return token, os.WriteFile(file, []byte(token+"\n"), 0o600)
	}
	if err != nil {
		return "", err
	}
	token := strings.TrimSpace(string(kept))
	if token == "" {
		return "", fmt.Errorf("the token file %s holds no token", file)
	}
	return token, nil
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

// Unwrap lets http.ResponseController flush the signal stream.
func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// ServeHTTP logs each call by its method, its escaped path, its source and its answer, never a header, and leaves out a
// telemetry push it took, since the run judges the whole log again on each new line.
func (s *standIn) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	recorded := &statusWriter{ResponseWriter: w, status: http.StatusOK}
	s.mux.ServeHTTP(recorded, r)
	if recorded.status == http.StatusOK && strings.HasPrefix(r.URL.Path, pushPath) {
		return
	}
	s.logf("%s %s from %s answered %d", r.Method, r.URL.EscapedPath(), source(r), recorded.status)
}

func source(r *http.Request) netip.Addr {
	addr, _ := netip.ParseAddrPort(r.RemoteAddr)
	return addr.Addr().Unmap()
}

func answer(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func (s *standIn) enrol(w http.ResponseWriter, r *http.Request) {
	var asked struct {
		SubscriptionID string `json:"subscriptionId"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, maxReportBody)).Decode(&asked); err != nil {
		answer(w, http.StatusBadRequest, map[string]string{"error": "the enrolment is no JSON"})
		return
	}
	if asked.SubscriptionID != s.subscription {
		answer(w, http.StatusForbidden, map[string]string{"error": "this stand-in enrols " + s.subscription + " alone"})
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.reportTokens) > 0 {
		answer(w, http.StatusConflict, map[string]string{"error": s.subscription + " is enrolled already"})
		return
	}
	tokens := map[string]string{}
	for _, field := range []string{"reportToken", "notificationToken", "repositoryToken"} {
		tokens[field] = mintToken()
	}
	if s.keep != nil {
		if err := s.keep(tokens["reportToken"]); err != nil {
			answer(w, http.StatusInternalServerError, map[string]string{"error": "the stand-in cannot keep the report token"})
			return
		}
	}
	s.reportTokens[tokens["reportToken"]] = true
	answer(w, http.StatusOK, tokens)
}

// readReportTokens reads the report tokens keepReportToken kept in file, and none when the file does not exist yet.
func readReportTokens(file string) ([]string, error) {
	kept, err := os.ReadFile(file)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	return strings.Fields(string(kept)), err
}

// keepReportToken appends each token to file, readable by the stand-in alone, where its next start reads it back.
func keepReportToken(file string) func(token string) error {
	return func(token string) error {
		f, err := os.OpenFile(file, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(f, token)
		return errors.Join(err, f.Close())
	}
}

// accept takes reports under each token from now on.
func (s *standIn) accept(tokens ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, token := range tokens {
		s.reportTokens[token] = true
	}
}

func (s *standIn) minted(r *http.Request) bool {
	token, found := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	s.mu.Lock()
	defer s.mu.Unlock()
	return found && token != "" && s.reportTokens[token]
}

func mintToken() string {
	b := make([]byte, 32)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func (s *standIn) takeReport(w http.ResponseWriter, r *http.Request) {
	if !s.minted(r) {
		answer(w, http.StatusUnauthorized, map[string]string{"error": "a report needs the report token the enrolment answered"})
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxReportBody+1))
	switch {
	case err != nil:
		w.WriteHeader(http.StatusBadRequest)
		return
	case len(body) > maxReportBody:
		w.WriteHeader(http.StatusRequestEntityTooLarge)
		return
	case !json.Valid(body):
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	body, wanted, err := s.joinKnownLists(body)
	if err != nil {
		answer(w, http.StatusBadRequest, map[string]string{"error": "the stand-in cannot join the lists it holds into the report: " + err.Error()})
		return
	}
	s.reports = append(s.reports, storedReport{ReceivedAt: s.now().UTC(), Body: body})
	if extra := len(s.reports) - keptReports; extra > 0 {
		s.reports = append([]storedReport(nil), s.reports[extra:]...)
	}
	s.reachChangedLocked()
	if s.keepReports != nil {
		if err := s.keepReports(s.reports); err != nil {
			s.logf("keeping the node reports: %v", err)
			answer(w, http.StatusInternalServerError, map[string]string{"error": "the stand-in cannot keep the report"})
			return
		}
	}
	if len(wanted) > 0 {
		answer(w, http.StatusOK, map[string][]string{"listsWanted": wanted})
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// restore serves reports, the ones an earlier start kept, as taken.
func (s *standIn) restore(reports []storedReport) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reports = append([]storedReport(nil), reports...)
}

// readReports reads the reports keepReports kept in file, and none when the file does not exist yet.
func readReports(file string) ([]storedReport, error) {
	kept, err := os.ReadFile(file)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var reports []storedReport
	return reports, json.Unmarshal(kept, &reports)
}

// keepReports replaces file with the reports it is handed, readable by the stand-in alone, where its next start reads
// them back.
func keepReports(file string) func(reports []storedReport) error {
	return func(reports []storedReport) error {
		data, err := json.Marshal(reports)
		if err != nil {
			return err
		}
		next := file + ".next"
		if err := os.WriteFile(next, data, 0o600); err != nil {
			return err
		}
		return os.Rename(next, file)
	}
}

// fromTheRun is whether the run's own address reads its own subscription, having answered 403 or 404 when false.
func (s *standIn) fromTheRun(w http.ResponseWriter, r *http.Request) bool {
	if source(r) != s.run {
		answer(w, http.StatusForbidden, map[string]string{"error": "only the run's own address reads the node reports"})
		return false
	}
	if r.PathValue("subscription") != s.subscription {
		w.WriteHeader(http.StatusNotFound)
		return false
	}
	return true
}

func (s *standIn) listReports(w http.ResponseWriter, r *http.Request) {
	if !s.fromTheRun(w, r) {
		return
	}
	s.mu.Lock()
	listed := append([]storedReport{}, s.reports...)
	s.mu.Unlock()
	body := map[string][]storedReport{"reports": listed}
	if !strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") {
		answer(w, http.StatusOK, body)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Encoding", "gzip")
	compressed := gzip.NewWriter(w)
	_ = json.NewEncoder(compressed).Encode(body)
	_ = compressed.Close()
}

// certificateLasts is whether data's first certificate still lasts past certificateMargin from now.
func certificateLasts(data []byte, now time.Time) bool {
	block, _ := pem.Decode(data)
	if block == nil || block.Type != "CERTIFICATE" {
		return false
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	return err == nil && now.Add(certificateMargin).Before(cert.NotAfter)
}

// serveStandIn runs the stand-in: it answers Let's Encrypt's challenges on port 80, keeps a certificate for its own
// address under its state directory, and serves the platform's calls on port 443.
//
// Usage: scratch-cluster stand-in -label <run> -run <the run's IPv4> -address <this server's IPv4> -state <dir>
// [-reach-hosts <file>]
func serveStandIn(ctx context.Context, args []string, stderr io.Writer) int {
	flags := flag.NewFlagSet(standInCommand, flag.ContinueOnError)
	flags.SetOutput(stderr)
	var label, run, address, state, reachFile string
	flags.StringVar(&label, "label", "", "the run's label, whose subscription alone the stand-in enrols")
	flags.StringVar(&run, "run", "", "the run's public IPv4 address, the only one that reads the node reports")
	flags.StringVar(&address, "address", "", "this server's public IPv4 address, which its certificate names")
	flags.StringVar(&state, "state", "", "the directory that keeps the ACME account and the certificate")
	flags.StringVar(&reachFile, "reach-hosts", "", "the file of hosts the reach route serves; unset serves none")
	if err := flags.Parse(args); err != nil {
		return exitRefused
	}
	runAddr, errRun := netip.ParseAddr(run)
	ownAddr, errOwn := netip.ParseAddr(address)
	if !runLabel(label).valid() || errRun != nil || errOwn != nil || state == "" {
		fmt.Fprintln(stderr, "stand-in: -label, -run, -address and -state are each required")
		return exitRefused
	}
	hosts := reachHosts{}
	if reachFile != "" {
		var err error
		if hosts, err = readReachHostsFile(reachFile); err != nil {
			_, _ = fmt.Fprintln(stderr, "stand-in: -reach-hosts:", err)
			return exitRefused
		}
	}
	logf := func(format string, args ...any) { fmt.Fprintf(stderr, format+"\n", args...) }
	// A first line before any call lets the run tell a stand-in that never logged from a log that never reached it.
	logf("the stand-in for %s started on %s", runLabel(label).subscription(), ownAddr)
	challenges := &sync.Map{}
	go func() {
		logf("the challenge listener stopped: %v", http.ListenAndServe(":80", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if response, ok := challenges.Load(r.URL.Path); ok {
				_, _ = io.WriteString(w, response.(string))
				return
			}
			http.NotFound(w, r)
		})))
	}()
	cert, err := keptCertificate(ctx, letsEncrypt, ownAddr, state, challenges, logf)
	if err != nil {
		logf("the stand-in's certificate: %v", err)
		return exitFailed
	}
	handler := newStandIn(runLabel(label).subscription(), runAddr, logf)
	handler.setReachHosts(hosts)
	tokensFile := filepath.Join(state, "report-tokens")
	kept, err := readReportTokens(tokensFile)
	if err != nil {
		logf("the stand-in's kept report tokens: %v", err)
		return exitFailed
	}
	handler.accept(kept...)
	handler.keep = keepReportToken(tokensFile)
	reportsFile := filepath.Join(state, "reports.json")
	reports, err := readReports(reportsFile)
	if err != nil {
		logf("the stand-in's kept node reports: %v", err)
		return exitFailed
	}
	handler.restore(reports)
	handler.keepReports = keepReports(reportsFile)
	mailboxToken, err := keptToken(filepath.Join(state, mailboxTokenName))
	if err != nil {
		logf("the stand-in's mailbox token: %v", err)
		return exitFailed
	}
	handler.serveMailboxes(mailboxToken)
	pushToken, err := keptToken(filepath.Join(state, pushTokenName))
	if err != nil {
		logf("the stand-in's push token: %v", err)
		return exitFailed
	}
	arrived, keepArrivals, err := openArrivals(filepath.Join(state, arrivalsName))
	if err != nil {
		logf("the stand-in's kept telemetry counts: %v", err)
		return exitFailed
	}
	handler.serveTelemetry(pushToken, arrived, keepArrivals)
	if reachFile != "" {
		hangups := make(chan os.Signal, 1)
		signal.Notify(hangups, syscall.SIGHUP)
		go handler.followReachHosts(reachFile, hangups)
	}
	server := &http.Server{
		Addr: ":443", Handler: handler, ReadHeaderTimeout: 10 * time.Second,
		TLSConfig: &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12},
	}
	logf("serving the platform's calls for %s on https://%s", runLabel(label).subscription(), ownAddr)
	logf("the stand-in stopped: %v", server.ListenAndServeTLS("", ""))
	return exitFailed
}

// keptCertificate serves the certificate kept in dir while it lasts, else orders one for address from ca, answering its
// HTTP challenge through challenges, and keeps it, since Let's Encrypt issues few for one address a week.
func keptCertificate(ctx context.Context, ca certificateAuthority, address netip.Addr, dir string, challenges *sync.Map,
	logf func(string, ...any)) (tls.Certificate, error) {
	certFile, keyFile := filepath.Join(dir, certificateName), filepath.Join(dir, certificateKeyName)
	if kept, err := os.ReadFile(certFile); err == nil && certificateLasts(kept, time.Now()) {
		return tls.LoadX509KeyPair(certFile, keyFile)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return tls.Certificate{}, err
	}
	account, err := keptKey(filepath.Join(dir, "account.pem"))
	if err != nil {
		return tls.Certificate{}, err
	}
	o := certificateOrder{client: &acme.Client{Key: account, DirectoryURL: ca.directory}, limit: ca.stepLimit, logf: logf}
	if err := o.step(ctx, "registering the ACME account", func(ctx context.Context) error {
		if _, err := o.client.Register(ctx, &acme.Account{}, acme.AcceptTOS); err != nil && !errors.Is(err, acme.ErrAccountAlreadyExists) {
			return err
		}
		return nil
	}); err != nil {
		return tls.Certificate{}, err
	}
	var order *acme.Order
	if err := o.step(ctx, "ordering a certificate for "+address.String(), func(ctx context.Context) (err error) {
		order, err = o.client.AuthorizeOrder(ctx, acme.IPIDs(address.String()), acme.WithOrderIssuanceProfile(shortLived))
		return err
	}); err != nil {
		return tls.Certificate{}, err
	}
	for _, url := range order.AuthzURLs {
		if err := o.answerChallenge(ctx, url, address, challenges); err != nil {
			return tls.Certificate{}, err
		}
	}
	if err := o.step(ctx, "waiting for the order to be ready", func(ctx context.Context) (err error) {
		order, err = o.client.WaitOrder(ctx, order.URI)
		return err
	}); err != nil {
		return tls.Certificate{}, err
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, err
	}
	csr, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{IPAddresses: []net.IP{address.AsSlice()}}, key)
	if err != nil {
		return tls.Certificate{}, err
	}
	var chain [][]byte
	if err := o.step(ctx, "finalising the order and fetching the certificate", func(ctx context.Context) (err error) {
		chain, _, err = o.client.CreateOrderCert(ctx, order.FinalizeURL, csr, true)
		return err
	}); err != nil {
		return tls.Certificate{}, err
	}
	var certPEM []byte
	for _, der := range chain {
		certPEM = append(certPEM, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})...)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return tls.Certificate{}, err
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	if err := errors.Join(os.WriteFile(keyFile, keyPEM, 0o600), os.WriteFile(certFile, certPEM, 0o600)); err != nil {
		return tls.Certificate{}, err
	}
	logf("Let's Encrypt issued a %s certificate for %s", shortLived, address)
	return tls.X509KeyPair(certPEM, keyPEM)
}

// certificateOrder runs each call of one certificate order as a named step under the step limit.
type certificateOrder struct {
	client *acme.Client
	limit  time.Duration
	logf   func(string, ...any)
}

// step logs name before its call, so a stall shows where the order stands, and names it in the error that ends it.
func (o certificateOrder) step(ctx context.Context, name string, call func(context.Context) error) error {
	o.logf("Let's Encrypt: %s", name)
	ctx, cancel := context.WithTimeout(ctx, o.limit)
	defer cancel()
	err := call(ctx)
	switch {
	case err == nil:
		return nil
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		// The library retries a rate-limited call until the limit and then returns Let's Encrypt's last answer.
		return fmt.Errorf("the order stopped at %q after %s: %w", name, o.limit, err)
	}
	return fmt.Errorf("the order stopped at %q: %w", name, err)
}

func (o certificateOrder) answerChallenge(ctx context.Context, url string, address netip.Addr, challenges *sync.Map) error {
	var authz *acme.Authorization
	if err := o.step(ctx, "reading the authorisation", func(ctx context.Context) (err error) {
		authz, err = o.client.GetAuthorization(ctx, url)
		return err
	}); err != nil || authz.Status == acme.StatusValid {
		return err
	}
	for _, challenge := range authz.Challenges {
		if challenge.Type != "http-01" {
			continue
		}
		response, err := o.client.HTTP01ChallengeResponse(challenge.Token)
		if err != nil {
			return err
		}
		path := o.client.HTTP01ChallengePath(challenge.Token)
		challenges.Store(path, response)
		if err := o.step(ctx, "serving the HTTP challenge at "+path, func(ctx context.Context) error {
			_, err := o.client.Accept(ctx, challenge)
			return err
		}); err != nil {
			return err
		}
		if err := o.step(ctx, "waiting for Let's Encrypt to validate "+address.String(), func(ctx context.Context) error {
			_, err := o.client.WaitAuthorization(ctx, url)
			return err
		}); err != nil {
			return err
		}
		o.logf("Let's Encrypt validated %s", address)
		return nil
	}
	return errors.New("the address got no HTTP challenge from Let's Encrypt")
}

func keptKey(file string) (*ecdsa.PrivateKey, error) {
	if data, err := os.ReadFile(file); err == nil {
		block, _ := pem.Decode(data)
		if block == nil {
			return nil, fmt.Errorf("%s holds no key", file)
		}
		return x509.ParseECPrivateKey(block.Bytes)
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	der, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return nil, err
	}
	return key, os.WriteFile(file, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: der}), 0o600)
}
