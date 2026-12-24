// Command run-with-lease runs a program only while this pod holds a Lease, so of several instances one acts and another
// takes over once that one is gone.
//
// Usage: run-with-lease --lease <namespace>/<name> [--health <port> --program <url>] [--forward <port>,...]
//
//	[--replaces <pod>] -- <program> [argument ...]
//
// POD_NAME names the pod, and POD_IP is its address. --health answers a probe on <port>: well while the instance waits,
// and as the program at <url> answers once it runs. --forward passes a call to a port of the waiting instance on to the
// active one. --replaces waits until the named pod of the Lease's namespace is gone, since that pod takes no Lease. It
// exists because some controllers have no election of their own, and two instances of them must not act at once.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/watch"
	coordinationv1client "k8s.io/client-go/kubernetes/typed/coordination/v1"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	watchtools "k8s.io/client-go/tools/watch"
)

const (
	exitFailed = 1
	// exitSignalled is what a shell adds to the number of the signal that ended a program.
	exitSignalled = 128
)

// timing bounds each step of holding the Lease, where request, retry, renew and stop together must fit in lease so that
// a program that lost it is gone before another starts.
type timing struct{ lease, renew, retry, request, stop time.Duration }

// standard outlasts the API server moving to another control-plane node.
var standard = timing{lease: 30 * time.Second, renew: 15 * time.Second, retry: 3 * time.Second, request: 5 * time.Second, stop: 4 * time.Second}

type settings struct {
	namespace, lease string
	pod, address     string
	health, program  string
	forward          []string
	replaces         string
	timing           timing
	command          []string
}

func main() {
	log.SetFlags(log.LstdFlags | log.LUTC)
	code, err := start(os.Args[1:])
	if err != nil {
		log.Print(err)
	}
	os.Exit(code)
}

func start(args []string) (int, error) {
	s, err := parse(args)
	if err != nil {
		return exitFailed, err
	}
	config, err := rest.InClusterConfig()
	if err != nil {
		return exitFailed, fmt.Errorf("reading the pod's service account: %w", err)
	}
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGTERM, syscall.SIGINT, syscall.SIGHUP, syscall.SIGQUIT)
	return s.run(config, signals)
}

func parse(args []string) (settings, error) {
	s := settings{pod: os.Getenv("POD_NAME"), address: os.Getenv("POD_IP"), timing: standard}
	var lease, forward string
	flags := flag.NewFlagSet("run-with-lease", flag.ContinueOnError)
	flags.StringVar(&lease, "lease", "", "the Lease to hold, as namespace/name")
	flags.StringVar(&s.health, "health", "", "the port that answers the pod's probes")
	flags.StringVar(&s.program, "program", "", "the URL the program answers its own probes at")
	flags.StringVar(&forward, "forward", "", "the ports, comma separated, whose calls a waiting instance passes on")
	flags.StringVar(&s.replaces, "replaces", "", "the pod that must be gone first")
	if err := flags.Parse(args); err != nil {
		return settings{}, err
	}
	var named bool
	s.namespace, s.lease, named = strings.Cut(lease, "/")
	if forward != "" {
		s.forward = strings.Split(forward, ",")
	}
	s.command = flags.Args()
	switch {
	case !named || s.namespace == "" || s.lease == "":
		return settings{}, fmt.Errorf("--lease %q names no namespace/name", lease)
	case s.pod == "":
		return settings{}, errors.New("POD_NAME is empty, and two instances of one name would hold the Lease together")
	case len(s.forward) > 0 && s.address == "":
		return settings{}, errors.New("POD_IP is empty, so no waiting instance could pass a call on to this one")
	case s.health != "" && s.program == "":
		return settings{}, errors.New("--health needs --program, the URL that tells how the program is")
	case len(s.command) == 0:
		return settings{}, errors.New("no program follows --")
	}
	return s, nil
}

func (s settings) identity() string { return s.pod + "_" + s.address }

// run holds the Lease and runs the program under it, and returns the program's exit code.
func (s settings) run(config *rest.Config, signals <-chan os.Signal) (int, error) {
	bounded := rest.CopyConfig(config)
	bounded.Timeout = s.timing.request
	leases, err := coordinationv1client.NewForConfig(bounded)
	if err != nil {
		return exitFailed, fmt.Errorf("making a client for the Lease: %w", err)
	}
	var active atomic.Bool
	if s.health != "" {
		stopHealth, err := s.serveHealth(&active)
		if err != nil {
			return exitFailed, err
		}
		defer stopHealth()
	}
	if s.replaces != "" {
		gone, err := s.awaitGone(config, signals) // A request's bound would cut its watch.
		if !gone {
			return codeOf(err), err
		}
	}

	lock := &resourcelock.LeaseLock{LeaseMeta: metav1.ObjectMeta{Namespace: s.namespace, Name: s.lease}, Client: leases,
		LockConfig: resourcelock.ResourceLockConfig{Identity: s.identity()}}
	taken, ended := make(chan struct{}), make(chan struct{})
	elector, err := leaderelection.NewLeaderElector(leaderelection.LeaderElectionConfig{
		Lock: lock, LeaseDuration: s.timing.lease, RenewDeadline: s.timing.renew, RetryPeriod: s.timing.retry,
		// The elector's own ReleaseOnCancel frees the Lease before the program has stopped.
		ReleaseOnCancel: false,
		Callbacks: leaderelection.LeaderCallbacks{
			OnStartedLeading: func(context.Context) { close(taken) },
			OnStoppedLeading: func() {},
		},
	})
	if err != nil {
		return exitFailed, fmt.Errorf("preparing to hold the Lease %s/%s: %w", s.namespace, s.lease, err)
	}
	stopForward, err := s.passOn(elector)
	if err != nil {
		return exitFailed, err
	}
	defer stopForward()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		defer close(ended)
		elector.Run(ctx)
	}()

	code, lost := 0, false
	select {
	case <-signals:
	case <-taken:
		stopForward()
		active.Store(true)
		code, lost, err = s.supervise(signals, ended)
	}
	if lost {
		return exitFailed, errors.Join(err, fmt.Errorf("the Lease %s/%s was not renewed in %s, so the program was stopped", s.namespace, s.lease, s.timing.renew))
	}
	cancel()
	<-ended
	s.free(lock)
	return code, err
}

func codeOf(err error) int {
	if err != nil {
		return exitFailed
	}
	return 0
}

// supervise runs the program until it ends, stopping it once lost closes, and returns its exit code and whether the
// Lease was lost under it.
func (s settings) supervise(signals <-chan os.Signal, lost <-chan struct{}) (code int, wasLost bool, err error) {
	program := exec.Command(s.command[0], s.command[1:]...)
	program.Stdout, program.Stderr = os.Stdout, os.Stderr
	// A group of its own lets a signal reach what the program started too, which would otherwise act on after it.
	program.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := program.Start(); err != nil {
		return exitFailed, false, fmt.Errorf("starting %s: %w", s.command[0], err)
	}
	tell := func(sig syscall.Signal) {
		if err := syscall.Kill(-program.Process.Pid, sig); err != nil && !errors.Is(err, syscall.ESRCH) {
			log.Printf("sending %s to %s: %v", sig, s.command[0], err)
		}
	}
	done := make(chan error, 1)
	go func() { done <- program.Wait() }()
	var tooLong <-chan time.Time
	for {
		select {
		case sig := <-signals:
			tell(sig.(syscall.Signal))
		case <-lost:
			lost, wasLost = nil, true
			tell(syscall.SIGTERM)
			tooLong = time.After(s.timing.stop)
		case <-tooLong:
			tell(syscall.SIGKILL)
		case err := <-done:
			tell(syscall.SIGKILL)
			code, err := exitCode(err)
			return code, wasLost, err
		}
	}
}

func exitCode(err error) (int, error) {
	var exit *exec.ExitError
	if err == nil {
		return 0, nil
	}
	if !errors.As(err, &exit) {
		return exitFailed, fmt.Errorf("waiting for the program: %w", err)
	}
	if status, ok := exit.Sys().(syscall.WaitStatus); ok && status.Signaled() {
		return exitSignalled + int(status.Signal()), nil
	}
	return exit.ExitCode(), nil
}

// free gives the Lease up where this instance still holds it, so the next one need not wait for its expiry.
func (s settings) free(lock *resourcelock.LeaseLock) {
	ctx, cancel := context.WithTimeout(context.Background(), s.timing.renew)
	defer cancel()
	record, _, err := lock.Get(ctx)
	if err == nil && record.HolderIdentity == s.identity() {
		now := metav1.Now()
		err = lock.Update(ctx, resourcelock.LeaderElectionRecord{LeaseDurationSeconds: 1, AcquireTime: now, RenewTime: now, LeaderTransitions: record.LeaderTransitions})
	}
	if err != nil && !apierrors.IsNotFound(err) {
		log.Printf("the next instance waits for the Lease %s/%s to expire, since freeing it failed: %v", s.namespace, s.lease, err)
	}
}

// awaitGone waits until the API server tells that the pod this one replaces is gone, and reports false once a signal ends
// the wait.
func (s settings) awaitGone(config *rest.Config, signals <-chan os.Signal) (bool, error) {
	client, err := corev1client.NewForConfig(config)
	if err != nil {
		return false, fmt.Errorf("making a client for the pod %s: %w", s.replaces, err)
	}
	replaced := cache.NewListWatchFromClient(client.RESTClient(), "pods", s.namespace, fields.OneTermEqualSelector(metav1.ObjectNameField, s.replaces))
	absent := func(pods cache.Store) (bool, error) { return len(pods.List()) == 0, nil }
	deleted := func(event watch.Event) (bool, error) { return event.Type == watch.Deleted, nil }
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	gone := make(chan error, 1)
	log.Printf("waiting for the pod %s/%s to be gone", s.namespace, s.replaces)
	go func() {
		_, err := watchtools.UntilWithSync(ctx, replaced, &corev1.Pod{}, absent, deleted)
		gone <- err
	}()
	select {
	case <-signals:
		return false, nil
	case err := <-gone:
		if err != nil {
			return false, fmt.Errorf("waiting for the pod %s/%s to be gone: %w", s.namespace, s.replaces, err)
		}
		return true, nil
	}
}

// serveHealth answers the pod's probes until the function it returns is called.
func (s settings) serveHealth(active *atomic.Bool) (stop func(), err error) {
	program, err := url.Parse(s.program)
	if err != nil {
		return nil, fmt.Errorf("--program: %w", err)
	}
	l, err := net.Listen("tcp", ":"+s.health)
	if err != nil {
		return nil, fmt.Errorf("listening for the pod's probes: %w", err)
	}
	asProgram := httputil.NewSingleHostReverseProxy(program)
	server := &http.Server{ReadHeaderTimeout: s.timing.request, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if active.Load() {
			asProgram.ServeHTTP(w, r)
		}
	})}
	go func() { _ = server.Serve(l) }()
	return func() { _ = server.Close() }, nil
}

// passOn passes each connection to a forwarded port on to the instance that holds the Lease, until the function it
// returns is called and leaves the ports to the program.
func (s settings) passOn(elector *leaderelection.LeaderElector) (stop func(), err error) {
	var listeners []net.Listener
	stop = func() {
		for _, l := range listeners {
			_ = l.Close()
		}
	}
	for _, port := range s.forward {
		l, err := net.Listen("tcp", net.JoinHostPort(s.address, port))
		if err != nil {
			stop()
			return nil, fmt.Errorf("listening for the active instance: %w", err)
		}
		listeners = append(listeners, l)
		go func() {
			for {
				conn, err := l.Accept()
				if err != nil {
					return
				}
				go s.relay(conn, elector.GetLeader(), port)
			}
		}()
	}
	return stop, nil
}

func (s settings) relay(conn net.Conn, holder, port string) {
	defer func() { _ = conn.Close() }()
	_, address, _ := strings.Cut(holder, "_")
	if address == "" || address == s.address {
		return
	}
	active, err := net.DialTimeout("tcp", net.JoinHostPort(address, port), s.timing.request)
	if err != nil {
		log.Printf("passing a call on to %s: %v", holder, err)
		return
	}
	defer func() { _ = active.Close() }()
	go func() {
		_, _ = io.Copy(active, conn)
		_ = active.(*net.TCPConn).CloseWrite()
	}()
	_, _ = io.Copy(conn, active)
}
