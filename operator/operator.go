// Package operator holds the start-up and the request reads every Talos cluster operator built on block-kit shares.
package operator

import (
	"context"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/block-kit/helpers/egressforward"
	"github.com/mitstack-eu/block-kit/helpers/sender"
	"github.com/mitstack-eu/block-kit/webhook"
)

const (
	defaultListenAddr = ":8080"
	logBufferLines    = 500
	readHeaderTimeout = 10 * time.Second
)

type ConfigFunc func(jwksURL string, logs *webhook.LogBuffer) handler.Config

type RoutesFunc func(hook http.HandlerFunc) *http.ServeMux

type Settings struct {
	JWKSURL string
	Addr    string
}

// ReadSettings refuses a start without MITSTACK_JWKS_URL, and listens on LISTEN_ADDR or port 8080.
func ReadSettings(getenv func(string) string) (Settings, error) {
	s := Settings{JWKSURL: getenv("MITSTACK_JWKS_URL"), Addr: getenv("LISTEN_ADDR")}
	if s.JWKSURL == "" {
		return Settings{}, errors.New("MITSTACK_JWKS_URL is required: the trust boundary resolves mitstack's signing key from it")
	}
	if s.Addr == "" {
		s.Addr = defaultListenAddr
	}
	return s, nil
}

// NewServer bounds the time a client may take to send its request's headers.
func NewServer(addr string, mux http.Handler) *http.Server {
	return &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: readHeaderTimeout}
}

// Main serves the operator until its server stops, fetching its jobs from the platform as well once the copy holds an enrolment, and /logs serves only what passes through the standard logger.
func Main(config ConfigFunc, routes RoutesFunc) {
	settings, err := ReadSettings(os.Getenv)
	if err != nil {
		log.Fatal(err)
	}
	logs := webhook.NewLogBuffer(logBufferLines)
	log.SetOutput(io.MultiWriter(os.Stderr, logs.Writer()))

	// The forwarder starts before any call out, since Go's standard client reads its proxy settings once.
	if _, err := egressforward.Start(context.Background(), log.Default()); err != nil {
		log.Fatalf("starting the egress forwarder: %v", err)
	}

	h, err := handler.New(config(settings.JWKSURL, logs))
	if err != nil {
		log.Fatalf("building the lifecycle handler: %v", err)
	}

	mux := routes(h.Serve)
	srv := NewServer(settings.Addr, mux)
	listener, err := net.Listen("tcp", settings.Addr)
	if err != nil {
		log.Fatalf("listening on %s: %v", settings.Addr, err)
	}
	log.Printf("operator listening on %s", settings.Addr)
	go runSender(mux, h)
	if err := srv.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("serving: %v", err)
	}
}

// runSender returns at once for a copy with no enrolment, and a copy whose sender stops keeps answering the platform's calls.
func runSender(mux http.Handler, release sender.ReleaseNamer) {
	cfg := sender.ConfigFromEnv(os.Getenv)
	// The sender takes the release only from a handler that names one, and mux names none.
	cfg.BlockID, cfg.Version = release.Release()
	if err := sender.Run(context.Background(), mux, cfg); err != nil {
		log.Printf("the sender stopped, so this copy fetches no job until it restarts and answers only the platform's calls: %v", err)
	}
}
