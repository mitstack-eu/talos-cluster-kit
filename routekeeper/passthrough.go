package routekeeper

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net"
	"net/http"
	"net/netip"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/components"
)

const (
	// answerTimeout bounds the connection and the TLS handshake that show a gateway passes a call on.
	answerTimeout = 5 * time.Second
	callTimeout   = 10 * time.Second
	// watchLength ends a watch whose connection stands, since a gateway that lost its own way out keeps it open.
	watchLength = time.Minute
)

// keepAlive drops the connection to a gateway that went silent within about fifteen seconds.
var keepAlive = net.KeepAliveConfig{Enable: true, Idle: 5 * time.Second, Interval: 5 * time.Second, Count: 2}

// Passthrough is the port on which each gateway passes connections on to Hetzner's Cloud API. TLS runs end to end, so
// a gateway sees no token, and nil Roots are the system's.
type Passthrough struct {
	Port  int
	Roots *x509.CertPool
}

// Answers returns nil once the server behind the gateway's port proved with its certificate to be Hetzner's Cloud API.
func (p Passthrough) Answers(ctx context.Context, gateway netip.Addr) error {
	conn, err := p.connect(ctx, gateway)
	if err != nil {
		return err
	}
	// The handshake is the whole answer, so a close the other side cut short takes nothing from it.
	_ = conn.Close()
	return nil
}

// Watch returns once the gateway drops a connection held open through it, or after watchLength.
func (p Passthrough) Watch(ctx context.Context, gateway netip.Addr) {
	conn, err := p.connect(ctx, gateway)
	if err != nil {
		return
	}
	defer conn.Close()
	defer context.AfterFunc(ctx, func() { _ = conn.Close() })()
	if err := conn.SetReadDeadline(time.Now().Add(watchLength)); err != nil {
		return
	}
	_, _ = conn.Read(make([]byte, 1))
}

// Client sends each call through the gateway, whatever address the called name has.
func (p Passthrough) Client(gateway netip.Addr) *http.Client {
	return &http.Client{Timeout: callTimeout, Transport: &http.Transport{
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return p.dialer().DialContext(ctx, network, p.address(gateway))
		},
		TLSClientConfig: p.tls(),
		// Each move makes its own client, so no connection may outlive its call.
		DisableKeepAlives: true,
	}}
}

func (p Passthrough) connect(ctx context.Context, gateway netip.Addr) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, answerTimeout)
	defer cancel()
	dialer := tls.Dialer{NetDialer: p.dialer(), Config: p.tls()}
	return dialer.DialContext(ctx, "tcp", p.address(gateway))
}

func (p Passthrough) dialer() *net.Dialer {
	return &net.Dialer{Timeout: answerTimeout, KeepAliveConfig: keepAlive}
}

func (p Passthrough) tls() *tls.Config {
	return &tls.Config{ServerName: components.CloudAPIHost, RootCAs: p.Roots, MinVersion: tls.VersionTLS12}
}

func (p Passthrough) address(gateway netip.Addr) string {
	return netip.AddrPortFrom(gateway, uint16(p.Port)).String()
}
