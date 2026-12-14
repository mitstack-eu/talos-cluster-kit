// Package robotworker is the rescue script that reads a dedicated server's hardware and writes talos-cluster-kit's
// metal image onto it, with the arguments a helper hands it.
package robotworker

import (
	_ "embed"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"regexp"
	"strconv"
)

//go:embed scripts/rescue.sh
var rescueScript []byte

const (
	// StatusCardChanged is the write's exit when the server's card is not the one the image was built for.
	StatusCardChanged = 65
	// StatusImageServerSilent is the write's exit when the image server gave no answer before it touched a disk.
	StatusImageServerSilent = 75
)

var pinRe = regexp.MustCompile(`^sha256//[A-Za-z0-9+/]{43}=$`)

// Script is the rescue script the helper runs on the dedicated server.
func Script() []byte { return rescueScript }

// ReadArgs are the arguments of the hardware read.
func ReadArgs() []string { return []string{"read"} }

// Write is what the write needs: the vSwitch VLAN, the worker's address on it, the image server it streams from and
// the card the image was built for.
type Write struct {
	VLAN        int
	Address     netip.Prefix
	ImageServer netip.Addr
	Port        int
	Pin         string
	MAC         net.HardwareAddr
}

// WriteArgs are the arguments of the write, whose vSwitch gateway is the first address of the worker's subnet.
func WriteArgs(w Write) ([]string, error) {
	var errs []error
	if w.VLAN < 1 || w.VLAN > 4095 {
		errs = append(errs, fmt.Errorf("VLAN %d is no VLAN id", w.VLAN))
	}
	if !w.Address.IsValid() || !w.Address.Addr().Is4() {
		errs = append(errs, fmt.Errorf("%q is no IPv4 address with its prefix", w.Address))
	}
	if !w.ImageServer.Is4() {
		errs = append(errs, fmt.Errorf("image server %q is no IPv4 address", w.ImageServer))
	}
	if w.Port < 1 || w.Port > 65535 {
		errs = append(errs, fmt.Errorf("port %d is no TCP port", w.Port))
	}
	if !pinRe.MatchString(w.Pin) {
		errs = append(errs, fmt.Errorf("%q is no SHA-256 key pin", w.Pin))
	}
	if len(w.MAC) != 6 {
		errs = append(errs, fmt.Errorf("%q is no card address", w.MAC))
	}
	if err := errors.Join(errs...); err != nil {
		return nil, fmt.Errorf("the write's arguments: %w", err)
	}
	gateway := w.Address.Masked().Addr().Next()
	return []string{"write", strconv.Itoa(w.VLAN), w.Address.String(), gateway.String(), w.ImageServer.String(),
		strconv.Itoa(w.Port), w.Pin, w.MAC.String()}, nil
}
