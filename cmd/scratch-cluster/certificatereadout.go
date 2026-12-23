package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"slices"
	"strings"
	"time"
)

// accessOpenLimit leaves a new jump host time to boot, and keeps one that never answers from holding up the run.
const accessOpenLimit = 5 * time.Minute

// releaseUnread says the nodes report and only the release is left to read back. The readout waits for it, since a jump
// host made while the kit still adds nodes could take a private address the kit gives one of them.
func releaseUnread(statusDetail string) bool {
	return strings.Contains(statusDetail, "does not read the release back")
}

// certificateReadout prints why each Certificate that is not Ready is not issued, over a connection it opens at its first pass.
type certificateReadout struct {
	print     func(format string, args ...any)
	open      func(context.Context) (*access, error)
	openLimit time.Duration
	api       *access
	cancel    context.CancelFunc
	last      []string
}

func newCertificateReadout(printLine func(string, ...any), open func(context.Context) (*access, error)) *certificateReadout {
	return &certificateReadout{print: printLine, open: open, openLimit: accessOpenLimit}
}

// pass prints each line the last pass did not have.
func (r *certificateReadout) pass(ctx context.Context) {
	lines := r.read(ctx)
	for _, line := range lines {
		if !slices.Contains(r.last, line) {
			r.print("%s", line)
		}
	}
	r.last = lines
}

func (r *certificateReadout) read(ctx context.Context) []string {
	if err := r.connect(ctx); err != nil {
		return []string{"reaching the cluster's API to read its Certificates failed: " + withoutAddresses(err)}
	}
	lines, err := unissuedLines(ctx, r.api)
	if err != nil {
		lines = append(lines, withoutAddresses(err))
	}
	if broken := (*url.Error)(nil); errors.As(err, &broken) {
		r.close()
	}
	return lines
}

// connect bounds the opening with a cancel rather than a deadline, since the tunnel lives as long as its context.
func (r *certificateReadout) connect(ctx context.Context) error {
	if r.api != nil {
		return nil
	}
	ctx, cancel := context.WithCancel(ctx)
	limit := time.AfterFunc(r.openLimit, cancel)
	defer limit.Stop()
	api, err := r.open(ctx)
	if err != nil {
		cancel()
		return err
	}
	r.api, r.cancel = api, cancel
	return nil
}

func (r *certificateReadout) close() {
	if r.api == nil {
		return
	}
	r.api.close()
	r.cancel()
	r.api = nil
}

// withoutAddresses is err's text on one line, with a failed request's URL and socket addresses left out, since those
// name the workstation.
func withoutAddresses(err error) string {
	text := err.Error()
	var request *url.Error
	if errors.As(err, &request) {
		text = strings.ReplaceAll(text, request.Error(), unaddressed(request).Error())
	}
	return oneLine(text)
}

// unaddressed is the cause inside a failed request or socket call, without the URL and the two addresses around it.
func unaddressed(err error) error {
	var request *url.Error
	if errors.As(err, &request) {
		err = request.Err
	}
	var socket *net.OpError
	if errors.As(err, &socket) {
		err = socket.Err
	}
	return err
}

func oneLine(text string) string { return strings.Join(strings.Fields(text), " ") }

// issuanceObject holds what the readout takes from a Certificate, a CertificateRequest, an Order or a Challenge. The
// spec's token, key and URLs are read only to blank them out of a Challenge's reason, which can quote them.
type issuanceObject struct {
	Metadata struct {
		Namespace         string `json:"namespace"`
		Name              string `json:"name"`
		UID               string `json:"uid"`
		CreationTimestamp string `json:"creationTimestamp"`
		OwnerReferences   []struct {
			UID string `json:"uid"`
		} `json:"ownerReferences"`
	} `json:"metadata"`
	Spec struct {
		Type             string `json:"type"`
		Token            string `json:"token"`
		Key              string `json:"key"`
		URL              string `json:"url"`
		AuthorizationURL string `json:"authorizationURL"`
	} `json:"spec"`
	Status struct {
		Conditions []struct {
			Type    string `json:"type"`
			Status  string `json:"status"`
			Reason  string `json:"reason"`
			Message string `json:"message"`
		} `json:"conditions"`
		LastFailureTime        string `json:"lastFailureTime"`
		FailedIssuanceAttempts int    `json:"failedIssuanceAttempts"`
		State                  string `json:"state"`
		Reason                 string `json:"reason"`
		FailureTime            string `json:"failureTime"`
		Presented              bool   `json:"presented"`
		Processing             bool   `json:"processing"`
	} `json:"status"`
}

func (o issuanceObject) name() string { return o.Metadata.Namespace + "/" + o.Metadata.Name }

func (o issuanceObject) ready() bool {
	for _, c := range o.Status.Conditions {
		if c.Type == "Ready" {
			return c.Status == "True"
		}
	}
	return false
}

func (o issuanceObject) conditionLines(kind string) []string {
	var lines []string
	for _, c := range o.Status.Conditions {
		lines = append(lines, fmt.Sprintf("%s %s: %s is %s, %s: %s", kind, o.name(), c.Type, c.Status, c.Reason, oneLine(c.Message)))
	}
	return lines
}

func (o issuanceObject) certificateLines() []string {
	lines := o.conditionLines("Certificate")
	if o.Status.LastFailureTime != "" {
		lines = append(lines, fmt.Sprintf("Certificate %s: failed attempts %d, the last at %s", o.name(), o.Status.FailedIssuanceAttempts, o.Status.LastFailureTime))
	}
	return lines
}

func (o issuanceObject) orderLine() string {
	line := fmt.Sprintf("Order %s: state %s", o.name(), o.Status.State)
	if o.Status.FailureTime != "" {
		line += ", failed at " + o.Status.FailureTime
	}
	return withReason(line, o.Status.Reason)
}

func (o issuanceObject) challengeLine() string {
	line := fmt.Sprintf("Challenge %s: %s, state %s, presented %t, processing %t",
		o.name(), o.Spec.Type, o.Status.State, o.Status.Presented, o.Status.Processing)
	reason := o.Status.Reason
	// The key starts with the token, so it is blanked first.
	for _, hidden := range [][2]string{{o.Spec.Key, "<key>"}, {o.Spec.Token, "<token>"},
		{o.Spec.AuthorizationURL, "<authorization URL>"}, {o.Spec.URL, "<challenge URL>"}} {
		if hidden[0] != "" {
			reason = strings.ReplaceAll(reason, hidden[0], hidden[1])
		}
	}
	return withReason(line, reason)
}

func withReason(line, reason string) string {
	if reason == "" {
		return line
	}
	return line + ": " + oneLine(reason)
}

// unissuedLines follows each Certificate that is not Ready down to its Challenges, and returns what it read before a
// read that failed beside the error.
func unissuedLines(ctx context.Context, api *access) ([]string, error) {
	certificates, err := issuanceObjects(ctx, api, "cert-manager.io", "Certificates")
	if err != nil {
		return nil, err
	}
	unissued := slices.DeleteFunc(certificates, issuanceObject.ready)
	if len(unissued) == 0 {
		return nil, nil
	}
	var lines []string
	for _, c := range unissued {
		lines = append(lines, c.certificateLines()...)
	}

	requests, err := issuanceObjects(ctx, api, "cert-manager.io", "CertificateRequests")
	if err != nil {
		return lines, err
	}
	var newest []issuanceObject
	for _, c := range unissued {
		owned := ownedBy(requests, c)
		if len(owned) == 0 {
			lines = append(lines, fmt.Sprintf("Certificate %s: no CertificateRequest yet", c.name()))
			continue
		}
		request := slices.MaxFunc(owned, func(a, b issuanceObject) int {
			return strings.Compare(a.Metadata.CreationTimestamp, b.Metadata.CreationTimestamp)
		})
		newest = append(newest, request)
		lines = append(lines, request.conditionLines("CertificateRequest")...)
	}
	if len(newest) == 0 {
		return lines, nil
	}
	below, err := orderLines(ctx, api, newest)
	return append(lines, below...), err
}

func orderLines(ctx context.Context, api *access, requests []issuanceObject) ([]string, error) {
	orders, err := issuanceObjects(ctx, api, "acme.cert-manager.io", "Orders")
	if err != nil {
		return nil, err
	}
	var lines []string
	var placed []issuanceObject
	for _, request := range requests {
		owned := ownedBy(orders, request)
		if len(owned) == 0 {
			lines = append(lines, fmt.Sprintf("CertificateRequest %s: no Order", request.name()))
		}
		for _, order := range owned {
			lines = append(lines, order.orderLine())
		}
		placed = append(placed, owned...)
	}
	if len(placed) == 0 {
		return lines, nil
	}

	challenges, err := issuanceObjects(ctx, api, "acme.cert-manager.io", "Challenges")
	if err != nil {
		return lines, err
	}
	for _, order := range placed {
		for _, challenge := range ownedBy(challenges, order) {
			lines = append(lines, challenge.challengeLine())
		}
	}
	return lines, nil
}

func issuanceObjects(ctx context.Context, api *access, group, kind string) ([]issuanceObject, error) {
	var list struct {
		Items []issuanceObject `json:"items"`
	}
	if err := api.get(ctx, "/apis/"+group+"/v1/"+strings.ToLower(kind), &list); err != nil {
		return nil, fmt.Errorf("reading the cluster's %s failed: %w", kind, err)
	}
	return list.Items, nil
}

func ownedBy(objects []issuanceObject, owner issuanceObject) []issuanceObject {
	var owned []issuanceObject
	for _, o := range objects {
		for _, reference := range o.Metadata.OwnerReferences {
			if reference.UID == owner.Metadata.UID {
				owned = append(owned, o)
			}
		}
	}
	return owned
}
