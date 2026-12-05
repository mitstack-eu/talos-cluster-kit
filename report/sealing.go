package report

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/mitstack-eu/talos-cluster-kit/internal/check"
)

// SealingCertificate is the Sealed Secrets certificate the report of subscription's cluster carries, nil when it
// carries none, and an error for a report of another subscription or of none, since a token is sealed only to the
// certificate of the cluster it is for.
func (r Read) SealingCertificate(subscription string) ([]byte, error) {
	var b struct {
		SubscriptionID     string  `json:"subscriptionId"`
		SealingCertificate *string `json:"sealingCertificate"`
	}
	if err := json.Unmarshal(r.Body, &b); err != nil {
		return nil, fmt.Errorf("the node report cannot be read: %w", err)
	}
	if b.SubscriptionID == "" {
		return nil, errors.New("the node report names no subscription, so its Sealed Secrets certificate is no cluster's")
	}
	if b.SubscriptionID != subscription {
		return nil, fmt.Errorf("the node report is of subscription %s, not %s, so its Sealed Secrets certificate is not this cluster's", b.SubscriptionID, subscription)
	}
	if b.SealingCertificate == nil {
		return nil, nil
	}
	cert := []byte(*b.SealingCertificate)
	if err := check.PEMCertificate(cert); err != nil {
		return nil, fmt.Errorf("the node report's Sealed Secrets certificate: %w", err)
	}
	return cert, nil
}

// SealingCertificateUnread is why the report of subscription's cluster carries no Sealed Secrets certificate, and empty
// when it gives no reason or is a report of another subscription.
func (r Read) SealingCertificateUnread(subscription string) string {
	var b struct {
		SubscriptionID string `json:"subscriptionId"`
		Unread         string `json:"sealingCertificateUnread"`
	}
	if json.Unmarshal(r.Body, &b) != nil || b.SubscriptionID != subscription {
		return ""
	}
	return b.Unread
}
