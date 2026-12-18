package controlplane

import (
	"context"
	"fmt"
	"strings"
	"time"
)

// CauseKubeletUnverified is the cause a plane reads unhealthy with while the newest node report reads a kubelet serving
// a certificate the cluster's authority does not verify, true whether or not the API servers verify kubelets yet, word
// for word as the catalogue type lists it under failures.
const CauseKubeletUnverified = "a node's kubelet serves a certificate the cluster's authority does not verify, so an API server that checks kubelet certificates cannot read that node's logs or run commands on it, and one that does not check them yet starts checking only once every kubelet reads verified; the detail names each node and why, so check that the node's serving certificate request was approved"

// kubeletsUnverified names each node the newest node report reads serving a kubelet certificate the cluster's
// authority does not verify, and nothing for a report from before the kit read the kubelets.
func (p Plane) kubeletsUnverified(ctx context.Context) (cause, detail string, err error) {
	if p.ReadReport == nil {
		return "", "", nil
	}
	read, err := p.ReadReport(ctx, time.Time{})
	if err != nil || read == nil {
		return "", "", err
	}
	unverified, err := read.UnverifiedKubelets()
	if err != nil || len(unverified) == 0 {
		return "", "", err
	}
	var named []string
	for _, k := range unverified {
		named = append(named, fmt.Sprintf("%s: %s", k.Name, k.Reason))
	}
	return CauseKubeletUnverified, fmt.Sprintf("the node report read at %s: %s", stampOf(read.At), strings.Join(named, "; ")), nil
}
