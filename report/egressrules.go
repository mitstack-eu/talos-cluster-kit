package report

import (
	"errors"
	"time"
)

// EgressRules are the names and rules of a block framework that the egress code decides by, which the program that
// runs it hands in, since this module requires no block framework.
type EgressRules struct {
	// CopyLabel is the label a copy's service account carries, holding its block's id.
	CopyLabel string
	// GuardOnlyLabel and GuardOnlyValue mark a namespace whose pods reach out through the egress guard alone.
	GuardOnlyLabel, GuardOnlyValue string
	// CheckBlockID refuses a value that is no block id.
	CheckBlockID func(id string) error
	// IsReachHost reports whether a copy may reach host on port.
	IsReachHost func(host string, port int) bool
	// ReachHold is how long the platform's reach route holds a fetch whose after names the current version.
	ReachHold time.Duration
}

// check refuses rules missing any name or rule, so a missing one stops the caller instead of opening a path.
func (r EgressRules) check() error {
	var missing []error
	for _, gap := range []struct {
		absent bool
		what   string
	}{
		{r.CopyLabel == "", "no copy label"},
		{r.GuardOnlyLabel == "", "no guard-only namespace label"},
		{r.GuardOnlyValue == "", "no guard-only namespace value"},
		{r.CheckBlockID == nil, "no block-id check"},
		{r.IsReachHost == nil, "no reach-host rule"},
		{r.ReachHold <= 0, "no reach hold"},
	} {
		if gap.absent {
			missing = append(missing, errors.New("the egress rules name "+gap.what))
		}
	}
	return errors.Join(missing...)
}
