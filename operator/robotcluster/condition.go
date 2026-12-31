package robotcluster

import (
	"slices"
	"strings"

	"github.com/mitstack-eu/block-kit/contract"
)

// condition is one thing wrong with a cluster that stands, which reads it down when down is set and degraded otherwise.
type condition struct {
	cause, detail string
	down          bool
}

// nameConditions puts found on obs under the first cause that reads the cluster down, else under the first of them.
// Every other cause goes ahead of the details, since the platform keeps a status line's first 300 bytes alone.
func nameConditions(obs *contract.Observation, found []condition) {
	if len(found) == 0 {
		return
	}
	first := max(0, slices.IndexFunc(found, func(c condition) bool { return c.down }))
	lead := found[first]
	var others []string
	details := []string{lead.detail}
	for i, c := range found {
		if i != first {
			others, details = append(others, c.cause), append(details, c.detail)
		}
	}
	detail := strings.Join(details, "; ")
	if len(others) > 0 {
		detail = "also " + strings.Join(others, ", and ") + ". " + detail
	}
	if lead.down {
		obs.Unhealthy = &contract.Unhealthy{Cause: lead.cause, Detail: detail}
		return
	}
	obs.Degraded = &contract.Degraded{Cause: lead.cause, Detail: detail}
}
