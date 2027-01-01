package robotcluster

import (
	"slices"
	"strings"

	"github.com/mitstack-eu/block-kit/contract"
)

type condition struct {
	cause, detail string
	down          bool
}

const (
	// shownBytes is the most of a cause and its detail the platform keeps.
	shownBytes = 300
	// leadDetailBytes is the start of a down cause's detail that has to stay among them, since it says what failed.
	leadDetailBytes = 80
)

func nameConditions(obs *contract.Observation, found []condition) {
	if len(found) == 0 {
		return
	}
	first := max(0, slices.IndexFunc(found, func(c condition) bool { return c.down }))
	lead := found[first]
	var causes, details []string
	for i, c := range found {
		if i != first {
			causes, details = append(causes, c.cause), append(details, c.detail)
		}
	}
	detail := lead.detail
	if len(causes) > 0 {
		also, rest := "also "+strings.Join(causes, ", and ")+". ", strings.Join(details, "; ")
		if lead.down && len(lead.cause+": "+also)+leadDetailBytes > shownBytes {
			detail = lead.detail + "; " + also + rest
		} else {
			detail = also + lead.detail + "; " + rest
		}
	}
	if lead.down {
		obs.Unhealthy = &contract.Unhealthy{Cause: lead.cause, Detail: detail}
		return
	}
	obs.Degraded = &contract.Degraded{Cause: lead.cause, Detail: detail}
}
