package watcher

import (
	"fmt"
	"time"
)

const (
	// patient is how long a thing may stand still, which is the time Kubernetes gives a Deployment by default.
	patient = 10 * time.Minute
	// patientWithApplication is longer, since an application says nothing of how far a rollout over many nodes has come.
	patientWithApplication = 30 * time.Minute
)

// patience knows since when each thing that should move stands still, since the API server sends no event for a move
// that never comes. A nil patience waits for ever.
type patience struct {
	still map[string]stillness
	// asked is what the judgement going on has asked for, and the rest is forgotten at its end.
	asked map[string]bool
}

type stillness struct {
	progress string
	since    time.Time
	limit    time.Duration
}

func newPatience() *patience {
	return &patience{still: map[string]stillness{}, asked: map[string]bool{}}
}

// lost is whether progress has been the same for limit in every judgement since.
func (p *patience) lost(what, progress string, limit time.Duration) bool {
	if p == nil {
		return false
	}
	p.asked[what] = true
	if held, known := p.still[what]; !known || held.progress != progress {
		p.still[what] = stillness{progress: progress, since: time.Now(), limit: limit}
	}
	return time.Since(p.still[what].since) >= limit
}

// next is the time at which something may be judged otherwise although nothing happened, and nil when there is none.
func (p *patience) next() <-chan time.Time {
	var soonest time.Duration
	for what, held := range p.still {
		if !p.asked[what] {
			delete(p.still, what)
			continue
		}
		if left := held.limit - time.Since(held.since); left > 0 && (soonest == 0 || left < soonest) {
			soonest = left
		}
	}
	clear(p.asked)
	if soonest == 0 {
		return nil
	}
	return time.After(soonest)
}

func over(limit time.Duration) string {
	return fmt.Sprintf("for over %d minutes", int(limit.Minutes()))
}
