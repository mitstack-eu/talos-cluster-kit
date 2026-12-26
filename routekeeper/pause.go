package routekeeper

import (
	"fmt"
	"net/http"
	"strconv"
	"time"
)

// A refusal holds the keeper back for firstPause, doubled by each refusal in a row up to longestPause, since Hetzner
// refills its hourly allowance one call at a time while its reset names when the whole allowance is back.
const (
	firstPause   = 10 * time.Second
	longestPause = 10 * time.Minute
)

// Pause holds back every call of one token once Hetzner refused one for its rate limit.
type Pause struct {
	Now func() time.Time

	length time.Duration
	until  time.Time
}

// Client is c with no call sent before the pause ends.
func (p *Pause) Client(c *http.Client) *http.Client {
	pausing := *c
	pausing.Transport = pausedTransport{p, c.Transport}
	return &pausing
}

type pausedTransport struct {
	*Pause
	next http.RoundTripper
}

func (t pausedTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if t.Now().Before(t.until) {
		if r.Body != nil {
			_ = r.Body.Close()
		}
		return nil, t.refusal()
	}
	response, err := t.next.RoundTrip(r)
	if err != nil {
		return nil, err
	}
	if response.StatusCode != http.StatusTooManyRequests {
		t.length = 0
		return response, nil
	}
	_ = response.Body.Close()
	t.extend(response.Header.Get("RateLimit-Reset"))
	return nil, t.refusal()
}

func (p *Pause) extend(reset string) {
	now := p.Now()
	p.length = min(max(2*p.length, firstPause), longestPause)
	p.until = now.Add(p.length)
	seconds, err := strconv.ParseInt(reset, 10, 64)
	if at := time.Unix(seconds, 0); err == nil && at.After(now) && at.Before(p.until) {
		p.until = at
	}
}

// refusal is no answer of Hetzner's, since hcloud-go sends a call it reads as rate-limited again by itself.
func (p *Pause) refusal() error {
	return fmt.Errorf("the rate limit of Hetzner is reached, so no call goes out before %s", p.until.UTC().Format(time.RFC3339))
}
