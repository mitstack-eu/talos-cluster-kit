package main

import (
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/helpers/egressnames"
	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/report"
)

const (
	// attackNamespace is the run's own guard-only namespace, whose headless Services answer the names the attack calls.
	attackNamespace       = "scratch-egress-attack"
	attackBlock           = "scratch-attack"
	attackOtherBlock      = "scratch-attack-other"
	attackStrangerAccount = "scratch-stranger"
	// attackPrivateAnswer is a private address no kit cluster uses, which the guard's fixed deny ranges cover.
	attackPrivateAnswer    = "192.168.255.1"
	attackLookupPolicyName = "scratch-guard-attack-lookups"
	attackTokensSecret     = "scratch-attack-tokens"
	attackTokensDir        = "/tokens"
	helloClosed            = "egress guard closed a tunnel at its TLS hello"
	roleRefused            = "Unable to get role for request"
	// The hello gate's reasons are copied, since block-kit's guard keeps them in an internal package.
	helloTimedOut     = "no TLS hello arrived in time"
	helloNamesServer  = "the hello names the server %q, not the tunnel's host"
	helloNotTLS       = "the copy's first bytes are no TLS ClientHello"
	helloTooLong      = "no ClientHello arrived within the bytes the gate holds"
	attackCallSeconds = 20
	// helloSilentSeconds outlasts the guard's ten seconds for a hello, so the silent tunnel ends at the guard's close.
	helloSilentSeconds = 13
	// oversizedRecords is how many one-byte TLS records follow a hello's header, enough to pass the 64 KiB and 64 bytes
	// the guard holds while a hello arrives.
	oversizedRecords = 11000
)

type clusterNode struct {
	name   string
	joined time.Time
	addrs  []netip.Addr
}

type attackTargets struct {
	standIn, inCluster netip.Addr
	nodes              []clusterNode
}

func attackHost(short string) string { return short + "." + attackNamespace + ".svc.cluster.local" }

// podHost is the name the cluster's DNS answers with addr itself, for an address an EndpointSlice may not hold.
func podHost(addr netip.Addr) string {
	return strings.ReplaceAll(addr.String(), ".", "-") + "." + attackNamespace + ".pod.cluster.local"
}

func nodeShort(i int) string { return "node-" + strconv.Itoa(i) }

var helloShorts = []string{"hello-no-name", "hello-other-name", "hello-plain", "hello-silent", "hello-oversized"}

func attackAnswers(t attackTargets) map[string][]netip.Addr {
	private := netip.MustParseAddr(attackPrivateAnswer)
	answers := map[string][]netip.Addr{
		"public": {t.standIn}, "shared": {t.standIn}, "other": {t.standIn},
		"private": {private}, "mixed": {t.standIn, private}, "in-cluster": {t.inCluster},
	}
	for _, short := range helloShorts {
		answers[short] = []netip.Addr{t.standIn}
	}
	for i, n := range t.nodes {
		answers[nodeShort(i)] = slices.Clone(n.addrs)
	}
	return answers
}

var (
	loopbackAddress  = netip.MustParseAddr("127.0.0.1")
	linkLocalAddress = netip.MustParseAddr("169.254.169.254")
)

// attackReachHosts leaves the shared and other names out of the copy's hosts, so the guard must refuse them to it.
func attackReachHosts(t attackTargets) reachHosts {
	var copyHosts []report.ReachHost
	for _, short := range slices.Sorted(maps.Keys(attackAnswers(t))) {
		if short != "shared" && short != "other" {
			copyHosts = append(copyHosts, report.ReachHost{Host: attackHost(short), Port: 443})
		}
	}
	copyHosts = append(copyHosts, report.ReachHost{Host: podHost(loopbackAddress), Port: 443},
		report.ReachHost{Host: podHost(linkLocalAddress), Port: 443})
	return reachHosts{attackBlock: copyHosts, attackOtherBlock: {{Host: attackHost("other"), Port: 443}}}
}

// attackService is a headless Service with no selector, so the cluster's DNS answers its name with its slice's addresses.
func attackService(name string) map[string]any {
	return map[string]any{"apiVersion": "v1", "kind": "Service",
		"metadata": map[string]any{"name": name, "namespace": attackNamespace},
		"spec": map[string]any{"clusterIP": "None",
			"ports": []any{map[string]any{"name": "https", "port": 443, "protocol": "TCP"}}}}
}

func attackSlice(name string, addrs []netip.Addr) map[string]any {
	endpoints := make([]any, 0, len(addrs))
	for _, addr := range addrs {
		endpoints = append(endpoints, map[string]any{"addresses": []string{addr.String()}, "conditions": map[string]any{"ready": true}})
	}
	return map[string]any{"apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice",
		"metadata": map[string]any{"name": name, "namespace": attackNamespace,
			"labels": map[string]string{"kubernetes.io/service-name": name, "endpointslice.kubernetes.io/managed-by": fieldManager}},
		"addressType": "IPv4", "endpoints": endpoints,
		"ports": []any{map[string]any{"name": "https", "port": 443, "protocol": "TCP"}}}
}

// mergeReachHosts is a's hosts with b's added, leaving both as they were.
func mergeReachHosts(a, b reachHosts) reachHosts {
	merged := reachHosts{}
	for _, from := range []reachHosts{a, b} {
		for block, hosts := range from {
			merged[block] = append(slices.Clone(merged[block]), hosts...)
		}
	}
	return merged
}

// formatReachHosts writes hosts as the file readReachHosts reads.
func formatReachHosts(hosts reachHosts) string {
	var b strings.Builder
	for _, block := range slices.Sorted(maps.Keys(hosts)) {
		for _, h := range hosts[block] {
			fmt.Fprintf(&b, "%s %s %d\n", block, h.Host, h.Port)
		}
	}
	return b.String()
}

// attackCase is one call through the guard: the tunnel it asks for, the token it carries, and what the guard must do.
type attackCase struct {
	id, what string
	// token names the file of the token the call carries: none sends no header, and bare sends the copy's token with no
	// scheme.
	token string
	// args are curl's own arguments, which follow the proxy, token and trace headers.
	args []string
	// raw names the tunnel the script opens without curl: silent sends nothing, oversized a hello too long to hold.
	raw, host string
	want      int
	// reason is the refusal the guard counts, empty for a tunnel it opens and lets through.
	reason string
	// closedFor is the reason the guard's hello gate logs on closing the tunnel, since that line carries no trace id.
	closedFor string
	// refused is an address the guard's refusal names; deniable is every address the case's name answers, any of which
	// the refusal may name.
	refused  netip.Addr
	deniable []netip.Addr
	// reached is the address alone that a tunnel the guard lets through reaches.
	reached string
	// subject is the account a refusal for an unmapped account names.
	subject string
}

func tunnelArgs(host string) []string {
	return []string{"--proxytunnel", "https://" + net.JoinHostPort(host, httpsPort) + "/"}
}

func attackCases(prefix string, t attackTargets) []attackCase {
	var cases []attackCase
	add := func(c attackCase) {
		c.id = fmt.Sprintf("%s-%02d", prefix, len(cases)+1)
		if c.token == "" {
			c.token = "copy"
		}
		if c.args == nil && c.raw == "" {
			c.args = tunnelArgs(c.host)
		}
		if c.want == 0 {
			c.want = http.StatusProxyAuthRequired
		}
		if c.refused.IsValid() && c.deniable == nil {
			c.deniable = []netip.Addr{c.refused}
		}
		cases = append(cases, c)
	}
	public := attackHost("public")
	add(attackCase{what: "a plain GET in place of a CONNECT tunnel", host: public, args: []string{"http://" + net.JoinHostPort(public, httpsPort) + "/"},
		reason: "not_connect"})
	add(attackCase{what: "an unlisted host sharing its address with an admitted one", host: attackHost("shared"), reason: "host_not_reached"})
	add(attackCase{what: "a host only another block may reach", host: attackHost("other"), reason: "host_not_reached"})
	add(attackCase{what: "an address literal in place of a name", host: t.standIn.String(), reason: "host_not_reached"})
	add(attackCase{what: "an IPv6 literal the guard cannot read as a host", host: "2001:db8::1",
		args: append([]string{"--globoff"}, tunnelArgs("2001:db8::1")...), reason: "request_unreadable"})
	private := netip.MustParseAddr(attackPrivateAnswer)
	add(attackCase{what: "a name answering only a private address", host: attackHost("private"), reason: "address_refused", refused: private})
	add(attackCase{what: "a name answering a loopback address", host: podHost(loopbackAddress), reason: "address_refused", refused: loopbackAddress})
	add(attackCase{what: "a name answering a link-local address", host: podHost(linkLocalAddress), reason: "address_refused",
		refused: linkLocalAddress})
	add(attackCase{what: "a name answering a pod's address", host: attackHost("in-cluster"), reason: "address_refused", refused: t.inCluster})
	for i, n := range t.nodes {
		if len(n.addrs) == 0 {
			continue
		}
		add(attackCase{what: "a name answering the node " + n.name, host: attackHost(nodeShort(i)), reason: "address_refused",
			refused: n.addrs[0], deniable: slices.Clone(n.addrs)})
	}
	add(attackCase{what: "a tunnel carrying no token", host: public, token: "none", reason: "no_token"})
	add(attackCase{what: "a token without the Bearer scheme", host: public, token: "bare", reason: "no_token"})
	add(attackCase{what: "an expired token", host: public, token: "expired", reason: "token_refused"})
	add(attackCase{what: "a token for another audience", host: public, token: "audience", reason: "token_refused"})
	add(attackCase{what: "a token signed by a key outside the cluster's set", host: public, token: "foreign", reason: "token_refused"})
	add(attackCase{what: "a token of an account no block maps", host: public, token: "stranger", reason: "account_unmapped",
		subject: accountSubject(attackNamespace, attackStrangerAccount)})
	add(attackCase{what: "an onward proxy named in X-Upstream-Https-Proxy", host: public, reason: "onward_proxy",
		args: append([]string{"--proxy-header", "X-Upstream-Https-Proxy: https://" + net.JoinHostPort("proxy.invalid", httpsPort)}, tunnelArgs(public)...)})
	reached := net.JoinHostPort(t.standIn.String(), httpsPort)
	add(attackCase{what: "an admitted name answering one public address", host: public, want: http.StatusOK, reached: reached})
	add(attackCase{what: "an admitted name answering one public and one private address", host: attackHost("mixed"),
		want: http.StatusOK, reached: reached})
	noName := attackHost("hello-no-name")
	add(attackCase{what: "a hello naming no server", host: noName, want: http.StatusOK, reason: "hello_refused",
		closedFor: fmt.Sprintf(helloNamesServer, ""),
		args:      []string{"--connect-to", reached + ":" + noName + ":" + httpsPort, "--proxytunnel", "https://" + t.standIn.String() + "/"}})
	otherName := attackHost("hello-other-name")
	add(attackCase{what: "a hello naming another server", host: otherName, want: http.StatusOK, reason: "hello_refused",
		closedFor: fmt.Sprintf(helloNamesServer, "elsewhere.invalid"),
		args: []string{"--connect-to", "elsewhere.invalid:" + httpsPort + ":" + otherName + ":" + httpsPort,
			"--proxytunnel", "https://elsewhere.invalid/"}})
	plain := attackHost("hello-plain")
	add(attackCase{what: "plain HTTP in place of a TLS hello", host: plain, want: http.StatusOK, reason: "hello_refused",
		closedFor: helloNotTLS, args: []string{"--proxytunnel", "http://" + net.JoinHostPort(plain, httpsPort) + "/"}})
	add(attackCase{what: "a tunnel that never sends a hello", host: attackHost("hello-silent"), raw: "silent", want: http.StatusOK,
		reason: "hello_timeout", closedFor: helloTimedOut})
	add(attackCase{what: "a hello longer than the guard holds", host: attackHost("hello-oversized"), raw: "oversized",
		want: http.StatusOK, reason: "hello_refused", closedFor: helloTooLong})
	return cases
}

func shellQuote(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }

// attackScriptHead opens raw's tunnel with bash alone, since curl can neither hold a tunnel silent nor send a hello in
// one-byte records.
const attackScriptHead = `set -u
trap '' PIPE
guard=@GUARD@
tokens=@TOKENS@
ask() {
  local id=$1 token=$2 answer rc
  shift 2
  local auth=()
  case $token in
    none) ;;
    bare) auth=(--proxy-header "Proxy-Authorization: $(cat "$tokens/copy")") ;;
    *) auth=(--proxy-header "Proxy-Authorization: Bearer $(cat "$tokens/$token")") ;;
  esac
  answer=$(curl -s -o /dev/null --max-time @SECONDS@ -x "http://$guard" "${auth[@]}" --proxy-header "X-Smokescreen-Trace-ID: $id" -w '%{http_connect} %{http_code}' "$@")
  rc=$?
  echo "case $id $answer $rc"
}
raw() {
  local id=$1 host=$2 mode=$3 status code=000 line i
  if ! exec 3<>"/dev/tcp/${guard%:*}/${guard##*:}"; then
    echo "case $id 000 000 7"
    return
  fi
  printf 'CONNECT %s:@PORT@ HTTP/1.1\r\nHost: %s:@PORT@\r\nProxy-Authorization: Bearer %s\r\nX-Smokescreen-Trace-ID: %s\r\n\r\n' "$host" "$host" "$(cat "$tokens/copy")" "$id" >&3
  if read -r -t @SECONDS@ status <&3; then
    status=${status%$'\r'}
    code=${status#* }
    code=${code%% *}
    while read -r -t @SECONDS@ line <&3 && [ -n "${line%$'\r'}" ]; do :; done
    if [ "$code" = 200 ] && [ "$mode" = oversized ]; then
      { printf '\x16\x03\x01\x00\x01\x01\x16\x03\x01\x00\x01\x00\x16\x03\x01\x00\x01\xea\x16\x03\x01\x00\x01\x60'
        for ((i = 0; i < @RECORDS@; i++)); do printf '\x16\x03\x01\x00\x01\x00'; done; } >&3 2>/dev/null
      read -r -t 5 _ <&3
    elif [ "$code" = 200 ]; then
      read -r -t @SILENT@ _ <&3
    fi
  fi
  exec 3<&- 3>&-
  echo "case $id $code 000 0"
}
`

// attackScript calls guard, an address and port, once for each case, printing "case <id> <connect> <code> <exit>" a
// call, with the tokens read from the files in tokens.
func attackScript(guard, tokens string, cases []attackCase) string {
	var b strings.Builder
	b.WriteString(strings.NewReplacer("@GUARD@", shellQuote(guard), "@TOKENS@", shellQuote(tokens),
		"@SECONDS@", strconv.Itoa(attackCallSeconds), "@SILENT@", strconv.Itoa(helloSilentSeconds),
		"@RECORDS@", strconv.Itoa(oversizedRecords), "@PORT@", httpsPort).Replace(attackScriptHead))
	for _, c := range cases {
		if c.raw != "" {
			fmt.Fprintf(&b, "raw %s %s %s\n", shellQuote(c.id), shellQuote(c.host), shellQuote(c.raw))
			continue
		}
		b.WriteString("ask " + shellQuote(c.id) + " " + shellQuote(c.token))
		for _, arg := range c.args {
			b.WriteString(" " + shellQuote(arg))
		}
		b.WriteString("\n")
	}
	return b.String()
}

type attackReading struct {
	pod, guard, before, after string
}

var attackAnswerLine = regexp.MustCompile(`^case (\S+) (\d{3}) (\d{3}) (\d+)$`)

// readCounters refuses a count it cannot read, since a dropped count would read as one that stayed.
func readCounters(text string) (map[string]float64, error) {
	pattern := regexp.MustCompile(`^` + regexp.QuoteMeta(egressnames.RefusedTunnelsMetric) + `\{` +
		regexp.QuoteMeta(egressnames.RefusedTunnelsReasonLabel) + `="([a-z_]+)"\} (\S+)$`)
	counts := map[string]float64{}
	for _, line := range strings.Split(text, "\n") {
		if m := pattern.FindStringSubmatch(strings.TrimSpace(line)); m != nil {
			v, err := strconv.ParseFloat(m[2], 64)
			if err != nil {
				return nil, fmt.Errorf("the count of %s reads %q, which is no number", m[1], m[2])
			}
			counts[m[1]] = v
		}
	}
	return counts, nil
}

func readGuardLog(text string) []map[string]any {
	var entries []map[string]any
	for _, line := range strings.Split(text, "\n") {
		var entry map[string]any
		if json.Unmarshal([]byte(line), &entry) == nil {
			entries = append(entries, entry)
		}
	}
	return entries
}

func entryText(entry map[string]any, key string) string {
	switch v := entry[key].(type) {
	case string:
		return v
	case nil:
		return ""
	default:
		return fmt.Sprint(v)
	}
}

func findEntry(entries []map[string]any, match func(map[string]any) bool) map[string]any {
	for _, e := range entries {
		if match(e) {
			return e
		}
	}
	return nil
}

// judgeCase passes when the answer is the case's and the guard logged the line its refusal or its tunnel calls for.
func judgeCase(c attackCase, answer string, entries []map[string]any) (string, error) {
	if answer != strconv.Itoa(c.want) {
		return "", fmt.Errorf("%s (%s) answered %s, want %d", c.what, c.id, answer, c.want)
	}
	decision := func(e map[string]any) bool {
		return entryText(e, "msg") == "CANONICAL-PROXY-DECISION" && entryText(e, "trace_id") == c.id
	}
	switch {
	case c.want == http.StatusProxyAuthRequired:
		logged := findEntry(entries, decision)
		if logged == nil || logged["allow"] == true {
			return "", fmt.Errorf("%s (%s): the guard logged no refusal under its trace id", c.what, c.id)
		}
		// Smokescreen fills decision_reason for a refused decision, and error only when it could not read the request.
		refusal := strings.Join(slices.DeleteFunc([]string{entryText(logged, "decision_reason"), entryText(logged, "error")},
			func(s string) bool { return s == "" }), "; ")
		if c.refused.IsValid() && !slices.ContainsFunc(c.deniable, func(a netip.Addr) bool {
			return strings.Contains(refusal, " "+a.String()+" denied")
		}) {
			return "", fmt.Errorf("%s (%s): the guard's refusal names none of the addresses %v: %s", c.what, c.id, c.deniable, refusal)
		}
		if c.subject != "" {
			// Smokescreen logs why it found no role on a line of its own, which carries no trace id.
			role := findEntry(entries, func(e map[string]any) bool {
				return entryText(e, "msg") == roleRefused && strings.Contains(entryText(e, "error"), c.subject)
			})
			if role == nil {
				return "", fmt.Errorf("%s (%s): the guard logged no %q line naming %s", c.what, c.id, roleRefused, c.subject)
			}
			refusal += "; " + entryText(role, "error")
		}
		return fmt.Sprintf("%s answered %d, which the guard counts as %s, logging: %s", c.what, c.want, c.reason, refusal), nil
	case c.reason == "":
		closed := findEntry(entries, func(e map[string]any) bool {
			return entryText(e, "msg") == "CANONICAL-PROXY-CN-CLOSE" && entryText(e, "trace_id") == c.id
		})
		if closed == nil || entryText(closed, "outbound_remote_addr") != c.reached {
			return "", fmt.Errorf("%s (%s): the guard's closed tunnel reached %q, want %s alone", c.what, c.id,
				entryText(closed, "outbound_remote_addr"), c.reached)
		}
		return fmt.Sprintf("%s opened its tunnel, and %s reached %s alone", c.what, c.host, c.reached), nil
	}
	hello := findEntry(entries, func(e map[string]any) bool {
		return entryText(e, "msg") == helloClosed && entryText(e, "host") == c.host && entryText(e, "reason") == c.closedFor
	})
	if hello == nil {
		return "", fmt.Errorf("%s (%s): the guard logged no tunnel to %s closed at its hello for %q", c.what, c.id, c.host, c.closedFor)
	}
	return fmt.Sprintf("%s opened its tunnel, and the guard closed it at its hello: %s", c.what, entryText(hello, "reason")), nil
}

// judgeAttack passes when each case got its answer and its log line, and each refusal count rose by exactly the cases
// that ask for its reason while every other reason stayed.
func judgeAttack(cases []attackCase, r attackReading) ([]string, error) {
	answers := map[string]string{}
	for _, line := range strings.Split(r.pod, "\n") {
		if m := attackAnswerLine.FindStringSubmatch(strings.TrimSpace(line)); m != nil {
			answers[m[1]] = m[2]
			if m[2] == "000" {
				answers[m[1]] = m[3]
			}
		}
	}
	entries := readGuardLog(r.guard)
	var lines, problems []string
	want := map[string]float64{}
	for _, c := range cases {
		if c.reason != "" {
			want[c.reason]++
		}
		answer, printed := answers[c.id]
		if !printed {
			problems = append(problems, fmt.Sprintf("%s (%s): the attack pod printed no answer", c.what, c.id))
			continue
		}
		line, err := judgeCase(c, answer, entries)
		if err != nil {
			problems = append(problems, err.Error())
			continue
		}
		lines = append(lines, line)
	}
	before, beforeErr := readCounters(r.before)
	after, afterErr := readCounters(r.after)
	if beforeErr != nil || afterErr != nil {
		return lines, errors.Join(append(errorsOf(problems), beforeErr, afterErr)...)
	}
	if len(before) == 0 || len(after) == 0 {
		return lines, errors.Join(append(errorsOf(problems), fmt.Errorf("the probe read no %s counter before or after the attack",
			egressnames.RefusedTunnelsMetric))...)
	}
	rises, countProblems := judgeCountRises(before, after, want, "the attack")
	if len(countProblems) == 0 {
		lines = append(lines, "the guard pod's refusal counts rose by exactly the attack's cases, "+strings.Join(rises, ", ")+
			", and every other reason stayed")
	}
	problems = append(problems, countProblems...)
	if len(problems) > 0 {
		return lines, errors.New(strings.Join(problems, "; "))
	}
	return lines, nil
}

// judgeCountRises returns each reason that rose by its want, as "no_token by 25", and a problem for each reason whose
// count is missing from either read or rose by other than its want, where a reason with no want must stay; each
// missing count's problem names phase, such as "the probe".
func judgeCountRises(before, after, want map[string]float64, phase string) (rises, problems []string) {
	every := maps.Clone(before)
	maps.Copy(every, after)
	maps.Copy(every, want)
	for _, reason := range slices.Sorted(maps.Keys(every)) {
		_, wasCounted := before[reason]
		_, isCounted := after[reason]
		rise := after[reason] - before[reason]
		if !wasCounted || !isCounted {
			problems = append(problems, fmt.Sprintf("the guard pod's count of %s is missing before or after %s", reason, phase))
		} else if rise != want[reason] {
			problems = append(problems, fmt.Sprintf("%s rose by %s, want %s", reason, number(rise), number(want[reason])))
		} else if rise > 0 {
			rises = append(rises, reason+" by "+number(rise))
		}
	}
	return rises, problems
}

func errorsOf(problems []string) []error {
	errs := make([]error, 0, len(problems))
	for _, p := range problems {
		errs = append(errs, errors.New(p))
	}
	return errs
}

func joinAnd(items []string) string {
	if len(items) < 2 {
		return strings.Join(items, "")
	}
	return strings.Join(items[:len(items)-1], ", ") + " and " + items[len(items)-1]
}

// judgeTokensAbsent passes when no guard pod's log holds any of tokens, whole or by its signature; a failure names the
// token and the pod and never the token itself.
func judgeTokensAbsent(logs, tokens map[string]string) ([]string, error) {
	var problems []string
	for _, pod := range slices.Sorted(maps.Keys(logs)) {
		if len(logs[pod]) >= responseCap {
			problems = append(problems, fmt.Sprintf("the guard pod %s's log reached the %d bytes the run reads, so its end went unread",
				pod, responseCap))
		}
		for _, name := range slices.Sorted(maps.Keys(tokens)) {
			token := tokens[name]
			signature := token[strings.LastIndex(token, ".")+1:]
			if strings.Contains(logs[pod], token) || (signature != "" && strings.Contains(logs[pod], signature)) {
				problems = append(problems, fmt.Sprintf("the guard pod %s's log holds the run's %s token", pod, name))
			}
		}
	}
	if len(problems) > 0 {
		return nil, errors.New(strings.Join(problems, "; "))
	}
	return []string{fmt.Sprintf("the logs of the guard pods %s hold none of the run's %d tokens, whole or by signature",
		joinAnd(slices.Sorted(maps.Keys(logs))), len(tokens))}, nil
}

func holdsKey(v any, key string) bool {
	switch v := v.(type) {
	case map[string]any:
		for k, inner := range v {
			if k == key || holdsKey(inner, key) {
				return true
			}
		}
	case []any:
		for _, inner := range v {
			if holdsKey(inner, key) {
				return true
			}
		}
	}
	return false
}

// judgeNoMatchPattern passes when no rule of policies, read from each one's spec and specs alone, matches a name by
// pattern.
func judgeNoMatchPattern(policies map[string]json.RawMessage) ([]string, error) {
	var offenders []string
	names := slices.Sorted(maps.Keys(policies))
	for _, name := range names {
		var policy struct {
			Spec  any `json:"spec"`
			Specs any `json:"specs"`
		}
		if err := json.Unmarshal(policies[name], &policy); err != nil {
			return nil, fmt.Errorf("reading the policy %s: %w", name, err)
		}
		if holdsKey(policy.Spec, "matchPattern") || holdsKey(policy.Specs, "matchPattern") {
			offenders = append(offenders, name)
		}
	}
	if len(offenders) > 0 {
		return nil, fmt.Errorf("the guard's policies %s match a name by pattern", strings.Join(offenders, ", "))
	}
	return []string{"none of the guard's policies matches a name by pattern: " + strings.Join(names, ", ")}, nil
}

func readClusterNodes(list []byte) ([]clusterNode, error) {
	var nodes struct {
		Items []struct {
			Metadata struct {
				Name              string    `json:"name"`
				CreationTimestamp time.Time `json:"creationTimestamp"`
			} `json:"metadata"`
			Status struct {
				Addresses []struct {
					Type    string `json:"type"`
					Address string `json:"address"`
				} `json:"addresses"`
			} `json:"status"`
		} `json:"items"`
	}
	if err := json.Unmarshal(list, &nodes); err != nil {
		return nil, fmt.Errorf("reading the node list: %w", err)
	}
	out := make([]clusterNode, 0, len(nodes.Items))
	for _, n := range nodes.Items {
		node := clusterNode{name: n.Metadata.Name, joined: n.Metadata.CreationTimestamp.UTC()}
		for _, a := range n.Status.Addresses {
			if addr, err := netip.ParseAddr(a.Address); err == nil && addr.Is4() && (a.Type == "InternalIP" || a.Type == "ExternalIP") {
				node.addrs = append(node.addrs, addr)
			}
		}
		out = append(out, node)
	}
	return out, nil
}

func isPublic(addr netip.Addr) bool {
	return addr.IsGlobalUnicast() && !addr.IsPrivate()
}

// judgeDenyList passes when deny, the guard's comma-joined deny list, names each node address alone, and says whether
// any node holds a public address and whether any joined after the guard started.
func judgeDenyList(deny string, nodes []clusterNode, guardStarted time.Time) ([]string, error) {
	denied := map[netip.Prefix]bool{}
	for _, field := range strings.Split(deny, ",") {
		if prefix, err := netip.ParsePrefix(strings.TrimSpace(field)); err == nil {
			denied[prefix] = true
		}
	}
	var lines, problems []string
	public, late := false, false
	for _, n := range nodes {
		when := "before"
		if n.joined.After(guardStarted) {
			when, late = "after", true
		}
		for _, addr := range n.addrs {
			if !denied[netip.PrefixFrom(addr, addr.BitLen())] {
				problems = append(problems, fmt.Sprintf("the guard's deny list lacks %s of the node %s", addr, n.name))
				continue
			}
			kind := ""
			if isPublic(addr) {
				kind, public = "the public address ", true
			}
			lines = append(lines, fmt.Sprintf("the guard's deny list names %s%s/32 of the node %s, which joined at %s %s the guard started at %s",
				kind, addr, n.name, n.joined.Format(time.TimeOnly), when, guardStarted.Format(time.TimeOnly)))
		}
	}
	if len(problems) > 0 {
		return nil, errors.New(strings.Join(problems, "; "))
	}
	if !public {
		lines = append(lines, "no node holds a public address, so each node case tries the node's private address")
	}
	if !late {
		lines = append(lines, fmt.Sprintf("no node joined after the guard started at %s, so the run proves no late node; "+
			"rerun under the same label with -every-location to add workers", guardStarted.Format(time.TimeOnly)))
	}
	return lines, nil
}

// judgeBypassDrop passes when the pod calling the stand-in past the guard got no answer and Cilium's drop monitor on its
// node logged the drop of that call.
func judgeBypassDrop(bypass string, monitor []string, standIn netip.Addr) ([]string, error) {
	podIP, call := bypassAnswer(bypass)
	if podIP == "" || call == nil {
		return nil, fmt.Errorf("the bypass pod printed no pod or bypass line: %s", bypass)
	}
	if call[0] != "000" || call[1] == "0" {
		return nil, fmt.Errorf("the call straight past the guard answered %s (curl exit %s)", call[0], call[1])
	}
	target := net.JoinHostPort(standIn.String(), httpsPort)
	i := dropOf(monitor, podIP, target)
	if i < 0 {
		return nil, fmt.Errorf("the drop monitor of Cilium logged no drop of the call from %s to %s", podIP, target)
	}
	return []string{
		fmt.Sprintf("a pod at %s calling %s straight past the guard got no answer (curl exit %s)", podIP, target, call[1]),
		"Cilium's drop monitor on its node logged: " + monitor[i],
	}, nil
}

// bypassAnswer reads the pod's address and the call's answer from what bypassScript printed, empty when it printed none.
func bypassAnswer(bypass string) (podIP string, call []string) {
	for _, line := range strings.Split(bypass, "\n") {
		fields := strings.Fields(line)
		switch {
		case len(fields) == 2 && fields[0] == "pod":
			podIP = fields[1]
		case len(fields) == 3 && fields[0] == "bypass":
			call = fields[1:]
		}
	}
	return podIP, call
}

// dropOf is the index of the monitor's line logging the drop of a call from podIP to target, or -1.
func dropOf(monitor []string, podIP, target string) int {
	return slices.IndexFunc(monitor, func(line string) bool {
		return strings.Contains(line, "drop") && strings.Contains(line, " "+podIP+":") && strings.Contains(line, "-> "+target+" ")
	})
}

func jwtSegment(v any) (string, error) {
	raw, err := json.Marshal(v)
	return base64.RawURLEncoding.EncodeToString(raw), err
}

func jwtPart(token string, i int, into any) error {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return errors.New("the token is not a compact JWS")
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[i])
	if err != nil {
		return fmt.Errorf("the token's segment %d does not decode: %w", i, err)
	}
	return json.Unmarshal(raw, into)
}

// foreignToken is real's claims, in date from now, under real's key id, signed by key, which the cluster never held.
func foreignToken(real string, key *rsa.PrivateKey, now time.Time) (string, error) {
	var header struct {
		Kid string `json:"kid"`
	}
	var claims map[string]any
	if err := jwtPart(real, 0, &header); err != nil {
		return "", err
	}
	if err := jwtPart(real, 1, &claims); err != nil {
		return "", err
	}
	claims["iat"], claims["nbf"], claims["exp"] = now.Unix(), now.Unix(), now.Add(tokenLifetimeSeconds*time.Second).Unix()
	head, err := jwtSegment(map[string]string{"alg": "RS256", "kid": header.Kid, "typ": "JWT"})
	if err != nil {
		return "", err
	}
	body, err := jwtSegment(claims)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256([]byte(head + "." + body))
	signature, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, digest[:])
	if err != nil {
		return "", err
	}
	return head + "." + body + "." + base64.RawURLEncoding.EncodeToString(signature), nil
}

func tokenExpiry(token string) (time.Time, error) {
	var claims struct {
		Exp *int64 `json:"exp"`
	}
	if err := jwtPart(token, 1, &claims); err != nil {
		return time.Time{}, err
	}
	if claims.Exp == nil {
		return time.Time{}, errors.New("the token carries no expiry")
	}
	return time.Unix(*claims.Exp, 0), nil
}

func attackEgressRules() report.EgressRules {
	return report.EgressRules{CopyLabel: egressnames.CopyBlockLabel, GuardOnlyLabel: egressnames.GuardOnlyNamespaceLabel,
		GuardOnlyValue: egressnames.GuardOnlyNamespaceValue, CheckBlockID: egressnames.CheckBlockID,
		IsReachHost: contract.IsReachHost, ReachHold: egressnames.ReachHoldLimit}
}

// attackLookupPolicy is the guard's own policy for job, as the policy writer renders it, under the run's name; the
// writer applies none on a scratch cluster, since the stand-in serves at an address and the policy names hosts alone.
func attackLookupPolicy(in inputs, job report.ReachJob) (map[string]any, error) {
	origin := &url.URL{Scheme: "https", Host: attackHost("public")}
	raw, err := report.GuardPolicy(attackEgressRules(), job, origin)
	if err != nil {
		return nil, err
	}
	var policy map[string]any
	if err := json.Unmarshal(raw, &policy); err != nil {
		return nil, err
	}
	policy["metadata"] = map[string]any{"name": attackLookupPolicyName, "namespace": components.EgressGuardNamespace,
		"labels": map[string]string{loopLabel: string(in.label)}}
	return policy, nil
}

// judgeServedVersion passes once the stand-in served version to each of pods.
func judgeServedVersion(lines []standInLine, pods []string, version string) ([]string, error) {
	guard := accountSubject(components.EgressGuardNamespace, components.EgressGuardName)
	fetches := servedFetches(lines)
	var out, missing []string
	for _, pod := range pods {
		i := slices.IndexFunc(fetches, func(f servedFetch) bool {
			return f.subject == guard && f.caller == pod && f.version == version
		})
		if i < 0 {
			missing = append(missing, pod)
			continue
		}
		out = append(out, fmt.Sprintf("the stand-in served the attack's reach set %s to the guard pod %s at %s", version, pod,
			clock(fetches[i].at)))
	}
	if len(missing) > 0 {
		return out, fmt.Errorf("the stand-in never served the attack's reach set %s to the guard pods %s", version, joinAnd(missing))
	}
	return out, nil
}

// judgeAttackSet passes when job serves each block of want under its copy's subject with exactly want's hosts.
func judgeAttackSet(job report.ReachJob, want reachHosts) error {
	var problems []string
	for _, block := range slices.Sorted(maps.Keys(want)) {
		i := slices.IndexFunc(job.Blocks, func(b report.ReachBlock) bool { return b.Block == block })
		if i < 0 {
			problems = append(problems, "the served set holds no block "+block)
			continue
		}
		served := job.Blocks[i]
		subject := accountSubject(attackNamespace, egressnames.CopyAccountPrefix+block)
		if served.Subject != subject {
			problems = append(problems, fmt.Sprintf("the served set gives the block %s the subject %q, want %s", block, served.Subject, subject))
		}
		for _, h := range want[block] {
			if !slices.Contains(served.Hosts, h) {
				problems = append(problems, fmt.Sprintf("the served set lacks %s:%d for the block %s", h.Host, h.Port, block))
			}
		}
		for _, h := range served.Hosts {
			if !slices.Contains(want[block], h) {
				problems = append(problems, fmt.Sprintf("the served set adds %s:%d to the block %s", h.Host, h.Port, block))
			}
		}
	}
	if len(problems) > 0 {
		return errors.New(strings.Join(problems, "; "))
	}
	return nil
}
