package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mitstack-eu/block-kit/helpers/egressnames"
)

const (
	captureSeconds = 30
	// tunnelSeconds outlasts the capture pod's start and its capture, so the copy tunnels for the whole capture; the
	// pod starts from the Cilium agent's image, which its node already holds.
	tunnelSeconds        = 90
	captureNeedlesSecret = "scratch-capture-needles"
	captureNeedlesDir    = "/needles"
	captureTokenSecret   = "scratch-capture-token"
)

// tokenNeedles are the texts that give a token away, by name: the token whole and, when it has one, its signature.
func tokenNeedles(token string) map[string]string {
	needles := map[string]string{"whole": token}
	if signature := token[strings.LastIndex(token, ".")+1:]; signature != "" && signature != token {
		needles["signature"] = signature
	}
	return needles
}

// captureTool reads every frame on the interface holding the node's address until its time is up, then drains what
// the socket still holds, and hands each frame on behind its length; it never writes a frame to a file.
const captureTool = `use strict;
use warnings;
use Socket qw(SOL_SOCKET SO_RCVBUF);
my ($address, $seconds) = @ARGV;
sub fail { print STDERR "capture failed $_[0]\n"; exit 1 }
my ($index, $interface);
for (qx(ip -o -4 addr show 2>/dev/null)) {
  ($index, $interface) = ($1, $2) if m{^(\d+):\s+([^\s@]+)\S*\s+inet\s+\Q$address\E/};
}
fail("no interface holds the address $address") unless defined $index;
socket(my $socket, 17, 3, 0) or fail("opening a packet socket: $!");
setsockopt($socket, SOL_SOCKET, SO_RCVBUF, 8 << 20) or fail("sizing the socket's buffer: $!");
bind($socket, pack('S n i S C C a8', 17, 3, $index, 0, 0, 0, '')) or fail("binding to $interface: $!");
binmode STDOUT;
my $started = time;
my $end = $started + $seconds;
print STDERR "capture started $started interface $interface address $address\n";
my ($ready, $frame) = ('', '');
vec($ready, fileno($socket), 1) = 1;
sub take {
  defined(recv($socket, $frame, 1 << 20, 0)) or fail("reading a packet: $!");
  print(pack('N', length($frame)), $frame) or fail("handing a packet to the scan: $!");
}
while ((my $left = $end - time) > 0) {
  my $found = select(my $readable = $ready, undef, undef, $left);
  fail("waiting for a packet: $!") if $found < 0 && !$!{EINTR};
  take() if $found > 0;
}
while (select(my $readable = $ready, undef, undef, 0) > 0) { take() }
my $stats = getsockopt($socket, 263, 6);
fail("reading the socket's counts: $!") unless defined $stats;
my ($packets, $dropped) = unpack('LL', $stats);
close(STDOUT) or fail("handing the packets to the scan: $!");
print STDERR "capture ended $end packets $packets dropped $dropped\n";
`

// captureScanScript looks for each needle in every frame and in each direction's TCP stream between the copy pod and
// the guard pod, so a token split across two packets is found too, and counts that stream; it prints no frame's bytes.
const captureScanScript = `use strict;
use warnings;
my ($dir, $copy, $guard) = @ARGV;
sub fail { print "capture failed $_[0]\n"; exit 1 }
my %needle;
for my $name ('whole', 'signature') {
  open(my $file, '<', "$dir/$name") or next;
  local $/;
  my $value = <$file>;
  $needle{$name} = $value if defined $value && length($value);
}
fail("the scan holds no token to look for") unless exists $needle{whole};
my $keep = 0;
for (values %needle) { $keep = length($_) - 1 if length($_) - 1 > $keep }
my $up = pack('C8', split(/\./, $copy), split(/\./, $guard));
my $down = pack('C8', split(/\./, $guard), split(/\./, $copy));
my %count = (sent => [0, 0], received => [0, 0]);
my %tail = (sent => '', received => '');
my ($n, $length, $frame) = (0, '', '');
binmode STDIN;
while (read(STDIN, $length, 4) == 4) {
  my $size = unpack('N', $length);
  fail("a packet's record ends early") unless read(STDIN, $frame, $size) == $size;
  $n++;
  for my $name (sort keys %needle) {
    print "capture found $name in packet $n\n" if index($frame, $needle{$name}) >= 0;
  }
  for my $way (['sent', $up], ['received', $down]) {
    my ($to, $pair) = @$way;
    my $at = index($frame, $pair);
    next if $at < 12;
    my $header = $at - 12;
    my ($first, $total) = unpack('C x n', substr($frame, $header, 4));
    next unless $first >> 4 == 4 && ord(substr($frame, $header + 9, 1)) == 6;
    my $tcp = $header + ($first & 15) * 4;
    next if $tcp + 20 > length($frame);
    my $start = $tcp + (ord(substr($frame, $tcp + 12, 1)) >> 4) * 4;
    next if $start > length($frame);
    my $end = $header + $total;
    $end = length($frame) if $end < $start || $end > length($frame);
    my $payload = substr($frame, $start, $end - $start);
    $count{$to}[0]++;
    $count{$to}[1] += length($payload);
    my $held = length($tail{$to});
    my $stream = $tail{$to} . $payload;
    for my $name (sort keys %needle) {
      my $i = index($stream, $needle{$name});
      if ($i >= 0 && $i < $held && $i + length($needle{$name}) > $held) {
        print "capture found $name across packets up to packet $n\n";
      }
    }
    $tail{$to} = length($stream) > $keep ? substr($stream, length($stream) - $keep) : $stream;
    last;
  }
}
print "capture scanned $n sent $count{sent}[0] $count{sent}[1] received $count{received}[0] $count{received}[1]\n";
`

// captureScript captures on the interface holding address for seconds and scans the frames as they arrive, so no
// frame outlives the pod.
func captureScript(address netip.Addr, seconds int, needles string, copyPod, guard netip.Addr) string {
	return fmt.Sprintf("set -o pipefail\nperl -e %s %s %d | perl -e %s %s %s %s\n", shellQuote(captureTool), address, seconds,
		shellQuote(captureScanScript), shellQuote(needles), copyPod, guard)
}

// tunnelScript opens one tunnel after another through guard with the copy's token until seconds pass, printing when
// each opened and closed by the node's clock, which the capture reads too.
func tunnelScript(guard, tokens, id string, seconds int) string {
	call := "ask " + shellQuote(id) + "-$n copy"
	for _, arg := range tunnelArgs(attackHost("public")) {
		call += " " + shellQuote(arg)
	}
	return attackScript(guard, tokens, nil) + fmt.Sprintf(`echo "pod $POD_IP"
end=$((SECONDS + %d))
n=0
while ((SECONDS < end)); do
  n=$((n + 1))
  opened=$(date +%%s.%%N)
  answer=$(%s)
  echo "tunnel $opened $(date +%%s.%%N) $answer"
done
`, seconds, call)
}

// pickCaptureNodes tunnels to the first guard pod from the first of nodes, those that take workloads, other than that
// pod's node, since traffic between two pods on one node never crosses its interface.
func pickCaptureNodes(pods []guardPod, nodes []string) (guardPod, string, error) {
	if len(pods) == 0 {
		return guardPod{}, "", errors.New("no guard pod runs, so no copy can tunnel to one")
	}
	guard := pods[0]
	if guard.node == "" {
		return guardPod{}, "", fmt.Errorf("the guard pod %s names no node", guard.name)
	}
	for _, node := range nodes {
		if node != guard.node {
			return guard, node, nil
		}
	}
	return guardPod{}, "", fmt.Errorf("no node but the guard pod %s's node %s takes workloads, so the capture cannot put the "+
		"copy on another node, and a capture on one node sees no packet between two of its own pods; rerun under the same "+
		"label with -every-location to add workers", guard.name, guard.node)
}

type nodeTaint struct {
	Effect string `json:"effect"`
}

type nodeCondition struct {
	Type   string `json:"type"`
	Status string `json:"status"`
}

// workloadNodes names the ready nodes of a node list that neither a cordon nor a NoSchedule or NoExecute taint keeps
// pods off, so the copy's pod, placed by name past the scheduler, lands only where the cluster runs workloads.
func workloadNodes(list []byte) ([]string, error) {
	var nodes struct {
		Items []struct {
			Metadata struct {
				Name string `json:"name"`
			} `json:"metadata"`
			Spec struct {
				Unschedulable bool        `json:"unschedulable"`
				Taints        []nodeTaint `json:"taints"`
			} `json:"spec"`
			Status struct {
				Conditions []nodeCondition `json:"conditions"`
			} `json:"status"`
		} `json:"items"`
	}
	if err := json.Unmarshal(list, &nodes); err != nil {
		return nil, fmt.Errorf("reading the node list: %w", err)
	}
	var out []string
	for _, n := range nodes.Items {
		kept := n.Spec.Unschedulable || slices.ContainsFunc(n.Spec.Taints, func(t nodeTaint) bool {
			return t.Effect == "NoSchedule" || t.Effect == "NoExecute"
		})
		ready := slices.Contains(n.Status.Conditions, nodeCondition{Type: "Ready", Status: "True"})
		if ready && !kept {
			out = append(out, n.Metadata.Name)
		}
	}
	return out, nil
}

// captureJob reads the node's interface from the host's network with raw packets as its only added power, in the one
// namespace whose pods the kit lets do so.
func captureJob(in inputs, name, image, node, script string) map[string]any {
	labels := map[string]string{loopLabel: string(in.label)}
	security := map[string]any{"runAsUser": 0, "allowPrivilegeEscalation": false, "readOnlyRootFilesystem": true,
		"capabilities":   map[string]any{"drop": []string{"ALL"}, "add": []string{"NET_RAW"}},
		"seccompProfile": map[string]string{"type": "RuntimeDefault"}}
	container := map[string]any{"name": "capture", "image": image, "command": []string{"bash", "-c", script},
		"securityContext": security,
		"resources": map[string]any{"limits": map[string]string{"cpu": "500m", "memory": "128Mi"},
			"requests": map[string]string{"cpu": "50m", "memory": "64Mi"}},
		"volumeMounts": []any{map[string]any{"name": "needles", "mountPath": captureNeedlesDir, "readOnly": true}}}
	spec := map[string]any{"restartPolicy": "Never", "hostNetwork": true, "nodeName": node, "automountServiceAccountToken": false,
		"containers": []any{container},
		"volumes":    []any{map[string]any{"name": "needles", "secret": map[string]any{"secretName": captureNeedlesSecret}}}}
	return map[string]any{"apiVersion": "batch/v1", "kind": "Job",
		"metadata": map[string]any{"name": name, "namespace": systemNamespace, "labels": labels},
		"spec": map[string]any{"backoffLimit": 0, "ttlSecondsAfterFinished": probeJobTTLSeconds,
			"template": map[string]any{"metadata": map[string]any{"labels": labels}, "spec": spec}}}
}

// tunnelPod runs the copy's tunnels on node as a bare pod, so the run reads its address before the capture starts.
func tunnelPod(in inputs, name, script, node string) map[string]any {
	labels, spec := attackPodSpec(in, script, egressnames.CopyAccountPrefix+attackBlock, node, captureTokenSecret)
	return map[string]any{"apiVersion": "v1", "kind": "Pod",
		"metadata": map[string]any{"name": name, "namespace": attackNamespace, "labels": labels}, "spec": spec}
}

// captureReading is what the run read of one capture: the capture's log, the tunnel pod's log, and where each ran.
type captureReading struct {
	capture, tunnel string
	node            string
	address, copy   netip.Addr
	guard           guardPod
	tokenBytes      int
}

var (
	captureStartedLine = regexp.MustCompile(`^capture started (\d{1,18}) interface (\S+) address (\S+)$`)
	captureEndedLine   = regexp.MustCompile(`^capture ended (\d{1,18}) packets (\d{1,18}) dropped (\d{1,18})$`)
	captureFailedLine  = regexp.MustCompile(`^capture failed (.+)$`)
	captureFoundLine   = regexp.MustCompile(`^capture found (whole|signature) (in packet \d+|across packets up to packet \d+)$`)
	captureScannedLine = regexp.MustCompile(`^capture scanned (\d{1,18}) sent (\d{1,18}) (\d{1,18}) received (\d{1,18}) (\d{1,18})$`)
	tunnelPodLine      = regexp.MustCompile(`^pod (\S+)$`)
	tunnelLine         = regexp.MustCompile(`^tunnel (\d+\.\d+) (\d+\.\d+) case (\S+) (\d{3}) (\d{3}) (\d+)$`)
)

// capturedRun is what the capture's log says, its times in whole seconds of the node's clock.
type capturedRun struct {
	failed, found                 []string
	started, ended, scanned       bool
	start, end                    int64
	iface, address                string
	dropped, packets              int64
	sentFrames, sentBytes         int64
	receivedFrames, receivedBytes int64
}

// digits reads a count its line's pattern bounds to eighteen digits, which always fits.
func digits(s string) int64 {
	n, _ := strconv.ParseInt(s, 10, 64)
	return n
}

func readCapture(log string) capturedRun {
	var c capturedRun
	for _, line := range strings.Split(log, "\n") {
		line = strings.TrimSpace(line)
		if m := captureStartedLine.FindStringSubmatch(line); m != nil {
			c.started, c.start, c.iface, c.address = true, digits(m[1]), m[2], m[3]
		} else if m := captureEndedLine.FindStringSubmatch(line); m != nil {
			c.ended, c.end, c.dropped = true, digits(m[1]), digits(m[3])
		} else if m := captureFailedLine.FindStringSubmatch(line); m != nil {
			c.failed = append(c.failed, m[1])
		} else if m := captureFoundLine.FindStringSubmatch(line); m != nil {
			c.found = append(c.found, m[1]+" "+m[2])
		} else if m := captureScannedLine.FindStringSubmatch(line); m != nil {
			c.scanned, c.packets = true, digits(m[1])
			c.sentFrames, c.sentBytes, c.receivedFrames, c.receivedBytes = digits(m[2]), digits(m[3]), digits(m[4]), digits(m[5])
		}
	}
	return c
}

// tunnelsInside counts the tunnels the guard opened that opened after the capture's first whole second began and closed
// by its last, since the capture's times are whole seconds that may lag its true start by up to one.
func tunnelsInside(log string, start, end int64) (pod string, inside int) {
	for _, line := range strings.Split(log, "\n") {
		line = strings.TrimSpace(line)
		if m := tunnelPodLine.FindStringSubmatch(line); m != nil {
			pod = m[1]
			continue
		}
		m := tunnelLine.FindStringSubmatch(line)
		if m == nil || m[4] != "200" {
			continue
		}
		opened, openedErr := strconv.ParseFloat(m[1], 64)
		closed, closedErr := strconv.ParseFloat(m[2], 64)
		if openedErr == nil && closedErr == nil && opened >= float64(start+1) && closed <= float64(end) {
			inside++
		}
	}
	return pod, inside
}

func tokenTold(found string) string {
	name, where, _ := strings.Cut(found, " ")
	if name == "signature" {
		return "by its signature " + where
	}
	return name + " " + where
}

// judgeCapture passes only a capture that ran on the copy's node, dropped nothing, saw the copy's tunnels to the guard
// pod open and close inside it with at least a token's worth of bytes, and found the token in no packet; a failure
// names each reason and never the token.
func judgeCapture(r captureReading) ([]string, error) {
	c := readCapture(r.capture)
	var problems []string
	for _, f := range c.failed {
		problems = append(problems, "the capture failed: "+f)
	}
	switch {
	case !c.started:
		problems = append(problems, fmt.Sprintf("the capture on the node %s never started", r.node))
	case c.address != r.address.String():
		problems = append(problems, fmt.Sprintf("the capture read the interface %s holding %s, not the one holding the node %s's address %s",
			c.iface, c.address, r.node, r.address))
	}
	switch {
	case !c.ended:
		problems = append(problems, "the capture never ended, so it was never read to its end")
	case c.dropped > 0:
		problems = append(problems, fmt.Sprintf("the capture dropped %d packets, which went unscanned", c.dropped))
	}
	for _, found := range c.found {
		problems = append(problems, "the capture holds the copy's token "+tokenTold(found))
	}
	switch {
	case !c.scanned:
		problems = append(problems, "the scan of the capture never finished")
	case c.packets == 0:
		problems = append(problems, "the capture holds no packet")
	case c.sentFrames == 0 || c.receivedFrames == 0:
		problems = append(problems, fmt.Sprintf("the capture holds no packet between the copy pod %s and the guard pod %s at %s in each direction",
			r.copy, r.guard.name, r.guard.ip))
	case c.sentBytes < int64(r.tokenBytes):
		problems = append(problems, fmt.Sprintf("the copy pod sent the guard pod %d bytes in the capture, fewer than its token's %d",
			c.sentBytes, r.tokenBytes))
	}
	pod, inside := tunnelsInside(r.tunnel, c.start, c.end)
	if pod != r.copy.String() {
		problems = append(problems, fmt.Sprintf("the tunnel pod printed the address %q, not the copy pod's %s", pod, r.copy))
	}
	from, to := clock(time.Unix(c.start, 0).UTC()), clock(time.Unix(c.end, 0).UTC())
	if c.started && c.ended && inside == 0 {
		problems = append(problems, fmt.Sprintf("no tunnel of the copy opened with 200 and closed inside the capture, from %s to %s",
			from, to))
	}
	if len(problems) > 0 {
		return nil, errors.New(strings.Join(problems, "; "))
	}
	return []string{
		fmt.Sprintf("the capture on the node %s's interface %s (%s) ran from %s to %s and dropped no packet", r.node, c.iface,
			c.address, from, to),
		fmt.Sprintf("it read %d packets: from the copy pod %s, %d packets carrying %d bytes to the guard pod %s at %s on the node %s, "+
			"and %d packets carrying %d bytes back", c.packets, r.copy, c.sentFrames, c.sentBytes, r.guard.name, r.guard.ip,
			r.guard.node, c.receivedFrames, c.receivedBytes),
		fmt.Sprintf("%d tunnels of the copy carrying its token opened and closed inside the capture, and no packet held the token, "+
			"whole or by its signature", inside),
	}, nil
}
