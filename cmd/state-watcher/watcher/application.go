package watcher

import (
	"regexp"
	"slices"
	"strings"

	"github.com/mitstack-eu/block-kit/contract"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

var healthWords = []string{"Healthy", "Suspended", "Progressing", "Missing", "Degraded", "Unknown"}

// judgeApplication judges an Argo CD application by the error it reports, then its last sync, then its health.
func judgeApplication(application *unstructured.Unstructured, p *patience) verdict {
	name := "the Argo CD application " + application.GetName()
	degraded := func(reason string) verdict { return verdict{state: contract.StateDegraded, reason: reason} }
	if message := errorOf(application); message != "" {
		return degraded("The" + name[3:] + " reports: " + message)
	}
	phase, _, _ := unstructured.NestedString(application.Object, "status", "operationState", "phase")
	if phase == "Failed" || phase == "Error" {
		return degraded("The last sync of " + name + " failed")
	}
	health := healthOf(application.Object, "status", "health", "status")
	switch {
	case health == "Healthy":
		return verdict{state: contract.StateOK}
	case health == "" || health == "Progressing" || health == "Missing" && phase == "Running":
		revision, _, _ := unstructured.NestedString(application.Object, "status", "sync", "revision")
		if p.lost(name, revision, patientWithApplication) {
			return degraded("The" + name[3:] + " has been rolling out " + over(patientWithApplication))
		}
		return verdict{state: contract.StateChanging, reason: "The" + name[3:] + " is rolling out"}
	}
	return degraded("The" + name[3:] + " is " + health + because(partThatIs(health, application)))
}

// judgeComparing says when Argo CD no longer compares any application, since each then keeps the health it had.
func judgeComparing(seen Objects) []verdict {
	newest := ""
	for _, application := range seen.Applications {
		compared, _, _ := unstructured.NestedString(application.Object, "status", "reconciledAt")
		newest = max(newest, compared)
	}
	if newest == "" || !seen.patience.lost("Argo CD", newest, patient) {
		return nil
	}
	return []verdict{{state: contract.StateDegraded, reason: "Argo CD has compared no application with Git " + over(patient)}}
}

// healthOf is the health at fields, and Unknown for a word Argo CD does not define.
func healthOf(object map[string]any, fields ...string) string {
	health, _, _ := unstructured.NestedString(object, fields...)
	if health != "" && !slices.Contains(healthWords, health) {
		return "Unknown"
	}
	return health
}

// partThatIs names the first object of an application with that health, which the application has from its worst object.
// It leaves out the object's message, which can repeat what a program printed.
func partThatIs(health string, application *unstructured.Unstructured) string {
	parts, _, _ := unstructured.NestedSlice(application.Object, "status", "resources")
	for _, entry := range parts {
		part, _ := entry.(map[string]any)
		if healthOf(part, "health", "status") != health {
			continue
		}
		kind, _, _ := unstructured.NestedString(part, "kind")
		name, _, _ := unstructured.NestedString(part, "name")
		return kind + " " + name + " is " + health
	}
	return ""
}

// errorOf is the first error condition of an application, in text that is safe to repeat.
func errorOf(application *unstructured.Unstructured) string {
	conditions, _, _ := unstructured.NestedSlice(application.Object, "status", "conditions")
	for _, entry := range conditions {
		condition, _ := entry.(map[string]any)
		kind, _, _ := unstructured.NestedString(condition, "type")
		if !strings.HasSuffix(kind, "Error") {
			continue
		}
		message, _, _ := unstructured.NestedString(condition, "message")
		if safe := withoutOutput(message); safe != "" {
			return safe
		}
		return "an error without a message"
	}
	return ""
}

const hidden = "(hidden)"

type cut struct {
	form *regexp.Regexp
	to   string
}

var logins = []cut{
	{regexp.MustCompile(`(://)[^/\s@]*@`), "$1"},
	{regexp.MustCompile(`(://[^\s?#]*)[?#]\S*`), "$1"},
	{regexp.MustCompile(`(?i)\b(bearer|basic) +\S+`), "$1 " + hidden},
}

var secretFlag = cut{regexp.MustCompile(`(?i)((?:^|\s)--?[\w-]*(?:password|passwd|secret|token|credential|key)[\w-]* +)("[^"]*"|'[^']*'|\S+)`), "${1}" + hidden}

// credentials take a login out of a text and leave its other words, so "no token: not found" reads in full and "token: a1b2" does not.
var credentials = append(slices.Clone(logins),
	cut{regexp.MustCompile(`(?i)([\w-]*(?:secret|token|credential|key)[\w-]*(?:["']?\s*=\s*|["']\s*:\s*|:))("[^"]*"|'[^']*'|\S+)`), "${1}" + hidden},
	cut{regexp.MustCompile(`(?i)([\w-]*(?:secret|token|credential|key)[\w-]*:\s+)([^\s\d]*\d\S*)`), "${1}" + hidden},
	cut{regexp.MustCompile(`(?i)([\w-]*(?:password|passwd)[\w-]*["']?\s*[=:]\s*)("[^"]*"|'[^']*'|\S+)`), "${1}" + hidden},
	secretFlag)

// cuts take out of Argo CD's text, in this order, each part that can hold a command's output or a secret.
var cuts = slices.Concat([]cut{
	{regexp.MustCompile("`[^`]*(`|$)"), "a command"},
	{regexp.MustCompile(`(exit (?:status|code) \d+).*`), "$1"},
	{regexp.MustCompile(`((?:Invalid|Unsupported|Duplicate) value):.*`), "$1"},
	// Each try raises this count, and each new reason would be sent.
	{regexp.MustCompile(` *\(retried \d+ times\)\.?`), ""},
}, logins, []cut{
	{regexp.MustCompile(`(?i)([\w-]*(?:password|passwd|secret|token|credential|key)[\w-]*["']?\s*[=:]\s*)("[^"]*"|'[^']*'|\S+)`), "${1}" + hidden},
	secretFlag,
	{regexp.MustCompile(`((?:^|\s)--?[A-Za-z][\w-]*[ =]+)("[^"]*"|'[^']*'|[^\s-]\S*)`), "${1}" + hidden},
})

func without(cuts []cut, text string) string {
	for _, cut := range cuts {
		text = cut.form.ReplaceAllString(text, cut.to)
	}
	return text
}

func withoutOutput(message string) string {
	text, _, _ := strings.Cut(strings.TrimSpace(message), "\n")
	text = without(cuts, text)
	text = longWord.ReplaceAllStringFunc(text, func(word string) string {
		if looksRandom(word) {
			return hidden
		}
		return word
	})
	return strings.TrimSpace(text)
}

var longWord = regexp.MustCompile(`[\w+=-]{16,}`)

// looksRandom is whether word mixes digits and letters as tokens do and Kubernetes names rarely do.
func looksRandom(word string) bool {
	upper, lower, digit := false, false, false
	for _, r := range word {
		upper = upper || r >= 'A' && r <= 'Z'
		lower = lower || r >= 'a' && r <= 'z'
		digit = digit || r >= '0' && r <= '9'
	}
	return digit && (upper && lower || (upper || lower) && len(word) >= 24 && !strings.Contains(word, "-"))
}
