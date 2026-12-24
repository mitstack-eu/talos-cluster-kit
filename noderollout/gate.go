package noderollout

// The gate after a zone holds the next zone until what served as the zone started serves again.

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	"go.yaml.in/yaml/v4"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
)

const (
	healthy = "Healthy"
	synced  = "Synced"
)

// Baseline names, each sorted, what a node report read serving as a zone's rollout started: the Argo CD Applications
// that read Healthy, the OpenBao members that read unsealed, and the etcd members that read healthy.
type Baseline struct {
	Healthy, Unsealed, Etcd []string
	// WithoutOpenBao is whether the cluster runs no OpenBao, whose members the gate then judges none of, since a report
	// of such a cluster may list members it cannot reach.
	WithoutOpenBao bool
	// Components is the release the cluster runs, whose spread components may each wait for a location with no worker;
	// with none given the gate holds for each that waits.
	Components []components.Manifest
}

// ReadBaseline records what read finds serving as a zone starts, so the gate after the zone tells what it took down.
func ReadBaseline(read report.Read) (Baseline, error) {
	apps, err := read.Applications()
	if err != nil {
		return Baseline{}, err
	}
	openBao, _, err := read.OpenBaoMembers()
	if err != nil {
		return Baseline{}, err
	}
	etcd, err := read.EtcdMembers()
	if err != nil {
		return Baseline{}, err
	}
	b := Baseline{Healthy: []string{}, Unsealed: serving(openBao), Etcd: serving(etcd)}
	for _, app := range apps {
		if app.Health == healthy {
			b.Healthy = append(b.Healthy, app.Name)
		}
	}
	slices.Sort(b.Healthy)
	return b, nil
}

// unread names the first set b holds no member of, and is empty once each holds one.
func (b Baseline) unread() string {
	switch {
	case len(b.Etcd) == 0:
		return "etcd member healthy"
	case len(b.Unsealed) == 0 && !b.WithoutOpenBao:
		return "OpenBao member unsealed"
	case len(b.Healthy) == 0:
		return "Application Healthy"
	}
	return ""
}

func serving(members []report.Member) []string {
	out := []string{}
	for _, m := range members {
		if m.Reading != nil && m.Reading.Serving {
			out = append(out, m.Name)
		}
	}
	slices.Sort(out)
	return out
}

// RecordedBaseline reads back the baseline a rendered rollout's Job recorded as its zone started.
func RecordedBaseline(rendered []byte) (Baseline, error) {
	dec := yaml.NewDecoder(bytes.NewReader(rendered))
	for {
		var doc struct {
			Kind     string `yaml:"kind"`
			Metadata struct {
				Annotations map[string]string `yaml:"annotations"`
			} `yaml:"metadata"`
		}
		err := dec.Decode(&doc)
		if errors.Is(err, io.EOF) {
			return Baseline{}, errors.New("the rollout holds no Job")
		}
		if err != nil {
			return Baseline{}, fmt.Errorf("decoding the rollout: %w", err)
		}
		if doc.Kind != "Job" {
			continue
		}
		var b Baseline
		for annotation, names := range map[string]*[]string{HealthyAnnotation: &b.Healthy, UnsealedAnnotation: &b.Unsealed, EtcdAnnotation: &b.Etcd} {
			recorded, ok := doc.Metadata.Annotations[annotation]
			if !ok {
				return Baseline{}, fmt.Errorf("the rollout's Job carries no %s annotation", annotation)
			}
			*names = []string{}
			if recorded != "" {
				*names = strings.Split(recorded, ",")
			}
		}
		return b, nil
	}
}

// Gate names the first check read fails after the zone b was recorded for, and is empty once every etcd member and
// every OpenBao member read serving, none of those b names gone, every kit component Application reads Healthy and
// Synced, and every Application b names still reads Healthy; a set read or b lists none of fails it. It judges no
// OpenBao member of a cluster b records running none, and passes a component held up only by the one of its three
// instances that waits for a location with no worker.
func (b Baseline) Gate(read report.Read) (string, error) {
	etcd, err := read.EtcdMembers()
	if err != nil {
		return "", err
	}
	if failed := membersBack("etcd", b.Etcd, etcd, "healthy"); failed != "" {
		return failed, nil
	}
	if !b.WithoutOpenBao {
		openBao, _, err := read.OpenBaoMembers()
		if err != nil {
			return "", err
		}
		if failed := membersBack("OpenBao", b.Unsealed, openBao, "unsealed"); failed != "" {
			return failed, nil
		}
	}
	apps, err := read.Applications()
	if err != nil {
		return "", err
	}
	awaited, err := awaitedLocations(b.Components, read)
	if err != nil {
		return "", err
	}
	var voting []string
	for i, app := range apps {
		m := slices.IndexFunc(b.Components, func(m components.Manifest) bool { return app.Name == rollout.ApplicationPrefix+m.Name })
		switch {
		case m < 0 || app.Health == healthy:
		case b.Components[m].Votes:
			voting = append(voting, b.Components[m].Name)
		case awaited[b.Components[m].Name] != "":
			apps[i].Health = healthy
		}
	}
	failed := applicationsBack(b.Healthy, apps)
	if len(voting) > 0 {
		failed += fmt.Sprintf("; the instances of %s vote, and one more away could cost them their majority, so no node changes until each serves", listed(voting))
	}
	return failed, nil
}

// membersBack names each member read lists not serving, or each of was it no longer lists, and fails a set read lists
// none of or was names none of, since a set judged by no member reads serving whatever runs.
func membersBack(set string, was []string, members []report.Member, state string) string {
	switch {
	case len(members) == 0:
		return "the node report lists no " + set + " member"
	case len(was) == 0:
		return fmt.Sprintf("the zone's rollout recorded no %s member %s as it started", set, state)
	}
	var down []string
	listed := map[string]bool{}
	for _, m := range members {
		listed[m.Name] = true
		if m.Reading == nil || !m.Reading.Serving {
			down = append(down, m.Name)
		}
	}
	if len(down) > 0 {
		return fmt.Sprintf("%s reads %s not %s", set, strings.Join(down, ", "), state)
	}
	var gone []string
	for _, name := range was {
		if !listed[name] {
			gone = append(gone, name)
		}
	}
	if len(gone) > 0 {
		return fmt.Sprintf("%s lists no member %s, which read %s as the zone started", set, strings.Join(gone, ", "), state)
	}
	return ""
}

// applicationsBack names each kit component Application not Healthy and Synced, or each of healthy no longer Healthy.
func applicationsBack(healthyAtStart []string, apps []report.Application) string {
	health := map[string]string{}
	kitComponents := 0
	var off []string
	for _, app := range apps {
		health[app.Name] = app.Health
		if !strings.HasPrefix(app.Name, rollout.ApplicationPrefix) {
			continue
		}
		kitComponents++
		if app.Health != healthy || app.Sync != synced {
			off = append(off, fmt.Sprintf("%s (%s, %s)", app.Name, app.Health, app.Sync))
		}
	}
	switch {
	case kitComponents == 0:
		return "the node report lists no kit component Application"
	case len(off) > 0:
		return "the kit component Application " + strings.Join(off, ", ") + " does not read Healthy and Synced"
	case len(healthyAtStart) == 0:
		return "the zone's rollout recorded no Application Healthy as it started"
	}
	var sick []string
	for _, name := range healthyAtStart {
		if health[name] != healthy {
			sick = append(sick, fmt.Sprintf("%s (%s)", name, cmp.Or(health[name], "not listed")))
		}
	}
	if len(sick) > 0 {
		return "the Application " + strings.Join(sick, ", ") + " read Healthy as the zone started and does not now"
	}
	return ""
}
