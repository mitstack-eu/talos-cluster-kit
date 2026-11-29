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
// Synced, and every Application b names still reads Healthy.
func (b Baseline) Gate(read report.Read) (string, error) {
	etcd, err := read.EtcdMembers()
	if err != nil {
		return "", err
	}
	if failed := membersBack("etcd", b.Etcd, etcd, "healthy"); failed != "" {
		return failed, nil
	}
	openBao, _, err := read.OpenBaoMembers()
	if err != nil {
		return "", err
	}
	if failed := membersBack("OpenBao", b.Unsealed, openBao, "unsealed"); failed != "" {
		return failed, nil
	}
	apps, err := read.Applications()
	if err != nil {
		return "", err
	}
	return applicationsBack(b.Healthy, apps), nil
}

// membersBack names each member read lists not serving, or each of was it no longer lists.
func membersBack(set string, was []string, members []report.Member, state string) string {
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
	components := 0
	var off []string
	for _, app := range apps {
		health[app.Name] = app.Health
		if !strings.HasPrefix(app.Name, rollout.ApplicationPrefix) {
			continue
		}
		components++
		if app.Health != healthy || app.Sync != synced {
			off = append(off, fmt.Sprintf("%s (%s, %s)", app.Name, app.Health, app.Sync))
		}
	}
	switch {
	case components == 0:
		return "the node report lists no kit component Application"
	case len(off) > 0:
		return "the kit component Application " + strings.Join(off, ", ") + " does not read Healthy and Synced"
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
