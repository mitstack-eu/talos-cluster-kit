package components

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/api/resource"
)

// RunnerSize is one size of job the org's runners take, each run by a scale set of its own whose label names it.
type RunnerSize struct {
	// Name ends the label of every size but the small one, whose label is the runner inputs' ScaleSet.
	Name         string
	runner, dind containerSize
}

// The runner container of each size asks for whole cores, so the static CPU manager keeps them for it alone.
var (
	SmallRunner = RunnerSize{
		Name:   "small",
		runner: containerSize{CPU: "2000m", Memory: "3072Mi"},
		dind:   containerSize{CPU: "1400m", Memory: "3072Mi"},
	}
	MediumRunner = RunnerSize{
		Name:   "medium",
		runner: containerSize{CPU: "3000m", Memory: "5120Mi"},
		dind:   containerSize{CPU: "450m", Memory: "1024Mi"},
	}
	LargeRunner = RunnerSize{
		Name:   "large",
		runner: containerSize{CPU: "4000m", Memory: "7168Mi"},
		dind:   containerSize{CPU: "3450m", Memory: "6144Mi"},
	}
)

// RunnerSizes are the sizes in the order their scale sets render, the small one first.
var RunnerSizes = []RunnerSize{SmallRunner, MediumRunner, LargeRunner}

// MilliPerCore is the millicores of one core, the unit the static CPU manager gives a container cores of its own in.
const MilliPerCore = 1000

// ServerRoom is what one server offers job pods once its DaemonSets have theirs, and the whole cores the static CPU
// manager can give containers of their own there, which is its allocatable CPU rounded down to whole cores.
type ServerRoom struct {
	// Name is the server type's, or the dedicated node's.
	Name             string
	MilliCPU, Memory int64
	WholeCores       int64
	// Processors is how many processors a server of the type has, all of which count toward a pool's ceiling, those its
	// DaemonSets and Talos take among them.
	Processors int
}

func (s ServerRoom) String() string {
	return fmt.Sprintf("%s offers %dm CPU, %dMi and %d whole cores beside its DaemonSets", s.Name, s.MilliCPU, s.Memory>>20, s.WholeCores)
}

// RunnerRoom is the servers whose room a scale set's maximum adds up: as many servers of the types the Cloud pool lists
// as its maximum and its processor ceiling allow, and each dedicated node a node report has read.
type RunnerRoom struct {
	// CloudPoolMax is the most servers the Cloud pool runs at once.
	CloudPoolMax int
	// CloudPoolMaxProcessors is the most processors the Cloud pool's servers have together, 0 for no such ceiling.
	CloudPoolMaxProcessors int
	// CloudPoolTypes is what one server of each type the Cloud pool lists and Hetzner publishes offers job pods, in
	// the pool's order.
	CloudPoolTypes []ServerRoom
	// DedicatedNodes is what each dedicated node offers job pods by its newest node report; a dedicated server no
	// report has read yet is absent, so it adds no room.
	DedicatedNodes []ServerRoom
	// UnreportedDedicated names the node of each dedicated server no node report has read yet, which adds no room.
	UnreportedDedicated []string
	// NotOffered names each type the Cloud pool lists that no location of it sells now; one Hetzner publishes keeps its
	// room in CloudPoolTypes, so a stock blip lowers no maximum, and one it does not publish adds none.
	NotOffered []string
}

// jobPod is what the scheduler reserves for a job pod of the size: its runner beside the dind sidecar, or an init
// container while it runs, whichever asks more.
func (s RunnerSize) jobPod() (milliCPU, memory int64) {
	runner, dind, init, copying := quantities(s.runner), quantities(s.dind), quantities(jobInitSize), quantities(jobCopySize)
	return max(runner.milliCPU+dind.milliCPU, init.milliCPU, copying.milliCPU), max(runner.memory+dind.memory, init.memory, copying.memory)
}

func (s RunnerSize) wholeCores() int64 { return quantities(s.runner).milliCPU / MilliPerCore }

func (s RunnerSize) String() string {
	cpu, memory := s.jobPod()
	return fmt.Sprintf("a %s job asks %dm CPU, %dMi and %d whole cores", s.Name, cpu, memory>>20, s.wholeCores())
}

// JobPods is how many job pods of the size one server of room holds, by its CPU, its memory and its whole cores.
func (s RunnerSize) JobPods(room ServerRoom) int {
	cpu, memory := s.jobPod()
	pods := min(room.MilliCPU/cpu, room.Memory/memory, room.WholeCores/s.wholeCores())
	return int(max(pods, 0))
}

// MaxRunners is the maximum of size's scale set: the most servers the Cloud pool runs of the type the autoscaler orders
// for its jobs times the job pods one holds, plus each dedicated node's.
func (r RunnerRoom) MaxRunners(size RunnerSize) int {
	ordered, pods := r.orderedType(size)
	total := r.mostServers(ordered) * pods
	for _, node := range r.DedicatedNodes {
		total += size.JobPods(node)
	}
	return total
}

// mostServers is how many servers of t alone the Cloud pool runs at once, within its maximum and its processor ceiling.
func (r RunnerRoom) mostServers(t ServerRoom) int {
	if r.CloudPoolMaxProcessors == 0 {
		return r.CloudPoolMax
	}
	return min(r.CloudPoolMax, r.CloudPoolMaxProcessors/max(t.Processors, 1))
}

// orderedType is the first listed Cloud pool type the pool runs a server of that holds a job of size, the one the
// scale set's maximum counts servers of, and how many it holds.
func (r RunnerRoom) orderedType(size RunnerSize) (ordered ServerRoom, pods int) {
	for _, t := range r.CloudPoolTypes {
		if held := size.JobPods(t); held > 0 && r.mostServers(t) > 0 {
			return t, held
		}
	}
	return ServerRoom{}, 0
}

// Capacity names in one clause each rendered size's maximum and the servers that hold its jobs, then each dedicated
// server no node report has read; the engine keeps only the first few bytes of a detail, so the clause stays short.
func (r RunnerRoom) Capacity() []string {
	var lines []string
	if sizes := r.Rendered(); len(sizes) > 0 {
		maxima := make([]string, len(sizes))
		for i, size := range sizes {
			maxima[i] = fmt.Sprintf("%s %d", size.Name, r.MaxRunners(size))
		}
		within := ""
		if r.CloudPoolMaxProcessors > 0 {
			within = fmt.Sprintf(" within %d Cloud processors", r.CloudPoolMaxProcessors)
		}
		lines = append(lines, "runners at once: "+series(maxima)+within+", on "+strings.Join(r.holders(sizes), " and "))
	}
	for _, node := range r.UnreportedDedicated {
		lines = append(lines, node+" adds no room until a node report reads it")
	}
	return lines
}

// holders names how many jobs of each size the Cloud pool's servers hold across its maximum, then what each dedicated
// node that holds any of them holds.
func (r RunnerRoom) holders(sizes []RunnerSize) []string {
	var held []string
	if cloud := r.cloudHolders(sizes); cloud != "" {
		held = append(held, cloud)
	}
	for _, node := range r.DedicatedNodes {
		counts, total := make([]string, len(sizes)), 0
		for i, size := range sizes {
			pods := size.JobPods(node)
			counts[i], total = strconv.Itoa(pods), total+pods
		}
		if total > 0 {
			held = append(held, node.Name+" holding "+series(counts))
		}
	}
	return held
}

// cloudHolders names the jobs of each size a server of the type the autoscaler orders for it holds, naming each
// figure's type only when that type differs by size, and nothing when the pool holds none.
func (r RunnerRoom) cloudHolders(sizes []RunnerSize) string {
	counts, typed := make([]string, len(sizes)), make([]string, len(sizes))
	var servers []string
	for i, size := range sizes {
		ordered, pods := r.orderedType(size)
		counts[i], typed[i] = strconv.Itoa(pods), strconv.Itoa(pods)
		if pods > 0 {
			typed[i] += " as a " + ordered.Name
			if most := fmt.Sprintf("%d %s", r.mostServers(ordered), ordered.Name); !slices.Contains(servers, most) {
				servers = append(servers, most)
			}
		}
	}
	switch {
	case len(servers) == 0:
		return ""
	case len(servers) == 1:
		return fmt.Sprintf("%s holding %s each", servers[0], series(counts))
	case r.CloudPoolMaxProcessors > 0:
		return fmt.Sprintf("%s each holding %s", strings.Join(servers, " or "), series(typed))
	}
	return fmt.Sprintf("%d servers each holding %s", r.CloudPoolMax, series(typed))
}

// series joins words as a sentence lists them: "a", "a and b", "a, b and c".
func series(words []string) string {
	if len(words) < 2 {
		return strings.Join(words, "")
	}
	return strings.Join(words[:len(words)-1], ", ") + " and " + words[len(words)-1]
}

// Shortfalls names, with its figures, each size whose scale set renders while no server on sale holds a job of it, then
// each Cloud pool type that holds no small job and the room as a whole when it adds up to none; each line about a size
// starts with its name, since the engine keeps only the first few bytes of a detail.
func (r RunnerRoom) Shortfalls() []string {
	var short []string
	onSale := r.onSale()
	for _, size := range RunnerSizes {
		if r.MaxRunners(size) <= 0 || slices.ContainsFunc(onSale, func(s ServerRoom) bool { return size.JobPods(s) > 0 }) {
			continue
		}
		short = append(short, fmt.Sprintf("%s jobs wait: no server on sale holds one, since %s, %s", size.Name, size, r.describeOnSale(onSale)))
	}
	for _, t := range r.CloudPoolTypes {
		if SmallRunner.JobPods(t) == 0 {
			short = append(short, fmt.Sprintf("the Cloud pool's type %s, and %s, so it holds no job", t, SmallRunner))
		}
	}
	if r.MaxRunners(SmallRunner) <= 0 {
		short = append(short, fmt.Sprintf("no server has room for a job, so no scale set renders, since %s, and %s", SmallRunner, r.describe()))
	}
	return short
}

// Rendered is each size the room holds a job of, in the order their scale sets render.
func (r RunnerRoom) Rendered() []RunnerSize {
	var sizes []RunnerSize
	for _, size := range RunnerSizes {
		if r.MaxRunners(size) > 0 {
			sizes = append(sizes, size)
		}
	}
	return sizes
}

// Misfits names, with their figures, each rendered size no server of r's Cloud pool types holds a job of, then each of
// those types that holds no small job. r is the room of a fresh server of each type an autoscaler's node groups order,
// so a pending job of a size it names never makes the autoscaler order a server.
func (r RunnerRoom) Misfits(rendered []RunnerSize) []string {
	var misfits []string
	for _, size := range rendered {
		if slices.ContainsFunc(r.CloudPoolTypes, func(t ServerRoom) bool { return size.JobPods(t) > 0 }) {
			continue
		}
		each := make([]string, 0, len(r.CloudPoolTypes))
		for _, t := range r.CloudPoolTypes {
			each = append(each, t.String())
		}
		misfits = append(misfits, fmt.Sprintf("%s jobs fit no fresh server of the node groups' types, since %s, while %s",
			size.Name, size, strings.Join(each, "; ")))
	}
	for _, t := range r.CloudPoolTypes {
		if SmallRunner.JobPods(t) == 0 {
			misfits = append(misfits, fmt.Sprintf("the node groups' type %s, and %s, so it holds no job", t, SmallRunner))
		}
	}
	return misfits
}

// Notes names each listed type no location of the Cloud pool sells now, which fails no health while a server on sale
// still holds each rendered size.
func (r RunnerRoom) Notes() []string {
	notes := make([]string, 0, len(r.NotOffered))
	for _, name := range r.NotOffered {
		if r.offeredType(name) {
			notes = append(notes, fmt.Sprintf("the Cloud pool's type %s is on sale in none of the pool's locations, so the pool orders none until Hetzner sells it again, while each scale set's maximum still counts the first listed type that holds its job", name))
		} else {
			notes = append(notes, fmt.Sprintf("the Cloud pool's type %s is on sale in none of the pool's locations, and Hetzner publishes no such type, so it adds no room", name))
		}
	}
	return notes
}

func (r RunnerRoom) offeredType(name string) bool {
	return slices.ContainsFunc(r.CloudPoolTypes, func(t ServerRoom) bool { return t.Name == name })
}

// onSale is each Cloud pool type some location of the pool sells now, and each dedicated node, which is never sold out.
func (r RunnerRoom) onSale() []ServerRoom {
	servers := make([]ServerRoom, 0, len(r.CloudPoolTypes)+len(r.DedicatedNodes))
	for _, t := range r.CloudPoolTypes {
		if !slices.Contains(r.NotOffered, t.Name) {
			servers = append(servers, t)
		}
	}
	return append(servers, r.DedicatedNodes...)
}

func (r RunnerRoom) describeOnSale(onSale []ServerRoom) string {
	described := "and no Cloud pool type is on sale and no dedicated node has reported"
	if len(onSale) > 0 {
		each := make([]string, 0, len(onSale))
		for _, s := range onSale {
			each = append(each, s.String())
		}
		described = "while of the servers on sale " + strings.Join(each, "; ")
	}
	unsold := slices.DeleteFunc(slices.Clone(r.NotOffered), func(name string) bool { return !r.offeredType(name) })
	if len(unsold) == 0 {
		return described
	}
	return fmt.Sprintf("%s, and the pool's locations sell none of %s now", described, strings.Join(unsold, ", "))
}

func (r RunnerRoom) describe() string {
	servers := make([]string, 0, len(r.CloudPoolTypes)+len(r.DedicatedNodes))
	for _, t := range r.CloudPoolTypes {
		servers = append(servers, t.String())
	}
	for _, node := range r.DedicatedNodes {
		servers = append(servers, node.String())
	}
	if len(servers) == 0 {
		return fmt.Sprintf("the Cloud pool of at most %d servers lists no type Hetzner publishes and no dedicated node has reported", r.CloudPoolMax)
	}
	return fmt.Sprintf("of the Cloud pool of at most %d servers and the reported dedicated nodes, %s", r.CloudPoolMax, strings.Join(servers, "; "))
}

type request struct{ milliCPU, memory int64 }

func quantities(c containerSize) request {
	cpu, memory := resource.MustParse(c.CPU), resource.MustParse(c.Memory)
	return request{milliCPU: cpu.MilliValue(), memory: memory.Value()}
}
