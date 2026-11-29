package components

import (
	"fmt"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/api/resource"
)

// RunnerSize is one size of job the org's runners take, each run by a scale set of its own whose label names it.
type RunnerSize struct {
	// Name ends the label of every size but the small one, whose label is the runner inputs' ScaleSet.
	Name   string
	runner containerSize
}

// The runner container of each size asks for whole cores, so the static CPU manager keeps them for it alone.
var (
	SmallRunner  = RunnerSize{Name: "small", runner: containerSize{CPU: "2000m", Memory: "1536Mi"}}
	MediumRunner = RunnerSize{Name: "medium", runner: containerSize{CPU: "3000m", Memory: "5120Mi"}}
	LargeRunner  = RunnerSize{Name: "large", runner: containerSize{CPU: "7000m", Memory: "12288Mi"}}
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
}

func (s ServerRoom) String() string {
	return fmt.Sprintf("%s offers %dm CPU, %dMi and %d whole cores beside its DaemonSets", s.Name, s.MilliCPU, s.Memory>>20, s.WholeCores)
}

// RunnerRoom is the servers whose room a scale set's maximum adds up: the Cloud pool's maximum of servers of any type
// it lists, and each dedicated node a node report has read.
type RunnerRoom struct {
	// CloudPoolMax is the most servers the Cloud pool runs at once.
	CloudPoolMax int
	// CloudPoolTypes is what one server of each type the Cloud pool lists offers job pods.
	CloudPoolTypes []ServerRoom
	// DedicatedNodes is what each dedicated node offers job pods by its newest node report; a dedicated server no
	// report has read yet is absent, so it adds no room.
	DedicatedNodes []ServerRoom
	// NotOffered names each type the Cloud pool lists that no location of it sells now; one Hetzner publishes keeps its
	// room in CloudPoolTypes, so a stock blip lowers no maximum, and one it does not publish adds none.
	NotOffered []string
}

// jobPod is what the scheduler reserves for a job pod of the size: its runner beside the dind sidecar, or an init
// container while it runs, whichever asks more.
func (s RunnerSize) jobPod() (milliCPU, memory int64) {
	runner, dind, init := quantities(s.runner), quantities(jobDindSize), quantities(jobInitSize)
	return max(runner.milliCPU+dind.milliCPU, init.milliCPU), max(runner.memory+dind.memory, init.memory)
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

// MaxRunners is the most jobs of size that run at once: the Cloud pool's maximum times the most job pods a server of
// any type it lists holds, since it may order any of them, plus each dedicated node's.
func (r RunnerRoom) MaxRunners(size RunnerSize) int {
	most := 0
	for _, t := range r.CloudPoolTypes {
		most = max(most, size.JobPods(t))
	}
	total := r.CloudPoolMax * most
	for _, node := range r.DedicatedNodes {
		total += size.JobPods(node)
	}
	return total
}

// Shortfalls names, with its figures, each Cloud pool type that holds no small job, each one no location of the pool
// sells now and the room as a whole when it adds up to none, leaving out a larger size no server holds, since its scale
// set does not render.
func (r RunnerRoom) Shortfalls() []string {
	var short []string
	for _, t := range r.CloudPoolTypes {
		if SmallRunner.JobPods(t) == 0 {
			short = append(short, fmt.Sprintf("the Cloud pool's type %s, and %s, so it holds no job", t, SmallRunner))
		}
	}
	for _, name := range r.NotOffered {
		if slices.ContainsFunc(r.CloudPoolTypes, func(t ServerRoom) bool { return t.Name == name }) {
			short = append(short, fmt.Sprintf("the Cloud pool's type %s is on sale in none of the pool's locations, so the pool orders none until Hetzner sells it again, while each scale set's maximum still counts its room", name))
		} else {
			short = append(short, fmt.Sprintf("the Cloud pool's type %s is on sale in none of the pool's locations, and Hetzner publishes no such type, so it adds no room", name))
		}
	}
	if r.MaxRunners(SmallRunner) <= 0 {
		short = append(short, fmt.Sprintf("no server has room for a job, so no scale set renders, since %s, and %s", SmallRunner, r.describe()))
	}
	return short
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
