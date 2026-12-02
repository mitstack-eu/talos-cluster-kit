// Each runner size renders its own scale set, whose maximum is the room its servers have for its job pods.
package components_test

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

// tenSmallJobs is a dedicated node that holds ten small job pods, its CPU the tightest of the three.
var tenSmallJobs = components.ServerRoom{Name: "robot-3041839", MilliCPU: 35000, Memory: 70000 << 20, WholeCores: 34}

func withRoom(room components.RunnerRoom) func(*components.RunnerInputs) {
	return func(in *components.RunnerInputs) { in.Room = room }
}

// scaleSets is each AutoscalingRunnerSet the set renders, by its name.
func scaleSets(t *testing.T, set components.Set) map[string]map[string]any {
	t.Helper()
	sets := map[string]map[string]any{}
	for _, doc := range testutil.Documents(t, testutil.Manifest(t, components.RunnerScaleSetName, set.Inline).Bytes) {
		if doc["kind"] == "AutoscalingRunnerSet" {
			sets[testutil.Field(t, doc, "metadata", "name").(string)] = doc
		}
	}
	return sets
}

func jobResources(t *testing.T, scaleSet map[string]any, container string) (cpu, memory resource.Quantity) {
	t.Helper()
	resources := testutil.Field(t, jobContainers(t, testutil.Field(t, scaleSet, "spec", "template", "spec"))[container], "resources")
	assert.Equal(t, testutil.Field(t, resources, "requests"), testutil.Field(t, resources, "limits"), "the %s container's limits; a pod is Guaranteed only when each limit equals its request", container)
	return resource.MustParse(fmt.Sprint(testutil.Field(t, resources, "requests", "cpu"))), resource.MustParse(fmt.Sprint(testutil.Field(t, resources, "requests", "memory")))
}

func TestRunnerRoom_MaxRunnersIsTheCloudPoolsMaximumTimesItsTypesRoomPlusEachReportedDedicatedNodesRoom(t *testing.T) {
	for _, tc := range []struct {
		name string
		room components.RunnerRoom
		want int
	}{
		{"a Cloud pool of at most 20 servers whose type holds two jobs", testutil.RunnerRoom(20, testutil.CX43Room), 40},
		{"the same pool and a dedicated node that holds ten", components.RunnerRoom{CloudPoolMax: 20, CloudPoolTypes: []components.ServerRoom{testutil.CX43Room}, DedicatedNodes: []components.ServerRoom{tenSmallJobs}}, 50},
		{"a dedicated node alone, with no Cloud pool", components.RunnerRoom{DedicatedNodes: []components.ServerRoom{tenSmallJobs}}, 10},
		{"a Cloud pool listing a type that holds one job beside one that holds two, which it may order instead", testutil.RunnerRoom(20, testutil.CPX32Room, testutil.CX43Room), 40},
		{"a Cloud pool listing only a type too small for one job", testutil.RunnerRoom(20, testutil.CX23Room), 0},
		{"a Cloud pool of at most no servers", testutil.RunnerRoom(0, testutil.CX43Room), 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, tc.room.MaxRunners(components.SmallRunner), "the most small jobs at once in %+v", tc.room)
		})
	}
}

func TestRunnerSize_JobPodsCountsOnlyWhatTheServersCPUItsMemoryAndItsWholeCoresAllHold(t *testing.T) {
	for _, tc := range []struct {
		name string
		size components.RunnerSize
		room components.ServerRoom
		want int
	}{
		{"small jobs on a cpx32, its three whole cores holding one two-core runner", components.SmallRunner, testutil.CPX32Room, 1},
		{"medium jobs on a cpx32", components.MediumRunner, testutil.CPX32Room, 1},
		{"large jobs on a cpx32, short of seven whole cores", components.LargeRunner, testutil.CPX32Room, 0},
		{"small jobs on a cx43", components.SmallRunner, testutil.CX43Room, 2},
		{"medium jobs on a cx43", components.MediumRunner, testutil.CX43Room, 2},
		{"large jobs on a cx43", components.LargeRunner, testutil.CX43Room, 1},
		{"small jobs on a cpx42", components.SmallRunner, testutil.CPX42Room, 2},
		{"medium jobs on a cpx42", components.MediumRunner, testutil.CPX42Room, 2},
		{"large jobs on a cpx42", components.LargeRunner, testutil.CPX42Room, 1},
		{"small jobs on a cx53", components.SmallRunner, testutil.CX53Room, 4},
		{"small jobs on a server short of memory alone", components.SmallRunner, components.ServerRoom{Name: "lean", MilliCPU: 20000, Memory: 2000 << 20, WholeCores: 19}, 0},
		{"small jobs on a server whose DaemonSets take more than it offers", components.SmallRunner, components.ServerRoom{Name: "full", MilliCPU: -50, Memory: -1, WholeCores: 3}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, tc.size.JobPods(tc.room), "%s on %s", tc.size, tc.room)
		})
	}
}

func TestWithRunners_RendersASmallAMediumAndALargeScaleSetEachLabelledByItsSizeWithItsOwnMaximum(t *testing.T) {
	sets := scaleSets(t, runnerSet(t, withRoom(testutil.RunnerRoom(4, testutil.CX43Room))))

	require.ElementsMatch(t, []string{"mitstack-ci", "mitstack-ci-medium", "mitstack-ci-large"}, slices.Collect(maps.Keys(sets)), "the scale sets, each the label a job of its size runs on")
	for name, want := range map[string]int{"mitstack-ci": 8, "mitstack-ci-medium": 8, "mitstack-ci-large": 4} {
		assert.Equal(t, name, testutil.Field(t, sets[name], "spec", "runnerScaleSetName"), "the label of %s", name)
		assert.EqualValues(t, want, testutil.Field(t, sets[name], "spec", "maxRunners"), "the most %s runners in a pool of four cx43s", name)
		assert.Equal(t, name+"-runner", testutil.Field(t, sets[name], "spec", "template", "spec", "serviceAccountName"), "the job pods' account of %s", name)
		assert.Equal(t, name+"-gha-rs-manager", testutil.Field(t, sets[name], "metadata", "annotations", "actions.github.com/cleanup-manager-role-name"), "the manager Role of %s", name)
	}
}

func TestWithRunners_GivesEachSizesRunnerWholeCoresAndItsDockerDaemonTheCPUAndMemoryOfTheSize(t *testing.T) {
	sets := scaleSets(t, runnerSet(t, withRoom(testutil.RunnerRoom(4, testutil.CX43Room))))

	for _, want := range []struct{ scaleSet, container, cpu, memory string }{
		{"mitstack-ci", "runner", "2000m", "3072Mi"},
		{"mitstack-ci", "dind", "1400m", "3072Mi"},
		{"mitstack-ci-medium", "runner", "3000m", "5120Mi"},
		{"mitstack-ci-medium", "dind", "450m", "1024Mi"},
		{"mitstack-ci-large", "runner", "7000m", "12288Mi"},
		{"mitstack-ci-large", "dind", "450m", "1024Mi"},
	} {
		cpu, memory := jobResources(t, sets[want.scaleSet], want.container)
		assert.Zero(t, cpu.Cmp(resource.MustParse(want.cpu)), "the %s %s container's CPU %s, want %s", want.scaleSet, want.container, &cpu, want.cpu)
		assert.Zero(t, memory.Cmp(resource.MustParse(want.memory)), "the %s %s container's memory %s, want %s", want.scaleSet, want.container, &memory, want.memory)
		assert.True(t, want.container == "dind" || cpu.MilliValue()%1000 == 0, "the %s runner's CPU %s; the static CPU manager gives a container cores of its own only for whole cores", want.scaleSet, &cpu)
	}
}

func TestWithRunners_GivesTheMediumRunnerRoomForOpenTofuVerifysPeakAboveTheRunnersBaseline(t *testing.T) {
	// The medium size must hold a tofu verify step, whose anonymous memory peaks at 2500MiB.
	const verifyPeak = 2500 << 20

	_, memory := jobResources(t, scaleSets(t, runnerSet(t))["mitstack-ci-medium"], "runner")

	assert.Greater(t, memory.Value(), int64(verifyPeak), "the medium runner's memory %s beside verify's peak", &memory)
}

func TestWithRunners_RendersNoScaleSetForASizeNoServerHasRoomFor(t *testing.T) {
	for _, tc := range []struct {
		name string
		room components.RunnerRoom
		want []string
	}{
		{"a Cloud pool of cpx32s, which hold no large job", testutil.RunnerRoom(20), []string{"mitstack-ci", "mitstack-ci-medium"}},
		{"a Cloud pool listing only a type too small for one job", testutil.RunnerRoom(20, testutil.CX23Room), nil},
		{"a Cloud pool of at most no servers and no dedicated node", testutil.RunnerRoom(0), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			set := runnerSet(t, withRoom(tc.room))
			sets := scaleSets(t, set)

			assert.ElementsMatch(t, tc.want, slices.Collect(maps.Keys(sets)), "the scale sets of %+v", tc.room)
			assert.NotContains(t, string(testutil.Manifest(t, components.RunnerScaleSetName, set.Inline).Bytes), "maxRunners: 0", "a scale set that runs no job")
		})
	}
}

func TestRunnerRoom_ShortfallsNameEachTypeThatHoldsNoJobAndARoomThatAddsUpToNoneWithTheirFigures(t *testing.T) {
	for _, tc := range []struct {
		name string
		room components.RunnerRoom
		want []string
	}{
		{"a type too small for one job beside one that holds them", testutil.RunnerRoom(20, testutil.CX23Room, testutil.CPX32Room), []string{"cx23", "1550m", "2700Mi", "3400m", "6144Mi"}},
		{"a pool listing only a type too small for one job", testutil.RunnerRoom(20, testutil.CX23Room), []string{"cx23", "1550m", "no server has room", "at most 20 servers"}},
		{"a pool of at most no servers and no dedicated node that has reported", testutil.RunnerRoom(0, testutil.CX43Room), []string{"no server has room", "at most 0 servers", "cx43 offers 7550m"}},
		{"a pool whose only type Hetzner does not publish", components.RunnerRoom{CloudPoolMax: 20, NotOffered: []string{"cx999"}}, []string{"no server has room"}},
		{"a pool of a negative maximum", testutil.RunnerRoom(-1, testutil.CX43Room), []string{"no server has room", "at most -1 servers"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			short := strings.Join(tc.room.Shortfalls(), "; ")

			for _, want := range tc.want {
				assert.Contains(t, short, want, "the shortfalls name the type and its figures")
			}
		})
	}
}

func TestRunnerRoom_ShortfallsAreNoneForARoomEveryTypeOfWhichHoldsASmallJobThoughNoneHoldsALargeOne(t *testing.T) {
	assert.Empty(t, testutil.RunnerRoom(20).Shortfalls(), "the shortfalls of a pool of cpx32s")
	assert.Empty(t, components.RunnerRoom{DedicatedNodes: []components.ServerRoom{tenSmallJobs}}.Shortfalls(), "the shortfalls of a dedicated node alone")
}

// largeJobNode is a dedicated node that holds one large job.
var largeJobNode = components.ServerRoom{Name: "robot-1", MilliCPU: 8000, Memory: 14 << 30, WholeCores: 8}

func TestRunnerRoom_ShortfallsLeadWithEachSizeThatRendersAndNoServerOnSaleHoldsAndNameEveryOtherStockGapOnlyAsANote(t *testing.T) {
	pool := func(notOffered ...string) components.RunnerRoom {
		room := testutil.RunnerRoom(20, testutil.CX43Room, testutil.CX53Room, testutil.CPX32Room)
		room.NotOffered = notOffered
		return room
	}
	withNode := pool("cx43", "cx53")
	withNode.DedicatedNodes = []components.ServerRoom{largeJobNode}
	onlyCX43 := components.RunnerRoom{CloudPoolMax: 20, CloudPoolTypes: []components.ServerRoom{testutil.CX43Room}, NotOffered: []string{"cx43"}}
	for _, tc := range []struct {
		name       string
		room       components.RunnerRoom
		leads      string
		wantShort  []string
		otherSizes []string
		wantNotes  []string
	}{
		{"cpx32 measured beside a published cx43 and a cx53 Hetzner sells nowhere", pool("cx53"), "", nil, nil,
			[]string{"cx53 is on sale in none of the pool's locations"}},
		{"cpx32 measured beside a cx43 Hetzner sells nowhere and a published cx53", pool("cx43"), "", nil, nil,
			[]string{"cx43 is on sale in none of the pool's locations"}},
		{"cpx32 measured beside a cx43 and a cx53 Hetzner sells nowhere, so no server on sale holds a large job", pool("cx43", "cx53"),
			"large jobs wait", []string{"7450m", "13312Mi", "7 whole cores", "cpx32 offers 3550m", "cx43", "cx53"},
			[]string{"small jobs wait", "medium jobs wait"},
			[]string{"cx43 is on sale in none of the pool's locations", "cx53 is on sale in none of the pool's locations"}},
		{"a cx43 and a cx53 Hetzner sells nowhere beside a dedicated node that holds a large job", withNode, "", nil, nil,
			[]string{"cx43 is on sale in none", "cx53 is on sale in none"}},
		{"a pool whose one type holds jobs by its published size though no location sells it now", onlyCX43,
			"small jobs wait", []string{"medium jobs wait", "large jobs wait", "3400m", "cx43"}, nil,
			[]string{"cx43 is on sale in none of the pool's locations", "until Hetzner sells it again"}},
		{"a pool of cpx32s beside a type Hetzner does not publish", components.RunnerRoom{CloudPoolMax: 20, CloudPoolTypes: []components.ServerRoom{testutil.CPX32Room}, NotOffered: []string{"cx999"}},
			"", nil, nil, []string{"cx999 is on sale in none of the pool's locations, and Hetzner publishes no such type"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			short, notes := strings.Join(tc.room.Shortfalls(), "; "), strings.Join(tc.room.Notes(), "; ")

			if tc.leads == "" {
				assert.Empty(t, short, "a stock gap that leaves every rendered size a server on sale holds no failure")
			} else {
				assert.True(t, strings.HasPrefix(short, tc.leads), "the shortfalls lead with the size, so a cut copy names it: %s", short)
			}
			for _, want := range tc.wantShort {
				assert.Contains(t, short, want, "the shortfall names the size's figures and the servers'")
			}
			for _, other := range tc.otherSizes {
				assert.NotContains(t, short, other, "a size a server on sale holds")
			}
			for _, want := range tc.wantNotes {
				assert.Contains(t, notes, want, "the notes name each stock gap")
			}
			assert.NotContains(t, short, "is on sale in none", "a stock gap is a note, not a shortfall")
		})
	}
}
