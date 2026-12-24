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
var tenSmallJobs = components.ServerRoom{Name: "robot-1234567", MilliCPU: 35000, Memory: 70000 << 20, WholeCores: 34}

// cpx42Room is what a cpx42 offers job pods, the same published size as a cx43.
var cpx42Room = components.ServerRoom{Name: "cpx42", MilliCPU: testutil.CX43Room.MilliCPU, Memory: testutil.CX43Room.Memory, WholeCores: testutil.CX43Room.WholeCores}

var fourTypes = []components.ServerRoom{testutil.CX43Room, testutil.CPX32Room, testutil.CX53Room, cpx42Room}

func withRoom(room components.RunnerRoom) func(*components.RunnerInputs) {
	return func(in *components.RunnerInputs) { in.Room = room }
}

// cappedRoom is testutil.RunnerRoom's pool under a ceiling of processors in all.
func cappedRoom(cloudPoolMax, processors int, rooms ...components.ServerRoom) components.RunnerRoom {
	room := testutil.RunnerRoom(cloudPoolMax, rooms...)
	room.CloudPoolMaxProcessors = processors
	return room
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
		{"a Cloud pool of at most 20 servers whose type holds two jobs, and a dedicated node that holds ten", components.RunnerRoom{CloudPoolMax: 20, CloudPoolTypes: []components.ServerRoom{testutil.CX43Room}, DedicatedNodes: []components.ServerRoom{tenSmallJobs}}, 50},
		{"a dedicated node alone, with no Cloud pool", components.RunnerRoom{DedicatedNodes: []components.ServerRoom{tenSmallJobs}}, 10},
		{"a Cloud pool whose first type holds no job, so the autoscaler orders the next, a cpx32 holding one", testutil.RunnerRoom(20, testutil.CX23Room, testutil.CPX32Room, testutil.CX43Room), 20},
		{"a Cloud pool listing only a type too small for one job", testutil.RunnerRoom(20, testutil.CX23Room), 0},
		{"a Cloud pool of at most no servers", testutil.RunnerRoom(0, testutil.CX43Room), 0},
		{"a ceiling of 80 processors, which ten 8-processor cx43s fill before the pool's 20 servers", cappedRoom(20, 80, testutil.CX43Room), 20},
		{"the same ceiling on 4-processor cpx32s, which 20 servers fill, so the maximum is the same whichever type Hetzner sells", cappedRoom(20, 80, testutil.CPX32Room), 20},
		{"the same ceiling on 16-processor cx53s, which five servers fill", cappedRoom(20, 80, testutil.CX53Room), 20},
		{"a ceiling that ten cx43s leave 4 processors of, too few for another", cappedRoom(20, 84, testutil.CX43Room), 20},
		{"a ceiling the pool's 4 servers never reach", cappedRoom(4, 80, testutil.CX43Room), 8},
		{"a ceiling below one server's processors", cappedRoom(20, 4, testutil.CX43Room), 0},
		{"a ceiling of 80 beside a dedicated node, whose ten jobs it leaves alone", components.RunnerRoom{CloudPoolMax: 20, CloudPoolMaxProcessors: 80,
			CloudPoolTypes: []components.ServerRoom{testutil.CX43Room}, DedicatedNodes: []components.ServerRoom{tenSmallJobs}}, 30},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, tc.room.MaxRunners(components.SmallRunner), "the most small jobs at once in %+v", tc.room)
		})
	}
}

func TestRunnerRoom_CapacityNamesEachRenderedSizesMaximumWithItsFiguresAndEachDedicatedServerNoReportHasRead(t *testing.T) {
	withNode := testutil.RunnerRoom(20, testutil.CX43Room)
	withNode.DedicatedNodes = []components.ServerRoom{tenSmallJobs}
	unreported := testutil.RunnerRoom(20, testutil.CX43Room)
	unreported.UnreportedDedicated = []string{"robot-2999999"}
	wide := components.ServerRoom{Name: "wide", MilliCPU: 7400, Memory: 19000 << 20, WholeCores: 5}
	for _, tc := range []struct {
		name string
		room components.RunnerRoom
		want []string
	}{
		{"a Cloud pool of at most 20 cx43s, each holding two small jobs, two medium or one large", testutil.RunnerRoom(20, testutil.CX43Room),
			[]string{"runners at once: small 40, medium 40 and large 20, on 20 cx43 holding 2, 2 and 1 each"}},
		{"the same pool and a reported dedicated node that holds ten small jobs", withNode,
			[]string{"runners at once: small 50, medium 50 and large 24, on 20 cx43 holding 2, 2 and 1 each and robot-1234567 holding 10, 10 and 4"}},
		{"the same pool and a dedicated server no node report has read yet, which counts only the Cloud pool", unreported,
			[]string{"runners at once: small 40, medium 40 and large 20, on 20 cx43 holding 2, 2 and 1 each",
				"robot-2999999 adds no room until a node report reads it"}},
		{"a reported dedicated node alone, with no Cloud pool", components.RunnerRoom{DedicatedNodes: []components.ServerRoom{tenSmallJobs}},
			[]string{"runners at once: small 10, medium 10 and large 4, on robot-1234567 holding 10, 10 and 4"}},
		{"a pool of cpx32s, which holds no large job", testutil.RunnerRoom(6),
			[]string{"runners at once: small 6 and medium 6, on 6 cpx32 holding 1 and 1 each"}},
		{"a pool whose first type holding a job differs by size, so each figure names its type", testutil.RunnerRoom(20, wide, testutil.CX43Room),
			[]string{"runners at once: small 40, medium 20 and large 20, on 20 servers each holding 2 as a wide, 1 as a wide and 1 as a cx43"}},
		{"a pool of cx43, cpx32, cx53 and cpx42, whose first type, a cx43, holds every size", testutil.RunnerRoom(20, fourTypes...),
			[]string{"runners at once: small 40, medium 40 and large 20, on 20 cx43 holding 2, 2 and 1 each"}},
		{"the same pool while Hetzner sells its first type nowhere, which keeps that type's count", components.RunnerRoom{CloudPoolMax: 20, CloudPoolTypes: fourTypes, NotOffered: []string{"cx43"}},
			[]string{"runners at once: small 40, medium 40 and large 20, on 20 cx43 holding 2, 2 and 1 each"}},
		{"a pool whose first type, a cpx32, holds no large job, so large jobs count the next, a cx43", testutil.RunnerRoom(20, testutil.CPX32Room, testutil.CX43Room),
			[]string{"runners at once: small 20, medium 20 and large 20, on 20 servers each holding 1 as a cpx32, 1 as a cpx32 and 1 as a cx43"}},
		{"a dedicated server no node report has read and nothing else, which renders no scale set", components.RunnerRoom{UnreportedDedicated: []string{"robot-2999999"}},
			[]string{"robot-2999999 adds no room until a node report reads it"}},
		{"a pool whose ceiling of 80 processors ten of its 20 cx43s fill", cappedRoom(20, 80, testutil.CX43Room),
			[]string{"runners at once: small 20, medium 20 and large 10 within 80 Cloud processors, on 10 cx43 holding 2, 2 and 1 each"}},
		{"a pool whose ceiling is above what its maximum of 6 servers has", cappedRoom(6, 80, testutil.CX43Room),
			[]string{"runners at once: small 12, medium 12 and large 6 within 80 Cloud processors, on 6 cx43 holding 2, 2 and 1 each"}},
		{"a pool under a ceiling whose first type holding a job differs by size, so each type names how many servers fill it", cappedRoom(20, 80, testutil.CPX32Room, testutil.CX43Room),
			[]string{"runners at once: small 20, medium 20 and large 10 within 80 Cloud processors, on 20 cpx32 or 10 cx43 each holding 1 as a cpx32, 1 as a cpx32 and 1 as a cx43"}},
		{"a Cloud pool of at most no servers, which renders no scale set", testutil.RunnerRoom(0, testutil.CX43Room), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.room.Capacity()

			assert.Equal(t, tc.want, got, "the capacity of %+v", tc.room)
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
		{"large jobs on a cpx32, short of four whole cores", components.LargeRunner, testutil.CPX32Room, 0},
		{"small jobs on a cx43", components.SmallRunner, testutil.CX43Room, 2},
		{"medium jobs on a cx43", components.MediumRunner, testutil.CX43Room, 2},
		{"large jobs on a cx43", components.LargeRunner, testutil.CX43Room, 1},
		{"large jobs on a cx53", components.LargeRunner, testutil.CX53Room, 2},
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

func TestWithRunners_GivesEachSizesRunnerWholeCoresAndItsDockerDaemonTheSizesShareTheLargeOnesNoLessThanTheSmallOnes(t *testing.T) {
	sets := scaleSets(t, runnerSet(t, withRoom(testutil.RunnerRoom(4, testutil.CX43Room))))

	for name, want := range map[string]struct{ cpu, memory, dindCPU, dindMemory string }{
		"mitstack-ci":        {"2000m", "3072Mi", "1400m", "3072Mi"},
		"mitstack-ci-medium": {"3000m", "5120Mi", "450m", "1024Mi"},
		"mitstack-ci-large":  {"4000m", "7168Mi", "3450m", "6144Mi"},
	} {
		cpu, memory := jobResources(t, sets[name], "runner")
		dindCPU, dindMemory := jobResources(t, sets[name], "dind")
		assert.Zero(t, cpu.Cmp(resource.MustParse(want.cpu)), "the %s runner's CPU %s", name, &cpu)
		assert.Zero(t, memory.Cmp(resource.MustParse(want.memory)), "the %s runner's memory %s", name, &memory)
		assert.Zero(t, cpu.MilliValue()%1000, "the %s runner's CPU %s; the static CPU manager gives a container cores of its own only for whole cores", name, &cpu)
		assert.Zero(t, dindCPU.Cmp(resource.MustParse(want.dindCPU)), "the %s Docker daemon's CPU %s", name, &dindCPU)
		assert.Zero(t, dindMemory.Cmp(resource.MustParse(want.dindMemory)), "the %s Docker daemon's memory %s", name, &dindMemory)
	}
	smallCPU, smallMemory := jobResources(t, sets["mitstack-ci"], "dind")
	largeCPU, largeMemory := jobResources(t, sets["mitstack-ci-large"], "dind")
	assert.GreaterOrEqual(t, largeCPU.Cmp(smallCPU), 0, "a large job's Docker daemon gets %s CPU and a small one's %s, so its containers run slower on the larger size", &largeCPU, &smallCPU)
	assert.GreaterOrEqual(t, largeMemory.Cmp(smallMemory), 0, "a large job's Docker daemon gets %s memory and a small one's %s", &largeMemory, &smallMemory)
}

func TestWithRunners_CopiesTheRunnersFilesAtFullSpeedWithinWhatEachSizesJobPodReservesAnywayAndHoldsNoCoreOfItsOwnForIt(t *testing.T) {
	sets := scaleSets(t, runnerSet(t, withRoom(testutil.RunnerRoom(4, testutil.CX43Room))))
	require.Len(t, sets, len(components.RunnerSizes), "a scale set for each size")

	for name, set := range sets {
		cpu, memory := jobResources(t, set, "init-dind-externals")
		reservedCPU, reservedMemory := jobResources(t, set, "runner")
		dindCPU, dindMemory := jobResources(t, set, "dind")
		reservedCPU.Add(dindCPU)
		reservedMemory.Add(dindMemory)
		assert.Greater(t, cpu.MilliValue(), int64(components.MilliPerCore), "the copy's CPU %s in %s; cp runs on one core, which a lower limit throttles", &cpu, name)
		assert.NotZero(t, cpu.MilliValue()%components.MilliPerCore, "the copy's CPU %s in %s; the kubelet would hold whole cores for the copy until the job's pod ends", &cpu, name)
		assert.LessOrEqual(t, cpu.Cmp(reservedCPU), 0, "the copy's CPU %s in %s, whose runner and Docker daemon reserve %s", &cpu, name, &reservedCPU)
		assert.LessOrEqual(t, memory.Cmp(reservedMemory), 0, "the copy's memory %s in %s, whose runner and Docker daemon reserve %s", &memory, name, &reservedMemory)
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
			[]string{"cx43 is on sale in none of the pool's locations", "while each scale set's maximum still counts the first listed type that holds its job"}},
		{"cpx32 measured beside a cx43 and a cx53 Hetzner sells nowhere, so no server on sale holds a large job", pool("cx43", "cx53"),
			"large jobs wait", []string{"7450m", "13312Mi", "4 whole cores", "cpx32 offers 3550m", "cx43", "cx53"},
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

func TestRunnerRoom_RenderedIsEachSizeTheRoomHoldsAJobOfInTheOrderTheScaleSetsRender(t *testing.T) {
	assert.Equal(t, []components.RunnerSize{components.SmallRunner, components.MediumRunner}, testutil.RunnerRoom(6).Rendered(),
		"cpx32s hold a small and a medium job and no large one")
	assert.Equal(t, components.RunnerSizes, testutil.RunnerRoom(6, testutil.CX43Room).Rendered())
	assert.Empty(t, testutil.RunnerRoom(6, testutil.CX23Room).Rendered(), "a cx23 holds no job")
}

func TestRunnerRoom_MisfitsNameEachRenderedSizeNoFreshServerOfTheTypesHoldsAndEachTypeThatHoldsNoSmallJobWithTheirFigures(t *testing.T) {
	for _, tc := range []struct {
		name      string
		fresh     components.RunnerRoom
		rendered  []components.RunnerSize
		want, not []string
	}{
		{"a large scale set rendered while a fresh cpx32 holds no large job", testutil.RunnerRoom(6), components.RunnerSizes,
			[]string{"large jobs fit no fresh server of the node groups' types", "a large job asks 7450m CPU, 13312Mi and 4 whole cores", "cpx32 offers 3550m CPU"},
			[]string{"small jobs", "medium jobs"}},
		{"a listed cx23 that holds no small job beside a cx43 that holds every size", testutil.RunnerRoom(6, testutil.CX23Room, testutil.CX43Room), components.RunnerSizes,
			[]string{"the node groups' type cx23 offers 1550m CPU, 2700Mi and 1 whole cores beside its DaemonSets", "a small job asks 3400m CPU, 6144Mi and 2 whole cores"},
			[]string{"cx43 offers", "jobs fit no"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			misfits := strings.Join(tc.fresh.Misfits(tc.rendered), "; ")

			for _, want := range tc.want {
				assert.Contains(t, misfits, want, "the misfits name the size or the type with its figures")
			}
			for _, not := range tc.not {
				assert.NotContains(t, misfits, not)
			}
		})
	}
}

func TestRunnerRoom_MisfitsAreNoneWhileEveryRenderedSizeFitsATypeAndEveryTypeHoldsASmallJob(t *testing.T) {
	assert.Empty(t, testutil.RunnerRoom(6, testutil.CX43Room).Misfits(components.RunnerSizes), "cx43s hold every size")
	assert.Empty(t, testutil.RunnerRoom(6).Misfits([]components.RunnerSize{components.SmallRunner, components.MediumRunner}),
		"cpx32s hold each size that renders")
}
