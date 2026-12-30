package robotcluster

import (
	"context"
	"encoding/binary"
	"hash/maphash"
	"math"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mitstack-eu/block-kit/helpers/reqcache"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator/clusterrepo"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
)

// renderCounts is how many releases a cluster rendered, and how many times it hashed one to find its rendering.
type renderCounts struct {
	releases, keys atomic.Int64
}

// heldRelease is a release one request rendered, with the rendering its files hash to once a read asks for it.
type heldRelease struct {
	release    rollout.Release
	repository string
	k          *Cluster
	// resealed is resealReason of the autoscaler's token among the release's components.
	resealed  string
	once      sync.Once
	rendering *Rendering
	err       error
}

// rendered is h's rendering, hashed once however many of the request's reads judge it.
func (h *heldRelease) rendered() (*Rendering, error) {
	h.once.Do(func() { h.rendering, h.err = h.k.RenderingOf(h.release, h.repository) })
	return h.rendering, h.err
}

type releasesKey struct{ k *Cluster }

// requestReleases holds each release one request rendered, by the fingerprint of what it rendered from.
type requestReleases struct {
	mu   sync.Mutex
	held map[renderingID]*heldRelease
}

// releaseOf is p's release for repo from st, rendered once within a request for the same plane, state, hosting and
// repository however many of its reads judge it; a context outside any request renders it each time.
func (k *Cluster) releaseOf(ctx context.Context, p controlplane.Plane, st controlplane.State, hosting bool, repo clusterrepo.Repo) (*heldRelease, error) {
	p = awaitingWorker(releasePlane(p, hosting, repo), st)
	held, err := reqcache.Immutable(ctx, releasesKey{k}, func() (*requestReleases, error) {
		return &requestReleases{held: map[renderingID]*heldRelease{}}, nil
	})
	if err != nil {
		return nil, err
	}
	from := releaseInputs(p, st, repo.FullName())
	held.mu.Lock()
	defer held.mu.Unlock()
	if h, ok := held.held[from]; ok {
		return h, nil
	}
	release, err := p.Release(st)
	if err != nil {
		return nil, err
	}
	k.renders.releases.Add(1)
	h := &heldRelease{release: release, repository: repo.FullName(), k: k}
	held.held[from] = h
	return h, nil
}

// releaseInputs hashes every value p and st hold, and repository, with two seeded maphash hashes, so a change of any
// of them, even in place behind a pointer, names another release. It leaves out p's Cloud API and every function,
// since a release renders with neither, and one call's reads hand the release different functions.
func releaseInputs(p controlplane.Plane, st controlplane.State, repository string) renderingID {
	// A subscribe sets KeepsGatewayCA and a status read does not, and a release renders the same for both.
	p.API, p.KeepsGatewayCA = nil, false
	var f inputHash
	for i, seed := range renderingSeeds {
		f.h[i].SetSeed(seed)
	}
	f.value(reflect.ValueOf(p))
	f.value(reflect.ValueOf(st))
	f.value(reflect.ValueOf(repository))
	var id renderingID
	for i := range f.h {
		id[i] = f.h[i].Sum64()
	}
	return id
}

type inputHash struct {
	h   [len(renderingID{})]maphash.Hash
	buf [8]byte
}

var timeType = reflect.TypeFor[time.Time]()

func (f *inputHash) bytes(b []byte) {
	f.uint(uint64(len(b)))
	for i := range f.h {
		_, _ = f.h[i].Write(b)
	}
}

func (f *inputHash) uint(n uint64) {
	binary.LittleEndian.PutUint64(f.buf[:], n)
	for i := range f.h {
		_, _ = f.h[i].Write(f.buf[:])
	}
}

// value writes v's kind and then its contents, each length before what it counts, so two different values never
// write the same sequence.
func (f *inputHash) value(v reflect.Value) {
	if onlyCode(v.Type()) {
		return
	}
	f.uint(uint64(v.Kind()))
	switch v.Kind() {
	case reflect.Bool:
		if v.Bool() {
			f.uint(1)
		} else {
			f.uint(0)
		}
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		f.uint(uint64(v.Int()))
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		f.uint(v.Uint())
	case reflect.Float32, reflect.Float64:
		f.uint(math.Float64bits(v.Float()))
	case reflect.Complex64, reflect.Complex128:
		f.uint(math.Float64bits(real(v.Complex())))
		f.uint(math.Float64bits(imag(v.Complex())))
	case reflect.String:
		f.bytes([]byte(v.String()))
	case reflect.Slice:
		if v.IsNil() {
			f.uint(0)
			return
		}
		f.uint(1)
		if v.Type().Elem().Kind() == reflect.Uint8 {
			f.bytes(v.Bytes())
			return
		}
		f.elements(v)
	case reflect.Array:
		f.elements(v)
	case reflect.Map:
		f.mapEntries(v)
	case reflect.Pointer, reflect.Interface:
		if v.IsNil() {
			f.uint(0)
			return
		}
		f.uint(1)
		if v.Kind() == reflect.Interface {
			f.bytes([]byte(v.Elem().Type().String()))
		}
		f.value(v.Elem())
	case reflect.Struct:
		if v.Type() == timeType && v.CanInterface() {
			b, _ := v.Interface().(time.Time).MarshalBinary()
			f.bytes(b)
			return
		}
		f.uint(uint64(v.NumField()))
		for i := range v.NumField() {
			f.value(v.Field(i))
		}
	default:
		// A channel or an unsafe pointer counts as present or absent.
		if v.IsNil() {
			f.uint(0)
		} else {
			f.uint(1)
		}
	}
}

// onlyCode is whether t holds functions alone, as a function, or a slice, array or pointer of them, does.
func onlyCode(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Func:
		return true
	case reflect.Slice, reflect.Array, reflect.Pointer:
		return onlyCode(t.Elem())
	}
	return false
}

func (f *inputHash) elements(v reflect.Value) {
	f.uint(uint64(v.Len()))
	for i := range v.Len() {
		f.value(v.Index(i))
	}
}

// mapEntries writes the sum of each entry's own hash, which no order of iteration changes.
func (f *inputHash) mapEntries(v reflect.Value) {
	if v.IsNil() {
		f.uint(0)
		return
	}
	f.uint(uint64(v.Len()) + 1)
	var sums [len(renderingID{})]uint64
	for it := v.MapRange(); it.Next(); {
		var entry inputHash
		for i, seed := range renderingSeeds {
			entry.h[i].SetSeed(seed)
		}
		entry.value(it.Key())
		entry.value(it.Value())
		for i := range sums {
			sums[i] += entry.h[i].Sum64()
		}
	}
	for _, sum := range sums {
		f.uint(sum)
	}
}
