package watcher

import (
	"context"
	"maps"
	"slices"
	"sync"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/tools/cache"
)

const labelled = resourceLabel + "," + subscriptionLabel

// mirror holds each object the watcher reads as the API server last gave it, and knows which kinds it can no longer read.
type mirror struct {
	logf    func(format string, args ...any)
	changed chan struct{}

	mu    sync.Mutex
	kinds map[string]*kind
	// lists counts the full lists taken, each of which may hold changes no watch told of.
	lists int
}

// kind is one kind of object, and the store its reflector writes to.
type kind struct {
	mirror  *mirror
	name    string
	reader  cache.ListerWatcher
	objects map[string]any
	read    bool
	problem string
}

func newMirror(cfg Config, logf func(string, ...any)) *mirror {
	m := &mirror{logf: logf, changed: make(chan struct{}, 1), kinds: map[string]*kind{}}
	apps, batch, core := cfg.Kube.AppsV1(), cfg.Kube.BatchV1(), cfg.Kube.CoreV1()
	read(m, "deployments", labelled, apps.Deployments(""))
	read(m, "statefulsets", labelled, apps.StatefulSets(""))
	read(m, "daemonsets", labelled, apps.DaemonSets(""))
	read(m, "cronjobs", labelled, batch.CronJobs(""))
	read(m, "jobs", labelled, batch.Jobs(""))
	read(m, "pods", labelled, core.Pods(""))
	read(m, "nodes", "", core.Nodes())
	if cfg.ArgoCDNamespace != "" {
		read(m, "applications", "", custom(cfg.Dynamic, "argoproj.io", "applications", cfg.ArgoCDNamespace))
	}
	if cfg.RunnersNamespace != "" {
		read(m, "ephemeralrunners", "", custom(cfg.Dynamic, "actions.github.com", "ephemeralrunners", cfg.RunnersNamespace))
	}
	return m
}

func custom(client dynamic.Interface, group, name, namespace string) dynamic.ResourceInterface {
	return client.Resource(schema.GroupVersionResource{Group: group, Version: "v1alpha1", Resource: name}).Namespace(namespace)
}

// client is what each typed and each dynamic client offers for one kind.
type client[L runtime.Object] interface {
	List(ctx context.Context, opts metav1.ListOptions) (L, error)
	Watch(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error)
}

func read[L runtime.Object](m *mirror, name, selector string, from client[L]) {
	k := &kind{mirror: m, name: name, objects: map[string]any{}}
	k.reader = reader{&cache.ListWatch{
		ListWithContextFunc: func(ctx context.Context, opts metav1.ListOptions) (runtime.Object, error) {
			opts.LabelSelector = selector
			list, err := from.List(ctx, opts)
			k.answered(ctx, err)
			return list, err
		},
		WatchFuncWithContext: func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
			opts.LabelSelector = selector
			events, err := from.Watch(ctx, opts)
			k.answered(ctx, err)
			if err != nil {
				// Only this error has the reflector list again, which is what makes the kind readable.
				return nil, apierrors.NewResourceExpired("the watch could not be opened")
			}
			return events, nil
		},
	}}
	m.kinds[name] = k
}

// reader has the reflector open with a list, whose failure the watcher sees, where a streamed one would hide it.
type reader struct{ *cache.ListWatch }

func (reader) IsWatchListSemanticsUnSupported() bool { return true }

// follow keeps the mirror up to date until ctx ends.
func (m *mirror) follow(ctx context.Context) {
	var following sync.WaitGroup
	for _, k := range m.kinds {
		reflector := cache.NewReflectorWithOptions(k.reader, nil, k, cache.ReflectorOptions{Name: k.name, TypeDescription: k.name})
		following.Go(func() { reflector.RunWithContext(ctx) })
	}
	following.Wait()
}

// objects is everything the mirror holds, and false while a kind cannot be read, with the count of full lists behind it.
func (m *mirror) objects() (Objects, int, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, k := range m.kinds {
		if !k.read {
			return Objects{}, m.lists, false
		}
	}
	return Objects{
		Deployments:  held[*appsv1.Deployment](m, "deployments"),
		StatefulSets: held[*appsv1.StatefulSet](m, "statefulsets"),
		DaemonSets:   held[*appsv1.DaemonSet](m, "daemonsets"),
		CronJobs:     held[*batchv1.CronJob](m, "cronjobs"),
		Jobs:         held[*batchv1.Job](m, "jobs"),
		Pods:         held[*corev1.Pod](m, "pods"),
		Nodes:        held[*corev1.Node](m, "nodes"),
		Applications: held[*unstructured.Unstructured](m, "applications"),
		Runners:      held[*unstructured.Unstructured](m, "ephemeralrunners"),
	}, m.lists, true
}

// held is every object of the named kind in the order of their names, and none of a kind the cluster does not hold.
func held[T any](m *mirror, name string) []T {
	k, read := m.kinds[name]
	if !read {
		return nil
	}
	objects := make([]T, 0, len(k.objects))
	for _, key := range slices.Sorted(maps.Keys(k.objects)) {
		objects = append(objects, k.objects[key].(T))
	}
	return objects
}

// answered notes a list or a watch the API server did not give, and logs each new problem once.
func (k *kind) answered(ctx context.Context, err error) {
	if err == nil || ctx.Err() != nil {
		return
	}
	k.change(func() {
		if k.problem != err.Error() {
			k.problem = err.Error()
			k.mirror.logf("%s cannot be read (%v), so mitstack hears nothing until they can", k.name, err)
		}
		k.read = false
	})
}

func (k *kind) change(apply func()) {
	k.mirror.mu.Lock()
	defer k.mirror.mu.Unlock()
	apply()
	select {
	case k.mirror.changed <- struct{}{}:
	default:
	}
}

func (k *kind) put(object any) error {
	key, err := cache.MetaNamespaceKeyFunc(object)
	if err != nil {
		return err
	}
	k.change(func() {
		if _, held := k.objects[key]; !held || noted(object) {
			k.objects[key] = object
		}
	})
	return nil
}

// noted is whether a workload's controller has taken up its newest version. Until then its status speaks of the version
// before, and a mere annotation raises a Deployment's version too, so the mirror waits for the controller's own update.
func noted(object any) bool {
	switch w := object.(type) {
	case *appsv1.Deployment:
		return w.Status.ObservedGeneration >= w.Generation
	case *appsv1.StatefulSet:
		return w.Status.ObservedGeneration >= w.Generation
	case *appsv1.DaemonSet:
		return w.Status.ObservedGeneration >= w.Generation
	}
	return true
}

func (k *kind) Add(object any) error    { return k.put(object) }
func (k *kind) Update(object any) error { return k.put(object) }

func (k *kind) Delete(object any) error {
	key, err := cache.DeletionHandlingMetaNamespaceKeyFunc(object)
	if err != nil {
		return err
	}
	k.change(func() { delete(k.objects, key) })
	return nil
}

func (k *kind) Replace(objects []any, _ string) error {
	listed := make(map[string]any, len(objects))
	for _, object := range objects {
		key, err := cache.MetaNamespaceKeyFunc(object)
		if err != nil {
			return err
		}
		listed[key] = object
	}
	k.change(func() {
		if k.problem != "" {
			k.mirror.logf("%s can be read again", k.name)
		}
		k.objects, k.read, k.problem = listed, true, ""
		k.mirror.lists++
	})
	return nil
}

func (k *kind) Resync() error { return nil }
