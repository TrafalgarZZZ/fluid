package app

import (
	"context"
	"fmt"
	"reflect"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	datav1alpha1 "github.com/fluid-cloudnative/fluid/api/v1alpha1"
)

func TestWebhookWarmupWaitsForEachInformer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	informers := &blockingInformers{started: make(chan client.Object), synced: make(chan struct{})}
	warmup := &webhookCacheWarmup{cache: informers}
	result := make(chan error, 1)
	go func() { result <- warmup.Start(ctx) }()

	for _, expected := range []client.Object{
		&datav1alpha1.Dataset{},
		&appsv1.DaemonSet{},
		&corev1.PersistentVolumeClaim{},
		&corev1.PersistentVolume{},
		&corev1.ConfigMap{},
	} {
		select {
		case actual := <-informers.started:
			if reflect.TypeOf(actual) != reflect.TypeOf(expected) {
				t.Fatalf("started informer for %T, want %T", actual, expected)
			}
		case err := <-result:
			t.Fatalf("warmup ended before %T started: %v", expected, err)
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %T", expected)
		}
		if err := warmup.check(nil); err == nil {
			t.Fatalf("readiness passed before %T synced", expected)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case informers.synced <- struct{}{}:
		}
	}

	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for warmup.check(nil) != nil {
		select {
		case unexpected := <-informers.started:
			t.Fatalf("unexpected additional informer for %T", unexpected)
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal("readiness did not pass after all informers synced")
		}
	}
	cancel()
	if err := <-result; err != nil {
		t.Fatal(err)
	}
}

type blockingInformers struct {
	cache.Informers
	started chan client.Object
	synced  chan struct{}
}

func (c *blockingInformers) GetInformer(ctx context.Context, obj client.Object, opts ...cache.InformerGetOption) (cache.Informer, error) {
	var options cache.InformerGetOptions
	for _, opt := range opts {
		opt(&options)
	}
	if options.BlockUntilSynced == nil || !*options.BlockUntilSynced {
		return nil, fmt.Errorf("GetInformer for %T did not request a blocking sync", obj)
	}
	select {
	case c.started <- obj:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case <-c.synced:
		return nil, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
