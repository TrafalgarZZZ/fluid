package app

import (
	"context"
	"fmt"
	"net/http"
	"sync/atomic"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	datav1alpha1 "github.com/fluid-cloudnative/fluid/api/v1alpha1"
)

type webhookCacheWarmup struct {
	cache  cache.Informers
	synced atomic.Bool
}

func (*webhookCacheWarmup) NeedLeaderElection() bool { return false }

func (w *webhookCacheWarmup) Start(ctx context.Context) error {
	// The manager runs this after its cache starts. Look up each informer only
	// after the preceding one has synced, and leave Runtime informers on demand.
	for _, obj := range []client.Object{
		&datav1alpha1.Dataset{},
		&appsv1.DaemonSet{},
		&corev1.PersistentVolumeClaim{},
		&corev1.PersistentVolume{},
		&corev1.ConfigMap{},
	} {
		resource := fmt.Sprintf("%T", obj)
		start := time.Now()
		setupLog.Info("syncing webhook informer", "resource", resource)
		if _, err := w.cache.GetInformer(ctx, obj, cache.BlockUntilSynced(true)); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("sync webhook informer for %s: %w", resource, err)
		}
		setupLog.Info("webhook informer synced", "resource", resource, "duration", time.Since(start))
	}

	w.synced.Store(true)
	<-ctx.Done()
	return nil
}

func (w *webhookCacheWarmup) check(_ *http.Request) error {
	if !w.synced.Load() {
		return fmt.Errorf("webhook informer caches are still syncing")
	}
	return nil
}
