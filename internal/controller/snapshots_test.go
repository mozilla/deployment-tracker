package controller

import (
	"context"
	"testing"
	"time"

	"github.com/github/deployment-tracker/pkg/deploymentrecord"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
)

func TestRoutedSnapshots(t *testing.T) {
	t.Parallel()
	c := newTestController(nil)
	c.workloadResolver = &mockResolver{name: "web"}
	c.cfg.NamespaceLabel = "stage"
	index := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
	a, b := newDestination(), newDestination()
	c.routing = &routing{namespaces: corelisters.NewNamespaceLister(index), targets: map[string]*destination{"a": a, "b": b}}
	var pods []any
	for _, ns := range []string{"dev", "stage", "other"} {
		stage := ns
		if ns == "other" {
			stage = "dev"
		}
		require.NoError(t, index.Add(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns, Labels: map[string]string{"stage": stage}}}))
		p, container := testPod("sha256:" + ns)
		p.Namespace = ns
		p.Spec.Containers = []corev1.Container{container}
		p.Status.Phase = corev1.PodRunning
		pods = append(pods, p)
		if ns == "dev" {
			old := p.DeepCopy()
			old.Name = "old"
			old.Status.ContainerStatuses[0].ImageID = "nginx@sha256:old"
			p.CreationTimestamp = metav1.Now()
			pods = append(pods, old)
		}
	}
	newPoster := func() *lookupPoster {
		return &lookupPoster{mockPoster: mockPoster{jobResp: &deploymentrecord.JobResponse{JobID: 1}, jobStatus: &deploymentrecord.JobStatus{Status: "completed"}}}
	}
	alpha, beta := newPoster(), newPoster()
	a.client, b.client = alpha, beta
	for _, d := range []*destination{a, b} {
		d.matches.Set("sha256:dev", true, time.Hour)
		d.matches.Set("sha256:stage", true, time.Hour)
	}
	a.matches.Set("sha256:other", false, time.Hour)
	b.matches.Set("sha256:other", deploymentrecord.ErrUnresolved, time.Hour)
	require.NoError(t, c.processSyncEvents(t.Context(), pods))
	require.Equal(t, 2, alpha.jobCalls)
	require.Equal(t, 1, beta.jobCalls)
	require.Len(t, a.reported, 2)
	require.Len(t, b.reported, 1)
	require.Equal(t, "stage", b.reported["stage/stage/web/app"].record.LogicalEnvironment)
	dev := a.reported["dev/dev/web/app"]
	require.Equal(t, "sha256:dev", dev.record.Digest)
	require.Equal(t, "dev/test-pod", dev.podKey)
	require.Equal(t, "web", dev.owner.Name)
	result, err := a.apply(t.Context(), "dev", dev.record)
	require.NoError(t, err)
	require.Equal(t, "duplicate", result)
	require.NoError(t, c.retireOwner(t.Context(), PodEvent{Key: "dev", Owner: dev.owner, Organization: "a"}))
	require.Len(t, alpha.records, 1)
	require.Equal(t, "decommissioned", alpha.records[0].Status)
}

func TestUnconfirmedSnapshot(t *testing.T) {
	t.Parallel()
	p, container := testPod("sha256:abc")
	p.Spec.Containers = []corev1.Container{container}
	p.Status.Phase = corev1.PodRunning
	for _, poster := range []*mockPoster{
		{jobWaitErr: context.DeadlineExceeded},
		{jobStatus: &deploymentrecord.JobStatus{Status: "failed"}},
		{jobStatus: &deploymentrecord.JobStatus{Status: "completed", Errors: []deploymentrecord.JobError{{}}}},
	} {
		poster.jobResp = &deploymentrecord.JobResponse{JobID: 1}
		c := newTestController(nil)
		c.workloadResolver = &mockResolver{name: "web"}
		d := newDestination()
		d.static = poster
		c.routing = &routing{targets: map[string]*destination{"a": d}}
		c.syncRouted(t.Context(), []any{p})
		require.Equal(t, 1, poster.jobWaitCalls)
		require.Empty(t, d.reported)
		bad := p.DeepCopy()
		bad.Status.ContainerStatuses = nil
		c.syncRouted(t.Context(), []any{p, bad})
		require.Equal(t, 1, poster.jobCalls)
	}
}

func TestFilteredWatchDisablesSnapshots(t *testing.T) {
	t.Parallel()
	for _, filter := range [][2]string{{"dev", ""}, {"", "system"}} {
		cfg := newTestController(nil).cfg
		cfg.Organization = "example"
		c, err := New(fake.NewClientset(), &mockMetadataAggregator{}, filter[0], filter[1], cfg)
		require.NoError(t, err)
		c.workqueue.ShutDown()
		require.False(t, c.cfg.BulkClusterSync)
	}
}
