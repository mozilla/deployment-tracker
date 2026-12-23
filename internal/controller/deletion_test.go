package controller

import (
	"testing"
	"time"

	"github.com/github/deployment-tracker/internal/workload"
	"github.com/github/deployment-tracker/pkg/deploymentrecord"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	appslisters "k8s.io/client-go/listers/apps/v1"
	"k8s.io/client-go/tools/cache"
)

func TestDeleteDuringForegroundDeletion(t *testing.T) {
	t.Parallel()
	p := &mockPoster{}
	c := newTestController(p)
	idx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
	c.workloadResolver = workload.NewResolver(appslisters.NewDeploymentLister(idx), nil, nil, nil, nil)
	pod, container := testPod("sha256:abc")
	pod.Spec.Containers = []corev1.Container{container}
	dep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "test-deployment", Namespace: pod.Namespace}}
	require.NoError(t, idx.Add(dep))
	event := PodEvent{EventType: EventDeleted, DeletedPod: pod}
	require.NoError(t, c.processEvent(t.Context(), event))
	require.Empty(t, p.records)
	now := metav1.Now()
	dep = dep.DeepCopy()
	dep.DeletionTimestamp = &now
	require.NoError(t, idx.Update(dep))
	for range 2 {
		require.NoError(t, c.processEvent(t.Context(), event))
	}
	require.Len(t, p.records, 1)
	require.Equal(t, deploymentrecord.StatusDecommissioned, p.records[0].Status)
	require.Equal(t, "default/test-deployment/app", p.records[0].DeploymentName)
}

// Simulate a worker receiving its first pod event after both owners are gone.
// The Job informer is the only source of the original CronJob identity.
func TestDelayedCronJobPodDelete(t *testing.T) {
	t.Parallel()
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{
		Name: "nightly-12345", Namespace: "default", UID: "job-uid",
		OwnerReferences: []metav1.OwnerReference{{Kind: "CronJob", Name: "nightly"}},
	}}
	client := fake.NewClientset(job)
	poster := &mockPoster{}
	cfg := newTestController(poster).cfg
	cfg.Organization = "example"
	cfg.BulkClusterSync = false
	c, err := New(client, &mockMetadataAggregator{}, "", "", cfg)
	require.NoError(t, err)
	defer c.workqueue.ShutDown()
	c.apiClient = poster
	ctx := t.Context()
	jobs := c.informerFactory.Batch().V1().Jobs().Informer()
	c.informerFactory.Start(ctx.Done())
	require.True(t, cache.WaitForCacheSync(ctx.Done(), jobs.HasSynced))
	require.NoError(t, client.BatchV1().Jobs(job.Namespace).Delete(ctx, job.Name, metav1.DeleteOptions{}))
	require.Eventually(t, func() bool { return len(jobs.GetStore().List()) == 0 }, 3*time.Second, 10*time.Millisecond)
	pod, container := testPod("sha256:abc")
	pod.Spec.Containers = []corev1.Container{container}
	pod.OwnerReferences = []metav1.OwnerReference{{Kind: "Job", Name: job.Name, UID: job.UID}}
	require.NoError(t, c.processEvent(ctx, PodEvent{EventType: EventDeleted, DeletedPod: pod}))
	require.Len(t, poster.records, 1)
	require.Equal(t, "default/nightly/app", poster.records[0].DeploymentName)
	require.Equal(t, deploymentrecord.StatusDecommissioned, poster.records[0].Status)
}
