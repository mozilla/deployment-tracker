package controller

import (
	"testing"

	"github.com/github/deployment-tracker/internal/workload"
	"github.com/github/deployment-tracker/pkg/deploymentrecord"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
