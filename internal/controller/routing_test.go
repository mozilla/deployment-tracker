package controller

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/github/deployment-tracker/pkg/deploymentrecord"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func TestRoutingConfiguration(t *testing.T) {
	t.Parallel()
	cfg := Config{Organizations: []string{" Example ", "example", "TWO"}, GHAppID: "1", GHAppPrivateKeyPath: "test", NamespaceLabel: "mozilla.org/environment"}
	require.NoError(t, cfg.validateRouting())
	require.Equal(t, []string{"example", "two"}, cfg.Organizations)
	for _, change := range []func(*Config){
		func(c *Config) { c.Organization = "other" },
		func(c *Config) { c.GHInstallID = "1" },
		func(c *Config) { c.NamespaceLabel = "bad key" },
		func(c *Config) { c.NamespaceLabel = "" },
		func(c *Config) { c.APIToken = "test" },
		func(c *Config) { c.Organizations = []string{"invalid/path"} },
	} {
		invalid := cfg
		change(&invalid)
		require.Error(t, invalid.validateRouting())
	}
}

func TestNamespaceTransition(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "default", Labels: map[string]string{"stage": "dev"}}}
	pod, container := testPod("sha256:abc")
	pod.Spec.Containers = []corev1.Container{container}
	pod.Status.Phase = corev1.PodRunning
	client := fake.NewClientset(ns, pod)
	cfg := newTestController(nil).cfg
	cfg.Organization = "example"
	cfg.LogicalEnvironment = ""
	cfg.NamespaceLabel = "stage"
	c, err := New(client, &mockMetadataAggregator{}, "", "", cfg)
	require.NoError(t, err)
	require.True(t, c.cfg.BulkClusterSync)
	poster := &mockPoster{jobErr: errors.New("submission failed")}
	c.routing.targets["example"].static = poster
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx, 2) }()
	waitFor := func(n int) {
		t.Helper()
		require.Eventually(t, func() bool { return poster.getPostOneCalls() >= n }, 5*time.Second, 10*time.Millisecond)
	}
	waitFor(1)
	require.Equal(t, 1, poster.getCreateClusterJobCalls())
	for i, value := range []string{"stage", ""} {
		ns = ns.DeepCopy()
		ns.Labels["stage"] = value
		_, err = client.CoreV1().Namespaces().Update(ctx, ns, metav1.UpdateOptions{})
		require.NoError(t, err)
		waitFor(3 + i)
	}
	cancel()
	require.NoError(t, <-done)
	poster.mu.Lock()
	defer poster.mu.Unlock()
	var got []string
	for _, r := range poster.records {
		got = append(got, r.LogicalEnvironment+"/"+r.Status)
	}
	require.Equal(t, []string{"dev/deployed", "dev/decommissioned", "stage/deployed", "stage/decommissioned"}, got)
}

type lookupPoster struct {
	mockPoster
	matches bool
	err     error
	lookups int
}

func (p *lookupPoster) Provenance(_ context.Context, digests []string) (map[string]bool, error) {
	p.lookups++
	return map[string]bool{digests[0]: p.matches}, p.err
}

func TestIndependentDestinations(t *testing.T) {
	t.Parallel()
	a, b := newDestination(), newDestination()
	yes := &lookupPoster{matches: true}
	no := &lookupPoster{err: errors.New("unavailable")}
	a.client, b.client = yes, no
	r := deploymentrecord.Record{LogicalEnvironment: "dev", BaseRecord: deploymentrecord.BaseRecord{DeploymentName: "test", Digest: "sha256:abc", Status: "deployed"}}
	apply := func(d *destination, want string) {
		t.Helper()
		got, err := d.apply(t.Context(), "ns", r)
		if want == "lookup_error" {
			require.Error(t, err)
		} else {
			require.NoError(t, err)
		}
		require.Equal(t, want, got)
	}
	apply(a, "deployed")
	apply(b, "lookup_error")
	no.err = nil
	apply(b, "unmatched")
	apply(b, "unmatched")
	require.Equal(t, 2, no.lookups)
	require.Empty(t, no.records)
	b.matches.Delete(r.Digest)
	no.matches = true
	apply(b, "deployed")
	apply(a, "duplicate")
	a.matches.Delete(r.Digest)
	yes.err = errors.New("no longer available")
	r.Status = "decommissioned"
	r.LogicalEnvironment = ""
	apply(a, "decommissioned")
	require.Equal(t, "dev", yes.records[1].LogicalEnvironment)
	require.Equal(t, 1, yes.lookups)
	require.Len(t, no.records, 1)
}

func TestUnresolvedDoesNotRetirePreviousDeployment(t *testing.T) {
	t.Parallel()
	d := newDestination()
	p := &lookupPoster{matches: true}
	d.client = p
	r := deploymentrecord.Record{LogicalEnvironment: "dev", BaseRecord: deploymentrecord.BaseRecord{DeploymentName: "test", Digest: "a", Status: "deployed"}}
	_, err := d.apply(t.Context(), "ns", r)
	require.NoError(t, err)
	p.err = deploymentrecord.ErrUnresolved
	r.Digest = "b"
	for range 2 {
		got, err := d.apply(t.Context(), "ns", r)
		require.NoError(t, err)
		require.Equal(t, "unresolved", got)
	}
	require.Len(t, p.records, 1)
	require.Equal(t, 2, p.lookups)
}

func TestMultiOrgNamespaceDelivery(t *testing.T) {
	t.Parallel()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	jobs := make(chan string, 2)
	uploaded := make(chan deploymentrecord.Record, 4)
	blocked := make(chan struct{})
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/app/installations":
			writeMockResponse(t, w, `[{"id":1,"account":{"login":"alpha"},"permissions":{"artifact_metadata":"write","attestations":"read"}},{"id":2,"account":{"login":"beta"},"permissions":{"artifact_metadata":"write","attestations":"read"}}]`)
		case "/app/installations/1/access_tokens", "/app/installations/2/access_tokens":
			assert.NoError(t, json.NewEncoder(w).Encode(map[string]string{"token": r.URL.Path, "expires_at": "2099-01-01T00:00:00Z"}))
		case "/orgs/alpha/attestations/bulk-list", "/orgs/beta/attestations/bulk-list":
			writeMockResponse(t, w, `{"attestations_subject_digests":{"sha256:abc":[{}]}}`)
		case "/orgs/alpha/artifacts/metadata/deployment-record/cluster/test/jobs", "/orgs/beta/artifacts/metadata/deployment-record/cluster/test/jobs":
			var body deploymentrecord.ClusterRecordsBody
			assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
			assert.False(t, body.PartialSuccess)
			assert.Equal(t, "test", body.LogicalEnvironment)
			assert.Len(t, body.Deployments, 1)
			jobs <- r.URL.Path
			w.WriteHeader(http.StatusConflict)
		case "/orgs/beta/artifacts/metadata/deployment-record":
			assert.Equal(t, "Bearer /app/installations/2/access_tokens", r.Header.Get("Authorization"))
			select {
			case <-blocked:
			default:
				close(blocked)
			}
			<-release
		case "/orgs/alpha/artifacts/metadata/deployment-record":
			assert.Equal(t, "Bearer /app/installations/1/access_tokens", r.Header.Get("Authorization"))
			var record deploymentrecord.Record
			assert.NoError(t, json.NewDecoder(r.Body).Decode(&record))
			uploaded <- record
		default:
			t.Errorf("unexpected endpoint %s", r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer server.Close()
	defer close(release)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	pod, container := testPod("sha256:abc")
	pod.Spec.Containers = []corev1.Container{container}
	pod.Status.Phase = corev1.PodRunning
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "default"}}
	k := fake.NewClientset(ns, pod)
	cfg := newTestController(nil).cfg
	cfg.NamespaceLabel = "stage"
	cfg.Organizations = []string{"alpha", "beta"}
	cfg.BaseURL = server.URL
	cfg.GHAppID = "123"
	cfg.GHAppPrivateKey = pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})
	c, err := New(k, &mockMetadataAggregator{}, "", "", cfg)
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx, 1) }()
	wait := func(status string) {
		t.Helper()
		select {
		case record := <-uploaded:
			require.Equal(t, status, record.Status)
			require.Equal(t, "test", record.LogicalEnvironment)
		case <-time.After(5 * time.Second):
			t.Fatal("no alpha delivery")
		}
	}
	wait("deployed")
	require.Len(t, jobs, 2)
	select {
	case <-blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("no beta delivery")
	}
	require.NoError(t, k.CoreV1().Pods("default").Delete(ctx, pod.Name, metav1.DeleteOptions{}))
	wait("decommissioned")
	cancel()
	require.NoError(t, <-done)
}

func TestOwnerDeletedAfterScaleDown(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	pod, container := testPod("sha256:abc")
	pod.Spec.Containers = []corev1.Container{container}
	pod.Status.Phase = corev1.PodRunning
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "default"}}
	dep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "test-deployment", Namespace: "default"}}
	k := fake.NewClientset(ns, pod, dep)
	cfg := newTestController(nil).cfg
	cfg.Organization = "example"
	cfg.NamespaceLabel = "environment"
	cfg.BulkClusterSync = false
	c, err := New(k, &mockMetadataAggregator{}, "", "", cfg)
	require.NoError(t, err)
	poster := &mockPoster{}
	c.routing.targets["example"].static = poster
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx, 1) }()
	require.Eventually(t, func() bool { return poster.getPostOneCalls() == 1 }, 5*time.Second, 10*time.Millisecond)
	require.NoError(t, k.CoreV1().Pods("default").Delete(ctx, pod.Name, metav1.DeleteOptions{}))
	require.Eventually(t, func() bool { return len(c.podInformer.GetIndexer().List()) == 0 }, 5*time.Second, 10*time.Millisecond)
	require.Never(t, func() bool { return poster.getPostOneCalls() > 1 }, 150*time.Millisecond, 10*time.Millisecond)
	require.NoError(t, k.AppsV1().Deployments("default").Delete(ctx, dep.Name, metav1.DeleteOptions{}))
	require.Eventually(t, func() bool { return poster.getPostOneCalls() == 2 }, 5*time.Second, 10*time.Millisecond)
	cancel()
	require.NoError(t, <-done)
	poster.mu.Lock()
	defer poster.mu.Unlock()
	require.Equal(t, "decommissioned", poster.records[1].Status)
	require.Equal(t, poster.records[0].DeploymentName, poster.records[1].DeploymentName)
}

func writeMockResponse(t *testing.T, w http.ResponseWriter, body string) {
	t.Helper()
	_, err := io.WriteString(w, body)
	assert.NoError(t, err)
}
