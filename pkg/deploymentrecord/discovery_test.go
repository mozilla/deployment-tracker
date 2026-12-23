package deploymentrecord

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestInstallationRouting(t *testing.T) {
	t.Parallel()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	private := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/app/installations":
			assert.True(t, strings.HasPrefix(r.Header.Get("Authorization"), "Bearer "))
			if r.URL.Query().Get("page") == "1" {
				assert.NoError(t, json.NewEncoder(w).Encode(make([]installation, 100)))
				return
			}
			writeMockResponse(t, w, `[
 {"id":1,"account":{"login":"Unlisted"},"permissions":{"artifact_metadata":"write","attestations":"read"}},
 {"id":2,"account":{"login":"Suspended"},"suspended_at":"2026-01-01T00:00:00Z","permissions":{"artifact_metadata":"write","attestations":"read"}},
 {"id":3,"account":{"login":"Denied"},"permissions":{"artifact_metadata":"write"}},
 {"id":4,"account":{"login":"Allowed"},"permissions":{"artifact_metadata":"write","attestations":"read"}}]`)
		case "/app/installations/4/access_tokens":
			writeMockResponse(t, w, `{"token":"mock","expires_at":"2099-01-01T00:00:00Z"}`)
		case "/orgs/allowed/attestations/bulk-list":
			assert.Equal(t, "Bearer mock", r.Header.Get("Authorization"))
			var params map[string]any
			assert.NoError(t, json.NewDecoder(r.Body).Decode(&params))
			assert.Equal(t, "provenance", params["predicate_type"])
			if r.URL.Query().Get("after") == "" {
				w.Header().Set("Link", `<https://api.github.com/next?after=cursor>; rel="next"`)
				writeMockResponse(t, w, `{"attestations_subject_digests":{"a":[{}]}}`)
			} else {
				writeMockResponse(t, w, `{"attestations_subject_digests":{"b":[{}]}}`)
			}
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer server.Close()
	app, err := NewApp(server.URL, "123", private, "")
	require.NoError(t, err)
	ids, err := app.Discover(t.Context(), []string{"allowed", "suspended", "denied"})
	require.NoError(t, err)
	require.Equal(t, map[string]int64{"allowed": 4}, ids)
	client, err := app.Installation("allowed", ids["allowed"])
	require.NoError(t, err)
	matches, err := client.Provenance(t.Context(), []string{"a", "b", "missing"})
	require.NoError(t, err)
	require.Equal(t, map[string]bool{"a": true, "b": true}, matches)
}

func TestProvenanceErrors(t *testing.T) {
	t.Parallel()
	for _, code := range []int{200, 403, 404, 500} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(code); writeMockResponse(t, w, "{}") }))
		c, err := NewClient(server.URL, "example", WithRetries(0))
		require.NoError(t, err)
		_, err = c.Provenance(t.Context(), []string{"a"})
		server.Close()
		require.Error(t, err)
	}
}

func TestMixedEnvironmentBatch(t *testing.T) {
	t.Parallel()
	_, err := buildClusterRequestBody([]*Record{{LogicalEnvironment: "stage"}, {LogicalEnvironment: "dev"}}, false)
	require.Error(t, err)
}

func writeMockResponse(t *testing.T, w http.ResponseWriter, body string) {
	t.Helper()
	_, err := io.WriteString(w, body)
	assert.NoError(t, err)
}

func TestSnapshotPartialSuccess(t *testing.T) {
	for _, strict := range []bool{true, false} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var body map[string]any
			assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
			assert.Equal(t, !strict, body["partial_success"])
			_, err := io.WriteString(w, `{"job_id":1}`)
			assert.NoError(t, err)
		}))
		t.Cleanup(srv.Close)
		var opts []ClientOption
		if strict {
			opts = append(opts, WithStrictSnapshots())
		}
		client, err := NewClient(srv.URL, "example", opts...)
		require.NoError(t, err)
		_, err = client.CreateClusterJob(t.Context(), []*Record{testRecord()}, "cluster")
		require.NoError(t, err)
	}
}
