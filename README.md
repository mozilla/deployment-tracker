# Deployment Tracker

A Kubernetes controller that monitors pod lifecycles and uploads
deployment records to GitHub's artifact metadata API.

> [!IMPORTANT]
> For the correlation to work in the backend, container images must be
> built with [GitHub Artifact
> Attestations](https://docs.github.com/en/actions/concepts/security/artifact-attestations).

## Features

- **Informer-based controller**: Uses Kubernetes SharedInformers for
  efficient, reliable pod watching
- **Work queue with retries**: Rate-limited work queue with automatic
  retries on failure
- **Real-time tracking**: Sends deployment records when pods are
  created or deleted
- **Graceful shutdown**: Properly drains work queue before terminating
- **Runtime risks**: Track runtime risks through annotations

## How It Works

1. The controller watches for pod events using a Kubernetes
   SharedInformer
2. When a pod becomes Running, a `CREATED` event is queued
3. When a pod is deleted, a `DELETED` event is queued
4. Worker goroutines process events and POST deployment records to the
   API
5. Failed requests are automatically retried with exponential backoff

## Authentication

Two modes of authentication are supported:

1. Using a [GitHub
   App](https://docs.github.com/en/apps/creating-github-apps/about-creating-github-apps/about-creating-github-apps#building-a-github-app).
1. Using PAT

> [!NOTE] The provisioned API token or GitHub App must have
> `artifact-metadata: write` with access to all relevant GitHub
> repositories (i.e all GitHub repositories that produces container
> images that are loaded into the cluster).

## Command Line Options

| Flag                  | Description                                                   | Default                                    |
|-----------------------|---------------------------------------------------------------|--------------------------------------------|
| `-kubeconfig`         | Path to kubeconfig file                                       | Uses in-cluster config or `~/.kube/config` |
| `-namespace`          | Namespace to monitor (empty for all)                          | `""` (all namespaces)                      |
| `-exclude-namespaces` | Comma-separated list of namespaces to exclude (empty for all) | `""` (all namespaces)                      |
| `-workers`            | Number of worker goroutines                                   | `2`                                        |
| `-metrics-port`       | Port number for Prometheus metrics                            | 9090                                       |

> [!NOTE]
> The `-namespace` and `-exclude-namespaces` flags cannot be used together.

## Environment Variables

| Variable               | Description                                | Default                                              |
|------------------------|--------------------------------------------|------------------------------------------------------|
| `LOG_LEVEL`            | log level: DEBUG, INFO, WARN, ERROR        | `INFO`                                               |
| `GITHUB_ORG` | Single organization with PAT or fixed installation | Required unless using `GITHUB_ORGS` |
| `GITHUB_ORGS` | Comma-separated App installation allowlist | Unset                                           |
| `BASE_URL`             | API base URL                               | `api.github.com`                                     |
| `DN_TEMPLATE`          | Deployment name template                   | `{{namespace}}/{{deploymentName}}/{{containerName}}` |
| `LOGICAL_ENVIRONMENT` | Static stage or fallback | Required unless using a namespace label |
| `LOGICAL_ENVIRONMENT_NAMESPACE_LABEL` | Namespace label containing the stage | Unset                                           |
| `PHYSICAL_ENVIRONMENT` | Physical environment name                  | `""`                                                 |
| `CLUSTER`              | Cluster name                               | (required)                                           |
| `BULK_CLUSTER_SYNC`    | Bulk-sync cluster state at startup         | `true`                                               |
| `API_TOKEN`            | API authentication token                   | `""`                                                 |
| `GH_APP_ID`            | GitHub App ID                              | `""`                                                 |
| `GH_INSTALL_ID`        | GitHub App installation ID                 | `""`                                                 |
| `GH_APP_PRIVATE_KEY` | Base64-encoded PEM private key | `""` |
| `GH_APP_PRIV_KEY_PATH` | Path to the private key for the GitHub app | `""`                                                 |

### Dynamic deployment routing

Run one tracker per cluster. The two routing options work independently.
For example, set these environment variables and mount the App private key
from a Kubernetes Secret.

```yaml
GITHUB_ORGS: mozilla,mozilla-services
GH_APP_ID: "6354417"
GH_APP_PRIV_KEY_PATH: /secrets/github-app.pem
CLUSTER: gke-nonprod
PHYSICAL_ENVIRONMENT: us-west1
LOGICAL_ENVIRONMENT_NAMESPACE_LABEL: mozilla.org/environment
```

**Stages.** Label Namespace objects, for example `mozilla.org/environment: stage`
on `foo-stage`. A nonempty label overrides `LOGICAL_ENVIRONMENT`. Without a
fallback the tracker skips unlabeled namespaces. Namespace changes retire
previously reported records and requeue workloads. Allow the tracker to
get, list and watch namespaces cluster-wide. Pod namespace filters still apply.

**Organizations.** Choose either `GITHUB_ORG` or `GITHUB_ORGS`. The latter
requires an App ID and one key source. Omit the installation ID and PAT.
Grant Attestations read and Artifact metadata write on the relevant repositories.
The tracker discovers active installations at startup and refreshes them hourly.
It shares observed digests with each allowed installation and sends deployment
metadata to **every** matching organization. Only include organizations trusted
to receive this information. Each organization gets its own queue and worker pool.

The tracker queries GitHub for provenance by exact digest, batching startup
lookups. It does not pull registry images or independently verify signatures.
Registry-only BuildKit attestations and OCI source labels do not establish a
match. A platform digest may differ from an attested image index digest.
Unmatched or unresolved active pods are retried after 15 minutes. A 404 is
ambiguous, so monitor `deptracker_routing_total` for `unresolved`, `unavailable`
and `lookup_error` results when diagnosing permissions or missing provenance.

**Reconciliation.** With `BULK_CLUSTER_SYNC=true` (the default), cluster-wide
watchers submit a startup snapshot for each nonempty combination of organization,
cluster, logical environment and physical environment. GitHub can decommission
deployments omitted from a snapshot. Run one tracker per scope and check namespace
labels and installation access before upgrading. Set `BULK_CLUSTER_SYNC=false`
to keep individual reporting. A namespace filter or exclusion disables snapshots.

Dynamic routing requests all-or-nothing snapshots. Incomplete ownership lookups,
missing digests, job conflicts and unconfirmed jobs fall back to individual
reporting for the affected groups. Live changes still use individual requests.
Empty groups cannot be submitted. If a group emptied during downtime or a
snapshot was skipped, check for stale records in GitHub.

### Template Variables

The `DN_TEMPLATE` supports the following placeholders:
- `{{namespace}}` - Pod namespace
- `{{deploymentName}}` - Name of the owning workload (Deployment, DaemonSet, StatefulSet, CronJob, or Job)
- `{{containerName}}` - Container name

## Annotations 
Runtime risks and custom tags can be added to deployment records using annotations. Annotations will be aggregated from the pod and its owner reference objects (e.g. Deployment, ReplicaSet, DaemonSet, StatefulSet, CronJob, Job) so they can be added at any level of the ownership hierarchy.

### Runtime Risks

Runtime risks are risks associated with the deployment of an artifact. These risks can be used to filter GitHub Advanced Security (GHAS) alerts and add context to alert prioritization. 

Add the annotation `metadata.github.com/runtime-risks`, with a comma-separated list of supported runtime risk values. Annotations are aggregated from the pod and its owner reference objects. 

Currently supported runtime risks can be found in the [Create Deployment Record API docs](https://docs.github.com/en/rest/orgs/artifact-metadata?apiVersion=2022-11-28#create-an-artifact-deployment-record). Invalid runtime risk values will be ignored.

### Custom Tags
You can add custom tags to your deployment records to help filter and organize them in GitHub.

Add annotations with the prefix `metadata.github.com/<key>`  (e.g. `metadata.github.com/team: payments`) to add a custom tag. Annotations are aggregated from the pod and its owner reference objects.

If a key is seen at multiple levels of the ownership hierarchy, the value from the lowest level (closest to the pod) will take precedence. For example, if a tag key is present on both the pod and its owning deployment, the value from the pod will be used.

Currently, a maximum of 5 custom tags are allowed per deployment record. Custom tags will be ignored after the limit is reached, meaning tags lower in the ownership hierarchy will be prioritized. Tag keys and values must be 100 characters or less in length. Invalid tags will be ignored.

## Kubernetes Deployment

A complete deployment manifest is provided in `deploy/manifest.yaml`
which includes:

- **Namespace**: `deployment-tracker`
- **ServiceAccount**: Identity for the controller pod
- **ClusterRole**: Minimal permissions (`get`, `list`, `watch` on pods, deployments, daemonsets, statefulsets, jobs, and cronjobs; `get` on replicasets)
- **ClusterRoleBinding**: Binds the ServiceAccount to the ClusterRole
- **Deployment**: Runs the controller with security hardening

### Verify Deployment

```bash
# Check the deployment status
kubectl get deployment -n deployment-tracker

# Check the pod is running
kubectl get pods -n deployment-tracker

# Verify RBAC permissions
kubectl auth can-i list pods --as=system:serviceaccount:deployment-tracker:deployment-tracker
```

### Uninstall

```bash
kubectl delete -f deploy/manifest.yaml
```

## RBAC Permissions

The controller requires the following minimum permissions:

| API Group | Resource | Verbs |
|-----------|----------|-------|
| `""` (core) | `pods` | `get`, `list`, `watch` |
| `apps` | `deployments` | `get`, `list`, `watch` |
| `apps` | `replicasets` | `get` |
| `apps` | `daemonsets` | `get`, `list`, `watch` |
| `apps` | `statefulsets` | `get`, `list`, `watch` |
| `batch` | `jobs` | `get`, `list`, `watch` |
| `batch` | `cronjobs` | `get`, `list`, `watch` |

If you only need to monitor a single namespace, you can modify the manifest to use a `Role` and `RoleBinding` instead of `ClusterRole` and `ClusterRoleBinding` for more restricted permissions.

## Architecture

```
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│  Kubernetes     │     │   Controller    │     │   GitHub API    │
│  API Server     │────▶│                 │────▶│                 │
│                 │     │  ┌───────────┐  │     │                 │
│  Pod Events     │     │  │ Informer  │  │     │                 │
│  - Add          │     │  └─────┬─────┘  │     │                 │
│  - Update       │     │        │        │     │                 │
│  - Delete       │     │  ┌─────▼─────┐  │     │                 │
│                 │     │  │ Workqueue │  │     │                 │
│                 │     │  └─────┬─────┘  │     │                 │
│                 │     │        │        │     │                 │
│                 │     │  ┌─────▼─────┐  │     │                 │
│                 │     │  │ Workers   │──┼────▶│                 │
│                 │     │  └───────────┘  │     │                 │
└─────────────────┘     └─────────────────┘     └─────────────────┘
```

## Metrics

The deployment tracker provides Prometheus metrics, exposed via `http`
at `:9090/metrics`.  The port can be configured with the
`-metrics-port` flag (`9090` is the default).

The metrics exposed beyond the default Prometheus metrics are:

* `deptracker_events_processed_ok`: the total number of successful
  events processed from the k8s API server. The metric is tagged the
  event type (`CREATED`/`DELETED`).
* `deptracker_events_processed_failed`: the total number of failed
  events processed from the k8s API server. The metric is tagged the
  event type (`CREATED`/`DELETED`).
* `deptracker_events_processed_timer`: the processing time for each
  event. The metric is tagged with the status of the event processing
  (`ok`/`failed`).
* `deptracker_post_deployment_record_timer`: the duration of the
  outgoing HTTP POST to upload the deployment record.
* `deptracker_post_record_ok`: the number of successful deployment
  record uploads.
* `deptracker_post_record_rate_limited`: the number of post attempts
  that were rate limited.
* `deptracker_post_record_unknown_artifact`: the number of attempts
  that resulted in no matching attestation for the container digest
  (404 "no artifacts found" responses) and an entry in the unknown
  artifact cache.
* `deptracker_post_record_unknown_artifact_cache_hit`: the number of
  attempts to create new records prevented by the unknown artifact cache.
* `deptracker_post_record_soft_fail`: the number of recoverable failed
  attempts to upload the deployment record.
* `deptracker_post_record_hard_fail`: the number of failures to
  persist a record via the HTTP API (either an irrecoverable error or
  all retries are exhausted).
* `deptracker_post_record_client_error`: the number of client errors,
  these are never retried nor reprocessed.

## License

This project is licensed under the terms of the MIT open source
license. Please refer to the [LICENSE](./LICENSE.txt) for the full
terms.
