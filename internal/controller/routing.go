package controller

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"sync"
	"time"

	"github.com/github/deployment-tracker/internal/metadata"
	"github.com/github/deployment-tracker/internal/workload"
	"github.com/github/deployment-tracker/pkg/deploymentrecord"
	"github.com/github/deployment-tracker/pkg/dtmetrics"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	amcache "k8s.io/apimachinery/pkg/util/cache"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
)

const namespaceChanged = "NAMESPACE_CHANGED"
const ownerDeleted = "OWNER_DELETED"

type routing struct {
	namespaces corelisters.NamespaceLister
	targets    map[string]*destination
	app        *deploymentrecord.App
	refresh    chan struct{}
}

type lookupClient interface {
	PostOne(context.Context, *deploymentrecord.Record) error
	Provenance(context.Context, []string) (map[string]bool, error)
}

// Serialize transitions within each organization so replica events cannot
// simultaneously retire and replace the same deployment.
type destination struct {
	queue    eventQueue
	mu       sync.Mutex
	id       int64
	client   lookupClient
	static   deploymentRecordPoster
	matches  *amcache.Expiring
	reported map[string]reportedRecord
	deleted  *amcache.Expiring
}

type reportedRecord struct {
	owner     workload.Identity
	podKey    string
	namespace string
	record    deploymentrecord.Record
}

func newDestination() *destination {
	return &destination{matches: amcache.NewExpiring(), reported: make(map[string]reportedRecord), deleted: amcache.NewExpiring()}
}

func (c *Controller) configureRouting() error {
	cfg := c.cfg
	r := &routing{targets: map[string]*destination{}, refresh: make(chan struct{}, 1)}
	c.routing = r
	if len(cfg.Organizations) > 0 {
		app, err := deploymentrecord.NewApp(cfg.BaseURL, cfg.GHAppID, cfg.GHAppPrivateKey, cfg.GHAppPrivateKeyPath)
		if err != nil {
			return err
		}
		r.app = app
		for i, org := range cfg.Organizations {
			d := newDestination()
			d.queue = c.workqueue
			if i > 0 {
				d.queue = newEventQueue()
			}
			r.targets[org] = d
		}
	} else {
		d := newDestination()
		d.static = c.apiClient
		d.queue = c.workqueue
		r.targets[cfg.Organization] = d
	}
	if err := c.watchOwnerDeletions(); err != nil {
		return err
	}
	if cfg.NamespaceLabel == "" {
		return nil
	}
	ns := c.informerFactory.Core().V1().Namespaces()
	r.namespaces = ns.Lister()
	changed := func(obj any) {
		key, err := cache.DeletionHandlingMetaNamespaceKeyFunc(obj)
		if err == nil {
			c.enqueue(PodEvent{Key: key, EventType: namespaceChanged})
		}
	}
	_, err := ns.Informer().AddEventHandler(cache.ResourceEventHandlerDetailedFuncs{
		AddFunc: func(obj any, initial bool) {
			if !initial {
				changed(obj)
			}
		},
		UpdateFunc: func(oldObj, newObj any) {
			oldNS, oldOK := oldObj.(*corev1.Namespace)
			newNS, newOK := newObj.(*corev1.Namespace)
			if !oldOK || !newOK {
				return
			}
			if oldNS.Labels[cfg.NamespaceLabel] != newNS.Labels[cfg.NamespaceLabel] || (oldNS.DeletionTimestamp == nil && newNS.DeletionTimestamp != nil) {
				changed(newObj)
			}
		}, DeleteFunc: changed})
	return err
}

func (c *Controller) enqueue(event PodEvent) {
	if c.routing == nil {
		c.workqueue.Add(event)
		return
	}
	for org, d := range c.routing.targets {
		event.Organization = org
		d.queue.Add(event)
	}
}

func (c *Controller) environment(namespace string) (string, error) {
	if c.cfg.NamespaceLabel != "" {
		ns, err := c.routing.namespaces.Get(namespace)
		if err != nil {
			return "", err
		}
		if ns.DeletionTimestamp != nil {
			return "", nil
		}
		if stage := ns.Labels[c.cfg.NamespaceLabel]; stage != "" {
			return stage, nil
		}
	}
	return c.cfg.LogicalEnvironment, nil
}

func (c *Controller) reconcileNamespace(ctx context.Context, event PodEvent) error {
	d := c.routing.targets[event.Organization]
	d.mu.Lock()
	defer d.mu.Unlock()
	stage, err := c.environment(event.Key)
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	for key, old := range d.reported {
		if old.namespace == event.Key && old.record.LogicalEnvironment != stage {
			if err := d.retire(ctx, key, old.record); err != nil {
				return err
			}
		}
	}
	if stage == "" {
		return nil
	}
	pods, err := c.podInformer.GetIndexer().ByIndex(cache.NamespaceIndex, event.Key)
	if err != nil {
		return err
	}
	for _, obj := range pods {
		p, ok := obj.(*corev1.Pod)
		if ok && trackable(p) {
			d.queue.Add(PodEvent{Key: p.Namespace + "/" + p.Name, Organization: event.Organization, EventType: EventCreated})
		}
	}
	return nil
}

func trackable(p *corev1.Pod) bool {
	return p.DeletionTimestamp == nil && workload.HasSupportedOwner(p) && (p.Status.Phase == corev1.PodRunning || (workload.IsTerminalPhase(p) && workload.GetJobOwnerName(p) != ""))
}

func (c *Controller) routePod(ctx context.Context, event PodEvent, p *corev1.Pod, owner workload.Identity, meta *metadata.AggregatePodMetadata) error {
	d := c.routing.targets[event.Organization]
	d.mu.Lock()
	defer d.mu.Unlock()
	stage, err := c.environment(p.Namespace)
	if err != nil && (event.EventType != EventDeleted || !apierrors.IsNotFound(err)) {
		return err
	}
	if event.EventType != EventDeleted && (stage == "" || !trackable(p)) {
		dtmetrics.Routing.WithLabelValues(event.Organization, "skipped").Inc()
		return nil
	}
	var failures []error
	for _, container := range slices.Concat(p.Spec.Containers, p.Spec.InitContainers) {
		record := c.buildRecord(p, container, event.EventType, owner.Name, meta)
		if record == nil {
			continue
		}
		record.LogicalEnvironment = stage
		key := p.Namespace + "/" + record.DeploymentName
		if old, ok := d.reported[key]; ok && event.EventType == EventCreated && old.podKey != event.Key {
			// An older replica may be requeued after the new rollout has reported.
			current, found, lookupErr := c.podInformer.GetIndexer().GetByKey(old.podKey)
			if lookupErr != nil {
				return lookupErr
			}
			if previous, ok := current.(*corev1.Pod); found && ok && trackable(previous) && isPreferredSyncPod(previous, p) {
				continue
			}
		}
		result, err := d.apply(ctx, p.Namespace, *record)
		if result == "deployed" || result == "duplicate" && event.EventType == EventCreated {
			current := d.reported[key]
			current.owner = owner
			current.podKey = event.Key
			d.reported[key] = current
		}
		dtmetrics.Routing.WithLabelValues(event.Organization, result).Inc()
		if err != nil {
			failures = append(failures, err)
			var clientErr *deploymentrecord.ClientError
			if errors.As(err, &clientErr) && c.routing.app != nil {
				select {
				case c.routing.refresh <- struct{}{}:
				default:
				}
			}
		}
		if (result == "unmatched" || result == "unresolved") && event.EventType == EventCreated {
			d.queue.AddAfter(event, negativeTTL)
		}
	}
	return errors.Join(failures...)
}

func (d *destination) post(ctx context.Context, r *deploymentrecord.Record) error {
	if d.static != nil {
		return d.static.PostOne(ctx, r)
	}
	if d.client == nil {
		return errors.New("installation unavailable")
	}
	return d.client.PostOne(ctx, r)
}

func (d *destination) retire(ctx context.Context, key string, r deploymentrecord.Record) error {
	r.Status = deploymentrecord.StatusDecommissioned
	r.Tags = nil
	r.RuntimeRisks = nil
	if err := d.post(ctx, &r); err != nil {
		return err
	}
	delete(d.reported, key)
	d.deleted.Set(r.LogicalEnvironment+"/"+key+"/"+r.Digest, true, 2*time.Minute)
	return nil
}

func (d *destination) apply(ctx context.Context, ns string, r deploymentrecord.Record) (string, error) {
	key := ns + "/" + r.DeploymentName
	old, exists := d.reported[key]
	deleting := r.Status == deploymentrecord.StatusDecommissioned
	if exists && deleting {
		if old.record.Digest != r.Digest {
			return "stale", nil
		}
		if err := d.retire(ctx, key, old.record); err != nil {
			return "error", err
		}
		return "decommissioned", nil
	}
	if r.LogicalEnvironment == "" {
		return "skipped", nil
	}
	cacheKey := r.LogicalEnvironment + "/" + key + "/" + r.Digest
	if deleting {
		if _, ok := d.deleted.Get(cacheKey); ok {
			return "duplicate", nil
		}
	}
	match, err := d.match(ctx, r.Digest)
	if errors.Is(err, deploymentrecord.ErrUnresolved) {
		return "unresolved", nil
	}
	if err != nil {
		return "lookup_error", err
	}
	if exists && (old.record.LogicalEnvironment != r.LogicalEnvironment || (!match && old.record.Digest != r.Digest)) {
		if err := d.retire(ctx, key, old.record); err != nil {
			return "error", err
		}
		exists = false
	}
	if !match {
		return "unmatched", nil
	}
	if deleting {
		if err := d.retire(ctx, key, r); err != nil {
			return "error", err
		}
		return "decommissioned", nil
	}
	if exists && reflect.DeepEqual(old.record, r) {
		return "duplicate", nil
	}
	if err := d.post(ctx, &r); err != nil {
		var missing *deploymentrecord.NoArtifactError
		if errors.As(err, &missing) {
			d.matches.Set(r.Digest, false, negativeTTL)
			return "unmatched", nil
		}
		return "error", err
	}
	d.reported[key] = reportedRecord{namespace: ns, record: r}
	d.deleted.Delete(cacheKey)
	return "deployed", nil
}

// watchOwnerDeletions closes the gap when the last pod delete is processed
// before the workload cache observes termination, or after a scale to zero.
func (c *Controller) watchOwnerDeletions() error {
	apps := c.informerFactory.Apps().V1()
	batch := c.informerFactory.Batch().V1()
	for kind, informer := range map[string]cache.SharedIndexInformer{
		"Deployment": apps.Deployments().Informer(), "StatefulSet": apps.StatefulSets().Informer(),
		"DaemonSet": apps.DaemonSets().Informer(), "Job": batch.Jobs().Informer(), "CronJob": batch.CronJobs().Informer(),
	} {
		_, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{DeleteFunc: func(obj any) {
			key, err := cache.DeletionHandlingMetaNamespaceKeyFunc(obj)
			if err != nil {
				return
			}
			ns, name, err := cache.SplitMetaNamespaceKey(key)
			if err == nil {
				c.enqueue(PodEvent{Key: ns, EventType: ownerDeleted, Owner: workload.Identity{Name: name, Kind: kind}})
			}
		}})
		if err != nil {
			return err
		}
	}
	return nil
}

func (c *Controller) retireOwner(ctx context.Context, event PodEvent) error {
	d := c.routing.targets[event.Organization]
	d.mu.Lock()
	defer d.mu.Unlock()
	// A replacement with the same name might already be active.
	if c.workloadResolver.IsActive(event.Key, event.Owner) {
		return nil
	}
	for key, old := range d.reported {
		if old.namespace == event.Key && old.owner == event.Owner {
			if err := d.retire(ctx, key, old.record); err != nil {
				return err
			}
		}
	}
	return nil
}
