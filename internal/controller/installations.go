package controller

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"time"

	"github.com/github/deployment-tracker/pkg/deploymentrecord"
	"github.com/github/deployment-tracker/pkg/dtmetrics"
	corev1 "k8s.io/api/core/v1"
	amcache "k8s.io/apimachinery/pkg/util/cache"
)

const (
	negativeTTL     = 15 * time.Minute
	positiveTTL     = 24 * time.Hour
	lookupBatchSize = 20
)

func (d *destination) lookup(ctx context.Context, digests []string) error {
	if d.client == nil {
		return errors.New("GitHub App installation unavailable")
	}
	matches, err := d.client.Provenance(ctx, digests)
	if errors.Is(err, deploymentrecord.ErrUnresolved) {
		// GitHub also returns 404 for a batch with no visible attestations.
		// Suppress repeated calls without treating this as proof of non-ownership.
		for _, digest := range digests {
			d.matches.Set(digest, deploymentrecord.ErrUnresolved, negativeTTL)
		}
		return nil
	}
	if err != nil {
		return err
	}
	for _, digest := range digests {
		ttl := negativeTTL
		if matches[digest] {
			ttl = positiveTTL
		}
		d.matches.Set(digest, matches[digest], ttl)
	}
	return nil
}

func (d *destination) match(ctx context.Context, digest string) (bool, error) {
	val, ok := d.matches.Get(digest)
	if !ok {
		if d.static != nil {
			return true, nil
		}
		if err := d.lookup(ctx, []string{digest}); err != nil {
			return false, err
		}
		val, _ = d.matches.Get(digest)
	}
	switch result := val.(type) {
	case bool:
		return result, nil
	case error:
		return false, result
	default:
		return false, errors.New("missing lookup result")
	}
}

func (c *Controller) refreshLoop(ctx context.Context) {
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		case <-c.routing.refresh:
			// Coalesce authorization errors and bound discovery requests.
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Minute):
			}
		}
		c.refresh(ctx, c.podInformer.GetIndexer().List())
		timer.Reset(time.Hour)
	}
}

func (c *Controller) refresh(ctx context.Context, pods []any) {
	r := c.routing
	ids, err := r.app.Discover(ctx, c.cfg.Organizations)
	if err != nil {
		slog.Error("App discovery failed", "error", err)
		select {
		case r.refresh <- struct{}{}:
		default:
		}
		return
	}
	seen := map[string]bool{}
	var digests []string
	for _, obj := range pods {
		p, ok := obj.(*corev1.Pod)
		if !ok {
			continue
		}
		stage, err := c.environment(p.Namespace)
		if err != nil || stage == "" || !trackable(p) {
			continue
		}
		for _, container := range slices.Concat(p.Spec.Containers, p.Spec.InitContainers) {
			digest := getContainerDigest(p, container.Name)
			if digest != "" && !seen[digest] {
				seen[digest] = true
				digests = append(digests, digest)
			}
		}
	}
	for org, d := range r.targets {
		id := ids[org]
		d.mu.Lock()
		d.client = nil
		d.matches = amcache.NewExpiring()
		if id != d.id {
			d.deleted = amcache.NewExpiring()
		}
		d.id = id
		if id != 0 {
			client, err := r.app.Installation(org, id)
			if err == nil {
				d.client = client
			} else {
				slog.Error("Cannot configure installation", "organization", org, "error", err)
			}
		}
		available := d.client != nil
		d.mu.Unlock()
		if !available {
			slog.Warn("Missing, suspended or insufficiently permissioned installation", "organization", org)
			dtmetrics.Routing.WithLabelValues(org, "unavailable").Inc()
			continue
		}
		for batch := range slices.Chunk(digests, lookupBatchSize) {
			d.mu.Lock()
			err := d.lookup(ctx, batch)
			d.mu.Unlock()
			if err != nil {
				slog.Warn("Batch lookup failed, falling back to individual lookups", "organization", org, "error", err)
				break
			}
		}
		for _, obj := range pods {
			p, ok := obj.(*corev1.Pod)
			if !ok {
				continue
			}
			if trackable(p) {
				d.queue.Add(PodEvent{Key: p.Namespace + "/" + p.Name, EventType: EventCreated, Organization: org})
			}
		}
	}
}
