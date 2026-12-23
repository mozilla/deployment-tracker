package controller

import (
	"context"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/github/deployment-tracker/pkg/deploymentrecord"
	corev1 "k8s.io/api/core/v1"
)

type snapshotEntry struct {
	pod *corev1.Pod
	reportedRecord
}

// Cluster and physical environment are constant for this controller. A nil
// stage marks an incomplete snapshot. Omissions can decommission live records.
func (c *Controller) snapshotStages(ctx context.Context, pods []any) map[string]map[string]snapshotEntry {
	stages := make(map[string]map[string]snapshotEntry)
	for _, obj := range pods {
		p, ok := obj.(*corev1.Pod)
		if !ok {
			return nil
		}
		if !trackable(p) {
			continue
		}
		stage, err := c.environment(p.Namespace)
		if err != nil {
			slog.Warn("Cannot determine snapshot scope, using individual requests", "error", err)
			return nil
		}
		if stage == "" {
			continue
		}
		entries, exists := stages[stage]
		if !exists {
			entries = make(map[string]snapshotEntry)
			stages[stage] = entries
		}
		if entries == nil {
			continue
		}
		owner := c.workloadResolver.Resolve(p)
		if owner.Name == "" {
			stages[stage] = nil
			continue
		}
		meta := c.metadataAggregator.BuildAggregatePodMetadata(ctx, podToPartialMetadata(p))
		for _, container := range slices.Concat(p.Spec.Containers, p.Spec.InitContainers) {
			record := c.buildRecord(p, container, EventCreated, owner.Name, meta)
			if record == nil {
				stages[stage] = nil
				break
			}
			record.LogicalEnvironment = stage
			name := record.DeploymentName
			if old, ok := entries[name]; ok {
				if old.namespace != p.Namespace || old.owner != owner || old.pod == p {
					stages[stage] = nil
					break
				}
				if !isPreferredSyncPod(p, old.pod) {
					continue
				}
			}
			entries[name] = snapshotEntry{p, reportedRecord{owner: owner, podKey: p.Namespace + "/" + p.Name, namespace: p.Namespace, record: *record}}
		}
	}
	return stages
}

// Run after discovery and before refresh and worker goroutines own the destinations.
func (c *Controller) syncRouted(ctx context.Context, pods []any) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	stages := c.snapshotStages(ctx, pods)
	var wg sync.WaitGroup
	for org, d := range c.routing.targets {
		wg.Go(func() {
			var client deploymentRecordPoster = d.client
			if d.static != nil {
				client = d.static
			}
			if client == nil {
				return
			}
			for _, stage := range slices.Sorted(maps.Keys(stages)) {
				if ctx.Err() != nil {
					return
				}
				entries := stages[stage]
				records, complete := d.snapshotRecords(entries)
				log := slog.With("organization", org, "environment", stage, "cluster", c.cfg.Cluster)
				if !complete {
					log.Warn("Incomplete snapshot, using individual requests")
					continue
				}
				if len(records) == 0 {
					continue
				}
				job, err := client.CreateClusterJob(ctx, records, c.cfg.Cluster)
				if err != nil {
					log.Warn("Snapshot submission failed, using individual requests", "error", err)
					continue
				}
				status, err := client.WaitForClusterJob(ctx, c.cfg.Cluster, job.JobID)
				if err != nil || status.Status != "completed" || len(status.Errors) > 0 || len(job.Errors) > 0 {
					log.Warn("Snapshot not fully confirmed, using individual requests", "job_id", job.JobID, "error", err)
					continue
				}
				for _, r := range records {
					entry := entries[r.DeploymentName]
					d.reported[entry.namespace+"/"+r.DeploymentName] = entry.reportedRecord
				}
				log.Info("Snapshot completed", "job_id", job.JobID, "records", len(records))
			}
		})
	}
	wg.Wait()
}

// Only a successful batch lookup can rule a digest in or out. A missing
// result or ambiguous 404 must never turn into an omission in a submitted job.
func (d *destination) snapshotRecords(entries map[string]snapshotEntry) ([]*deploymentrecord.Record, bool) {
	if entries == nil {
		return nil, false
	}
	var records []*deploymentrecord.Record
	for _, name := range slices.Sorted(maps.Keys(entries)) {
		r := entries[name].record
		if d.static == nil {
			value, _ := d.matches.Get(r.Digest)
			match, ok := value.(bool)
			if !ok {
				return nil, false
			}
			if !match {
				continue
			}
		}
		records = append(records, &r)
	}
	return records, true
}
