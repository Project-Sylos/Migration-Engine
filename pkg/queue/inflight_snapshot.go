// Copyright 2025 Sylos contributors
// SPDX-License-Identifier: LGPL-2.1-or-later

package queue

import (
	"sort"
	"sync/atomic"
	"time"
)

// InFlightTask is a memory-only projection of a leased task for live UI.
type InFlightTask struct {
	NodeID     string `json:"nodeId"`
	Path       string `json:"path"`
	WorkerID   string `json:"workerId"`
	TaskType   string `json:"taskType"`
	ItemKind   string `json:"itemKind,omitempty"`
	Round      int    `json:"round,omitempty"`
	CopyPass   int    `json:"copyPass,omitempty"`
	LeaseAgeMs int64  `json:"leaseAgeMs,omitempty"`
	BytesDone  int64  `json:"bytesDone,omitempty"`
	BytesTotal int64  `json:"bytesTotal,omitempty"`
}

// InFlightSnapshot returns leased tasks without touching Badger.
// limit <= 0 means all in-progress leases (Working-on / soft-stop drain must match).
func (q *Queue) InFlightSnapshot(limit int) []InFlightTask {
	if q == nil {
		return nil
	}
	q.mu.RLock()
	defer q.mu.RUnlock()
	out := make([]InFlightTask, 0, len(q.inProgress))
	now := time.Now()
	for _, flight := range q.inProgress {
		tb := flight.task
		if tb == nil {
			continue
		}
		path := tb.DisplayPath
		if path == "" {
			path = tb.SrcLogicalPath
		}
		if path == "" {
			path = tb.LocationPath()
		}
		kind := ""
		var bytesTotal int64
		switch {
		case tb.Type == TaskTypeCopyFile || tb.Type == TaskTypeDeleteFile || tb.IsFile():
			kind = "file"
			bytesTotal = tb.File.Size
		case tb.Type == TaskTypeCopyFolder || tb.Type == TaskTypeDeleteFolder || tb.IsFolder():
			kind = "folder"
		}
		leaseAge := int64(0)
		if !tb.LeaseTime.IsZero() {
			leaseAge = now.Sub(tb.LeaseTime).Milliseconds()
		}
		out = append(out, InFlightTask{
			NodeID:     tb.ID,
			Path:       path,
			WorkerID:   flight.owner,
			TaskType:   tb.Type,
			ItemKind:   kind,
			Round:      tb.Round,
			CopyPass:   tb.CopyPass,
			LeaseAgeMs: leaseAge,
			BytesDone:  atomic.LoadInt64(&tb.BytesTransferred),
			BytesTotal: bytesTotal,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].LeaseAgeMs > out[j].LeaseAgeMs
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out
}
