// Copyright 2025 Sylos contributors
// SPDX-License-Identifier: LGPL-2.1-or-later

package queue

import (
	"sync"
	"testing"
)

func TestLeaseAdmitOnceMarksInProgressBeforeReturn(t *testing.T) {
	q := NewQueue("copy", 1, 2, nil, nil)
	for _, id := range []string{"a", "b", "c"} {
		if !q.Add(&TaskBase{ID: id, Round: 1, Type: TaskTypeCopyFolder}) {
			t.Fatalf("add %s", id)
		}
	}

	var wg sync.WaitGroup
	for w := 0; w < 3; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				batch := q.leaseAdmitOnce(1)
				if len(batch) == 0 {
					return
				}
				task := batch[0]
				if !q.HasInProgress(task.ID) {
					t.Errorf("admitted %s missing from in-progress", task.ID)
					return
				}
				if q.GetPendingCount()+q.InProgressCount() == 0 {
					t.Errorf("queue empty while holding admitted task %s", task.ID)
					return
				}
				q.RemoveInProgress(task.ID)
			}
		}()
	}
	wg.Wait()
	if q.GetPendingCount() != 0 || q.InProgressCount() != 0 {
		t.Fatalf("drain incomplete pending=%d inProgress=%d", q.GetPendingCount(), q.InProgressCount())
	}
}

func TestLeaseAdmitOnceSkipsAlreadyInProgressWithoutFloating(t *testing.T) {
	q := NewQueue("copy", 1, 1, nil, nil)
	q.AddInProgress("dup", &TaskBase{ID: "dup", Round: 1, Type: TaskTypeCopyFolder})
	q.mu.Lock()
	q.pendingBuff = append(q.pendingBuff, &TaskBase{ID: "dup", Round: 1, Type: TaskTypeCopyFolder})
	q.mu.Unlock()

	got := q.leaseAdmitOnce(1)
	if len(got) != 0 {
		t.Fatalf("expected skip of already-in-progress id, got %+v", got)
	}
	if q.GetPendingCount() != 0 {
		t.Fatalf("duplicate should be consumed from pendingBuff, pending=%d", q.GetPendingCount())
	}
	if !q.HasInProgress("dup") {
		t.Fatal("original in-progress lease must remain")
	}
}
