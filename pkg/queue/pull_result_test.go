// Copyright 2025 Sylos contributors
// SPDX-License-Identifier: LGPL-2.1-or-later

package queue

import (
	"testing"
)

func TestConfirmRoundAdvanceGate(t *testing.T) {
	q := NewQueue("src", 3, 1, nil, nil)
	q.mu.Lock()
	q.round = 2
	q.lastPullWasPartial = true
	q.roundInfoMap[2] = &RoundInfo{Round: 2, PullCount: 1, LastPartialPull: true}
	q.mu.Unlock()

	if !q.ConfirmRoundAdvanceGate(2) {
		t.Fatal("expected gate open with empty buffer and terminal pull")
	}
	if q.ConfirmRoundAdvanceGate(1) {
		t.Fatal("expected gate closed for stale round arg")
	}

	q.mu.Lock()
	q.pendingBuff = append(q.pendingBuff, &TaskBase{ID: "x", Round: 2})
	q.mu.Unlock()
	if q.ConfirmRoundAdvanceGate(2) {
		t.Fatal("expected gate closed with pending buffer")
	}
}

func TestRoundHasCountedPull(t *testing.T) {
	q := NewQueue("src", 3, 1, nil, nil)
	if q.RoundHasCountedPull(0) {
		t.Fatal("expected no counted pull before any record")
	}
	q.RecordPull(0, 0, true)
	if !q.RoundHasCountedPull(0) {
		t.Fatal("expected counted pull after RecordPull")
	}
}

func TestLeaseAdmitOnceDoesNotDropOldRoundTasks(t *testing.T) {
	q := NewQueue("src", 3, 1, nil, nil)
	q.mu.Lock()
	q.round = 3
	task := &TaskBase{ID: "folder-1", Round: 2, Type: TaskTypeSrcTraversal}
	q.pendingBuff = append(q.pendingBuff, task)
	q.mu.Unlock()

	leased := q.leaseAdmitOnce(1)
	if len(leased) != 1 {
		t.Fatalf("expected to lease buffered task from prior round, got %d", len(leased))
	}
	if leased[0].ID != "folder-1" || leased[0].Round != 2 {
		t.Fatalf("unexpected leased task: %+v", leased[0])
	}
	if !q.HasInProgress("folder-1") {
		t.Fatal("lease admit must mark in-progress under the same lock as the pendingBuff pop")
	}
	if q.GetPendingCount() != 0 {
		t.Fatalf("pendingBuff should be empty after admit, got %d", q.GetPendingCount())
	}
}

func TestShouldDeferForcePull(t *testing.T) {
	q := NewQueue("src", 3, 1, nil, nil)
	q.mu.Lock()
	q.pulling = true
	q.mu.Unlock()
	if !q.shouldDeferForcePull() {
		t.Fatal("expected defer while pulling")
	}

	q.mu.Lock()
	q.pulling = false
	q.lastPullWasPartial = false
	q.pendingBuff = append(q.pendingBuff, &TaskBase{ID: "a", Round: 0})
	q.mu.Unlock()
	if !q.shouldDeferForcePull() {
		t.Fatal("expected defer while buffer has work and keyspace not exhausted")
	}

	q.mu.Lock()
	q.pendingBuff = nil
	q.lastPullWasPartial = true
	q.mu.Unlock()
	if q.shouldDeferForcePull() {
		t.Fatal("expected no defer when idle and partial")
	}
}

func TestPullResultOK(t *testing.T) {
	if !(PullResult{Status: PullOK}).OK() {
		t.Fatal("PullOK should be OK")
	}
	if (PullResult{Status: PullSkipped}).OK() {
		t.Fatal("PullSkipped should not be OK")
	}
}
