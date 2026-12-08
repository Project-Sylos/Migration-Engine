// Copyright 2025 Sylos contributors
// SPDX-License-Identifier: LGPL-2.1-or-later

package queue

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/Project-Sylos/Migration-Engine/pkg/db"
	"github.com/Project-Sylos/Migration-Engine/pkg/db/stats"
	"github.com/Project-Sylos/Migration-Engine/pkg/logservice"
	"github.com/Project-Sylos/Migration-Engine/pkg/memweight"
	"github.com/Project-Sylos/Migration-Engine/pkg/opsdb"
)

// ============================================================================
// Thread-safe getter/setter methods for queue state
// All locking is centralized here - logic functions should use these methods
// ============================================================================

// Getters (read-only, use RLock)

// State returns the current queue lifecycle state.
func (q *Queue) State() QueueState {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.state
}

// GetRound returns the current BFS round.
func (q *Queue) GetRound() int {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.round
}

// GetMode returns the current queue mode.
func (q *Queue) GetMode() QueueMode {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.mode
}

func (q *Queue) IsPulling() bool {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.pulling
}

// IsWaitingOnDB reports whether this queue is waiting on the shared pull ticket or a DB pull.
func (q *Queue) IsWaitingOnDB() bool {
	return q != nil && q.waitingOnDB.Load()
}

// BeginDBPull waits for the shared DB pull ticket (Beats the stall watchdog while waiting).
// Pair with ReleaseDBPull (typically via defer) around the frontier pull query only.
func (q *Queue) BeginDBPull() {
	if q == nil {
		return
	}
	q.waitingOnDB.Store(true)
	if d := q.Database(); d != nil {
		d.AcquirePull(q.BeatWatchdog)
		d.Busy(db.BusyDBWork).Enter()
	}
}

// ReleaseDBPull returns the shared DB pull ticket and clears the waiting-on-DB flag.
func (q *Queue) ReleaseDBPull() {
	if q == nil {
		return
	}
	if d := q.Database(); d != nil {
		d.Busy(db.BusyDBWork).Leave()
		d.ReleasePull()
	}
	q.waitingOnDB.Store(false)
}

// TryBeginPulling atomically acquires the pull lock. Returns false if another pull is in flight.
// Pair with SetPulling(false) (typically via defer) after a successful acquire.
func (q *Queue) TryBeginPulling() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.pulling {
		return false
	}
	q.pulling = true
	return true
}

// GetCopyPass returns the current copy pass.
func (q *Queue) GetCopyPass() int {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.passNumber
}

// IncrementTasksCompletedTotal increments the queue's completed-task counter.
// Call once per task when it is marked successful or failed (past retries).
func (q *Queue) IncrementTasksCompletedTotal() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.tasksCompletedTotal++
}

// GetTasksCompletedTotal returns completed traversal/copy tasks (≈ FS op completions).
func (q *Queue) GetTasksCompletedTotal() int64 {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.tasksCompletedTotal
}

// SetCopyPass sets the current copy pass.
func (q *Queue) SetCopyPass(pass int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.passNumber = pass
}

// SetCopyResumeDstExistenceWindow enables resume existence handling until the anchor
// pass+round is left (see AdvanceCopyRound). Folder create still uses CreateFolderBatch:
// already-present folders are filtered via per-parent ListChildren before the batch RPC.
// File transfer keeps the single-task path while the window is active (byte-checkpoint resume).
// Only for normal copy mode (not copy-retry); call from RunCopyPhase when resuming a partially
// completed copy, or unclean resume with Pending>0.
func (q *Queue) SetCopyResumeDstExistenceWindow(anchorPass, anchorRound int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.name != "copy" {
		return
	}
	q.copyResumeDstExistenceActive = true
	q.copyResumeDstExistenceAnchorPass = anchorPass
	q.copyResumeDstExistenceAnchorRound = anchorRound
}

// SetCopyResumeRecoveryHashVerify enables dual-read SHA-256 on name-matched files during
// the unclean recovery existence window only.
func (q *Queue) SetCopyResumeRecoveryHashVerify(enabled bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.copyResumeRecoveryHashVerify = enabled
}

// ShouldCopyResumeRecoveryHashVerify reports whether recovery HashVerify is active.
func (q *Queue) ShouldCopyResumeRecoveryHashVerify() bool {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.copyResumeRecoveryHashVerify && q.copyResumeDstExistenceActive &&
		q.mode == QueueModeCopy &&
		q.passNumber == q.copyResumeDstExistenceAnchorPass &&
		q.round == q.copyResumeDstExistenceAnchorRound
}

// SetOnLeaveCopyResumeWindow registers a callback when the existence window clears.
func (q *Queue) SetOnLeaveCopyResumeWindow(fn func()) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.onLeaveCopyResumeWindow = fn
}

func (q *Queue) ShouldApplyCopyDstResumeExistenceCheck() bool {
	q.mu.RLock()
	defer q.mu.RUnlock()
	if q.mode != QueueModeCopy || !q.copyResumeDstExistenceActive {
		return false
	}
	return q.passNumber == q.copyResumeDstExistenceAnchorPass && q.round == q.copyResumeDstExistenceAnchorRound
}

// NoteCopyResumeDstExistenceLeavingAnchorRound clears resume dst precheck after the anchor round finishes
// (first AdvanceCopyRound call while still positioned on that pass+round).
func (q *Queue) NoteCopyResumeDstExistenceLeavingAnchorRound() {
	q.mu.Lock()
	var cb func()
	if q.copyResumeDstExistenceActive &&
		q.passNumber == q.copyResumeDstExistenceAnchorPass &&
		q.round == q.copyResumeDstExistenceAnchorRound {
		q.copyResumeDstExistenceActive = false
		q.copyResumeRecoveryHashVerify = false
		cb = q.onLeaveCopyResumeWindow
	}
	q.mu.Unlock()
	if cb != nil {
		cb()
	}
}

func (q *Queue) Coordinator() *QueueCoordinator {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.coordinator
}

func (q *Queue) Database() *db.DB {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.database
}

// SealIOWaitActive reports whether seal I/O is blocking (suppresses stall detection).
func (q *Queue) SealIOWaitActive() bool {
	d := q.Database()
	return d != nil && d.SealIOWaitActive()
}

// SealAtHardCap reports whether the seal buffer refuses new leases/pulls until flush drains.
func (q *Queue) SealAtHardCap() bool {
	d := q.Database()
	return d != nil && d.SealAtHardCap()
}

func (q *Queue) ShutdownCtx() context.Context {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.shutdownCtx
}

// InProgressCount returns the number of tasks currently being executed.
func (q *Queue) InProgressCount() int {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return len(q.inProgress)
}

// GetPendingCount returns the number of tasks in the pending buffer.
func (q *Queue) GetPendingCount() int {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return len(q.pendingBuff)
}

func (q *Queue) GetLastPullWasPartial() bool {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.lastPullWasPartial
}

// GetWorkerCount returns the number of workers registered with this queue.
func (q *Queue) GetWorkerCount() int {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return len(q.workers)
}

func (q *Queue) SetFirstPullForRound(value bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.firstPullForRound = value
}

func (q *Queue) MaxRetries() int {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.maxRetries
}

func (q *Queue) EffectiveLeaseBatchSize() int {
	q.mu.RLock()
	n := q.leaseBatchSize
	q.mu.RUnlock()
	if n <= 0 {
		return effectiveLeaseBatchSize()
	}
	if n > maxLeaseBatchSize {
		return maxLeaseBatchSize
	}
	return n
}

// EffectiveRefillBatchSize is how many tasks to pull from Badger when pending is
// low. Derived as 25% of the queue task limit (lease batch), matching PullLowWM.
func (q *Queue) EffectiveRefillBatchSize() int {
	n := q.EffectiveLeaseBatchSize() / 4
	if n < 1 {
		return 1
	}
	return n
}

func (q *Queue) EffectiveDstPullChildMultiplier() int {
	q.mu.RLock()
	n := q.dstPullChildMultiplier
	q.mu.RUnlock()
	if n <= 0 {
		return DefaultDstPullChildMultiplier
	}
	if n < MinDstPullChildMultiplier {
		return MinDstPullChildMultiplier
	}
	if n > MaxDstPullChildMultiplier {
		return MaxDstPullChildMultiplier
	}
	return n
}

// EffectiveDstPullChildQuota returns taskQuota * child multiplier for DST expected-children hydration.
func (q *Queue) EffectiveDstPullChildQuota(taskQuota int) int {
	return taskQuota * q.EffectiveDstPullChildMultiplier()
}

// EffectivePullLowWM returns the low watermark for pulling more work from DB into pendingBuff.
// Base WM is 25% of lease batch size (minimum 1). Pull decisions use pendingBuff length only —
// in-progress leases are not treated as available queue depth.
// Starve nudge: when any worker is idle and pendingCount < live activeWorkers, raise the
// effective WM to pending so underfed pools refill (pending <= WM) without waiting for the
// normal watermark. Especially matters when pending > base WM is false but still below worker count.
func (q *Queue) EffectivePullLowWM() int {
	bs := q.EffectiveLeaseBatchSize()
	wm := bs / 4
	if wm < 1 {
		wm = 1
	}
	pending := q.GetPendingCount()
	active := q.liveActiveWorkers()
	idle := q.IdleWorkerCount()
	if idle > 0 && pending < active {
		if pending > wm {
			return pending
		}
	}
	return wm
}

// IdleWorkerCount returns how many pool handles are currently marked idle.
func (q *Queue) IdleWorkerCount() int {
	q.pool.mu.Lock()
	defer q.pool.mu.Unlock()
	n := 0
	for _, h := range q.pool.handles {
		if h != nil && h.idle.Load() {
			n++
		}
	}
	return n
}

// Keyset cursors are strictly round-scoped per queue. Each queue (src, dst, copy) has its own cursor and runtime;
// we only reset the cursor for the queue that advanced or changed mode. Resets: round advance (setRound), mode switch (setMode).
// Mid-round setters only advance (never rewind) so a slower concurrent pull cannot move the cursor backwards.

func (q *Queue) keysetCursorPtrLocked() *string {
	switch q.name {
	case "src":
		return &q.srcKeysetCursor
	case "dst":
		return &q.dstKeysetCursor
	case "copy", "delete":
		return &q.copyKeysetCursor
	default:
		return nil
	}
}

func (q *Queue) GetKeysetCursor() string {
	q.mu.RLock()
	defer q.mu.RUnlock()
	if cur := q.keysetCursorPtrLocked(); cur != nil {
		return *cur
	}
	return ""
}

// SetKeysetCursor advances this queue's keyset cursor. Never rewinds: a concurrent pull that
// started with an older afterID must not move the cursor backwards (ORDER BY id).
func (q *Queue) SetKeysetCursor(cursor string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	cur := q.keysetCursorPtrLocked()
	if cur == nil || cursor == "" || cursor <= *cur {
		return
	}
	*cur = cursor
}

func (q *Queue) clearKeysetCursorLocked() {
	if cur := q.keysetCursorPtrLocked(); cur != nil {
		*cur = ""
	}
}

// ResetKeysetCursorForShed clears only this queue's keyset cursor. Call when this queue's round advances (setRound) or mode changes (setMode),
// and after ClearPendingBufferForSuspend so Badger pend:* rows that lived only in pendingBuff can be re-pulled. Other queues' cursors are untouched.
func (q *Queue) ResetKeysetCursorForShed() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.clearKeysetCursorLocked()
}

func (q *Queue) GetFilesDiscoveredTotal() int64 {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.filesDiscoveredTotal
}

// SeedDiscoveryCounters restores traversal discovery totals from persisted queue metrics.
func (q *Queue) SeedDiscoveryCounters(files, folders int64) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.filesDiscoveredTotal = files
	q.foldersDiscoveredTotal = folders
}

// SeedCopyCounters restores copy-phase totals from persisted queue metrics.
// bytesFailed is permanently failed eligible file bytes (0 when unknown).
func (q *Queue) SeedCopyCounters(folders, files, bytes, bytesFailed int64) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.foldersCreatedTotal = folders
	q.filesCreatedTotal = files
	q.bytesTransferredTotal = bytes
	q.bytesCopiedLive.Store(bytes)
	if bytesFailed > 0 {
		q.bytesFailedTotal = bytesFailed
	}
}

// SeedAlreadyExistsCounters restores already-exists / not-deleting progress from persisted metrics.
func (q *Queue) SeedAlreadyExistsCounters(folders, files, bytes int64) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.foldersAlreadyExistsTotal = folders
	q.filesAlreadyExistsTotal = files
	q.bytesAlreadyExistsTotal = bytes
}

// SeedFailedItemCounters restores permanent folder/file failure counts from persisted metrics.
func (q *Queue) SeedFailedItemCounters(folders, files int64) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.foldersFailedTotal = folders
	q.filesFailedTotal = files
}

// RecordFailedBytes adds eligible file bytes for a permanent copy/delete failure (touched progress).
func (q *Queue) RecordFailedBytes(bytes int64) {
	if bytes <= 0 {
		return
	}
	q.mu.Lock()
	q.bytesFailedTotal += bytes
	q.mu.Unlock()
}

// GetBytesFailedTotal returns permanently failed eligible file bytes (excludes transferred bytes).
func (q *Queue) GetBytesFailedTotal() int64 {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.bytesFailedTotal
}

func (q *Queue) GetFoldersDiscoveredTotal() int64 {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.foldersDiscoveredTotal
}

// GetTotalDiscovered returns the total number of items discovered (files + folders).
func (q *Queue) GetTotalDiscovered() int64 {
	return q.GetFilesDiscoveredTotal() + q.GetFoldersDiscoveredTotal()
}

// ReportTaskBytesTransferred records absolute mid-flight bytes on a leased task.
// Chunk deltas go to the live byte snapshot (atomic, no queue mutex). Already-exists
// tasks are ignored. Completing a task does not subtract; the snapshot stays monotonic.
func (q *Queue) ReportTaskBytesTransferred(task *TaskBase, absoluteBytes int64) {
	if q == nil || task == nil || absoluteBytes < 0 || task.ProgressAlreadyExists {
		return
	}
	if atomic.LoadInt32(&task.liveBytesDone) != 0 {
		return
	}
	prev := atomic.LoadInt64(&task.BytesTransferred)
	for absoluteBytes > prev {
		if atomic.CompareAndSwapInt64(&task.BytesTransferred, prev, absoluteBytes) {
			delta := absoluteBytes - prev
			atomic.AddInt64(&task.bytesLivePublished, delta)
			q.bytesCopiedLive.Add(delta)
			return
		}
		prev = atomic.LoadInt64(&task.BytesTransferred)
	}
}

func (q *Queue) markLiveBytesDone(task *TaskBase) {
	if task != nil {
		atomic.StoreInt32(&task.liveBytesDone, 1)
	}
}

// creditLiveCopiedRemainder adds any file size not already streamed into the live snapshot.
func (q *Queue) creditLiveCopiedRemainder(task *TaskBase, bytes int64) {
	q.markLiveBytesDone(task)
	published := int64(0)
	if task != nil {
		published = atomic.LoadInt64(&task.bytesLivePublished)
	}
	extra := bytes - published
	if extra > 0 {
		q.bytesCopiedLive.Add(extra)
		if task != nil {
			atomic.AddInt64(&task.bytesLivePublished, extra)
		}
	}
}

// GetLiveBytesTransferredTotal returns the live byte snapshot (streamed chunks).
func (q *Queue) GetLiveBytesTransferredTotal() int64 {
	if q == nil {
		return 0
	}
	n := q.bytesCopiedLive.Load()
	if n < 0 {
		return 0
	}
	return n
}

// GetFoldersCreatedTotal returns the total folders created during copy phase.
func (q *Queue) GetFoldersCreatedTotal() int64 {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.foldersCreatedTotal
}

// GetFilesCreatedTotal returns the total files created during copy phase.
func (q *Queue) GetFilesCreatedTotal() int64 {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.filesCreatedTotal
}

// GetFoldersAlreadyExistsTotal returns folders completed as already-on-destination / not-deleting.
func (q *Queue) GetFoldersAlreadyExistsTotal() int64 {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.foldersAlreadyExistsTotal
}

// GetFilesAlreadyExistsTotal returns files completed as already-on-destination / not-deleting.
func (q *Queue) GetFilesAlreadyExistsTotal() int64 {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.filesAlreadyExistsTotal
}

// GetBytesAlreadyExistsTotal returns file bytes credited for already-on-destination / not-deleting.
func (q *Queue) GetBytesAlreadyExistsTotal() int64 {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.bytesAlreadyExistsTotal
}

// GetFoldersFailedTotal returns permanently failed folders counted after seal accept.
func (q *Queue) GetFoldersFailedTotal() int64 {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.foldersFailedTotal
}

// GetFilesFailedTotal returns permanently failed files counted after seal accept.
func (q *Queue) GetFilesFailedTotal() int64 {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.filesFailedTotal
}

// MemoryStatusTotals returns live pending/failed totals without touching DB.
// RoundStats is the queue's authoritative live accounting during an active run.
func (q *Queue) MemoryStatusTotals() (pending, failed int) {
	q.mu.RLock()
	defer q.mu.RUnlock()
	for _, stats := range q.roundStats {
		if stats == nil {
			continue
		}
		remaining := stats.Expected - stats.Completed
		if remaining > 0 {
			pending += remaining
		}
		failed += stats.Failed
	}
	return pending, failed
}

// SetWorkTotals installs copy/delete phase denominators loaded once at phase setup.
func (q *Queue) SetWorkTotals(t WorkTotals) {
	q.mu.Lock()
	q.workTotals = t
	q.mu.Unlock()
}

// GetWorkTotals returns the in-memory copy/delete phase denominator snapshot.
func (q *Queue) GetWorkTotals() WorkTotals {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.workTotals
}

// GetRoundStats returns the statistics for a specific round. Returns nil if the round has no stats yet.
func (q *Queue) GetRoundStats(round int) *RoundStats {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.roundStats[round]
}

func (q *Queue) getStatsChan() chan QueueStats {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.statsChan
}

func (q *Queue) getStatsTick() *time.Ticker {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.statsTick
}

// GetExecutionTimeDeltas returns a copy of the execution time deltas buffer.
func (q *Queue) GetExecutionTimeDeltas() []time.Duration {
	q.mu.RLock()
	defer q.mu.RUnlock()
	result := make([]time.Duration, len(q.executionTimeDeltas))
	copy(result, q.executionTimeDeltas)
	return result
}

func (q *Queue) getLastAvgTime() time.Time {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.lastAvgTime
}

func (q *Queue) getAvgInterval() time.Duration {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.avgInterval
}

// Setters (write, use Lock)

// SetState sets the queue lifecycle state.
func (q *Queue) SetState(state QueueState) {
	q.mu.Lock()
	q.state = state
	watchdog := q.watchdog
	q.mu.Unlock()

	// Stop watchdog when queue completes or stops
	if (state == QueueStateCompleted || state == QueueStateStopped) && watchdog != nil {
		watchdog.Stop()
	}
}

func (q *Queue) resetPullScopeLocked() {
	q.firstPullForRound = true
	q.clearKeysetCursorLocked()
}

// SetRound sets the queue's current round. Used for resume operations.
func (q *Queue) SetRound(round int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.round = round
	q.resetPullScopeLocked()
}

// SetMode sets the queue mode (traversal, retry, or copy).
func (q *Queue) SetMode(mode QueueMode) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.mode = mode
	q.resetPullScopeLocked()
}

func (q *Queue) SetPulling(pulling bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.pulling = pulling
}

// SetMaxKnownDepth sets the maximum depth for traversal/copy. Set to -1 to auto-detect.
func (q *Queue) SetMaxKnownDepth(depth int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.maxKnownDepth = depth
}

// GetMaxKnownDepth returns the configured max depth (-1 if unset / auto).
func (q *Queue) GetMaxKnownDepth() int {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.maxKnownDepth
}

// EnsureRoundInfo returns the RoundInfo for the specified round, creating it if it doesn't exist.
func (q *Queue) EnsureRoundInfo(round int) *RoundInfo {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.roundInfoMap[round] == nil {
		q.roundInfoMap[round] = &RoundInfo{
			Round:     round,
			StartTime: time.Now(),
		}
	}
	return q.roundInfoMap[round]
}

// RoundInfoReadOnly returns a read-only copy of RoundInfo for the specified round.
// Returns nil if the round doesn't exist yet.
func (q *Queue) RoundInfoReadOnly(round int) *RoundInfo {
	q.mu.RLock()
	defer q.mu.RUnlock()

	if q.roundInfoMap[round] == nil {
		return nil
	}

	// Return a copy to prevent external mutation
	info := *q.roundInfoMap[round]
	return &info
}

// RecordPull records a pull operation for the current round.
func (q *Queue) RecordPull(round int, itemsYielded int, wasPartial bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.roundInfoMap[round] == nil {
		q.roundInfoMap[round] = &RoundInfo{
			Round:     round,
			StartTime: time.Now(),
		}
	}

	info := q.roundInfoMap[round]
	info.PullCount++
	info.LastBatchYield = itemsYielded
	info.ItemsYielded += itemsYielded
	info.LastPullTime = time.Now()
	info.LastPartialPull = wasPartial

	// Calculate avg tasks/sec if we have a start time
	if !info.StartTime.IsZero() {
		elapsed := time.Since(info.StartTime).Seconds()
		if elapsed > 0 {
			info.AvgTasksPerSec = float64(info.TasksCompleted) / elapsed
		}
	}
}

// RecordDBPull stores the last frontier pull size and wall time for queue_stats.
// rows is the raw result count from the query (before enqueue filtering).
func (q *Queue) RecordDBPull(rows int, d time.Duration) {
	if q == nil {
		return
	}
	if d < 0 {
		d = 0
	}
	ns := d.Nanoseconds()
	atomic.StoreInt64(&q.dbPullLastRows, int64(rows))
	atomic.StoreInt64(&q.dbPullLastDurationNs, ns)
	atomic.AddInt64(&q.dbPullAccumDurationNs, ns)
	if q.database != nil {
		q.database.RecordOp(db.OpFrontierPull, q.name, int64(rows), d, nil)
	}
}

// DBPullStats returns the last recorded frontier pull gauges (rows, duration ms, rows/sec).
func (q *Queue) DBPullStats() (rows int64, durationMs, rowsPerSec float64) {
	if q == nil {
		return 0, 0, 0
	}
	rows = atomic.LoadInt64(&q.dbPullLastRows)
	ns := atomic.LoadInt64(&q.dbPullLastDurationNs)
	if ns <= 0 {
		return rows, 0, 0
	}
	durationMs = float64(ns) / 1e6
	sec := float64(ns) / 1e9
	if sec > 0 {
		rowsPerSec = float64(rows) / sec
	}
	return rows, durationMs, rowsPerSec
}

// TakeDBPullDurationNs returns and clears accumulated frontier-pull wall time.
func (q *Queue) TakeDBPullDurationNs() int64 {
	if q == nil {
		return 0
	}
	return atomic.SwapInt64(&q.dbPullAccumDurationNs, 0)
}

// RecordTaskCompletion records a completed task for the current round.
func (q *Queue) RecordTaskCompletion(round int, success bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.roundInfoMap[round] == nil {
		q.roundInfoMap[round] = &RoundInfo{
			Round:     round,
			StartTime: time.Now(),
		}
	}

	info := q.roundInfoMap[round]
	if success {
		info.TasksCompleted++
	} else {
		info.TasksFailed++
	}

	// Update avg tasks/sec
	if !info.StartTime.IsZero() {
		elapsed := time.Since(info.StartTime).Seconds()
		if elapsed > 0 {
			info.AvgTasksPerSec = float64(info.TasksCompleted) / elapsed
		}
	}
}

// SetTraversalCacheLoaded sets whether we have completed the first pull for the current round.
// Until true, CheckTraversalCompletion returns false so the queue does not complete before the first pull.
func (q *Queue) SetTraversalCacheLoaded(loaded bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.traversalCacheLoaded = loaded
}

func (q *Queue) TraversalCacheLoaded() bool {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.traversalCacheLoaded
}

func (q *Queue) SetLastPullWasPartial(value bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.lastPullWasPartial = value
}

// SetShutdownContext sets the shutdown context for the queue.
func (q *Queue) SetShutdownContext(ctx context.Context) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.shutdownCtx = ctx
}

func (q *Queue) SetDatabase(database *db.DB) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.database = database
}

func (q *Queue) setStatsChan(ch chan QueueStats) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.statsChan = ch
}

func (q *Queue) setStatsTick(tick *time.Ticker) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.statsTick = tick
}

func (q *Queue) setAvgExecutionTime(duration time.Duration) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.avgExecutionTime = duration
}

func (q *Queue) setLastAvgTime(t time.Time) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.lastAvgTime = t
}

func (q *Queue) AddInProgress(nodeID string, task *TaskBase) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.addInProgressLocked(nodeID, task, "")
}

// BindLeaseOwner assigns the leasing worker to an already in-progress task.
// Call immediately after Lease/LeaseGroup/LeaseGroupBudget when the worker id is known.
func (q *Queue) BindLeaseOwner(task *TaskBase, owner string) {
	if q == nil || task == nil || task.ID == "" {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	f, ok := q.inProgress[task.ID]
	if !ok || f.task == nil {
		return
	}
	f.owner = owner
	task.LeaseOwner = owner
	task.LeaseEpoch = f.epoch
	q.inProgress[task.ID] = f
}

// addInProgressLocked records a lease. Caller must hold q.mu.
func (q *Queue) addInProgressLocked(nodeID string, task *TaskBase, owner string) {
	if nodeID == "" || task == nil {
		return
	}
	q.leaseEpochSeq++
	epoch := q.leaseEpochSeq
	task.LeaseOwner = owner
	task.LeaseEpoch = epoch
	q.inProgress[nodeID] = inFlight{task: task, owner: owner, epoch: epoch}
}

func (q *Queue) RemoveInProgress(nodeID string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if f, ok := q.inProgress[nodeID]; ok {
		// Drop any remaining attempt weight (complete paths release to seal first).
		if f.task != nil && f.task.MemWeight > 0 && q.memWeight != nil {
			w := f.task.MemWeight
			f.task.MemWeight = 0
			q.memWeight.Release(memweight.InFlight, w)
		}
		q.markLiveBytesDone(f.task)
		delete(q.inProgress, nodeID)
	}
}

// LeaseMatches reports whether task still holds the current in-progress lease.
// Empty owner on the flight entry accepts any completer (test helpers).
func (q *Queue) LeaseMatches(task *TaskBase) bool {
	if q == nil || task == nil || task.ID == "" {
		return false
	}
	q.mu.RLock()
	defer q.mu.RUnlock()
	f, ok := q.inProgress[task.ID]
	if !ok || f.task == nil {
		return false
	}
	if f.epoch != task.LeaseEpoch {
		return false
	}
	if f.owner != "" && task.LeaseOwner != "" && f.owner != task.LeaseOwner {
		return false
	}
	return true
}

func (q *Queue) HasInProgress(nodeID string) bool {
	q.mu.RLock()
	defer q.mu.RUnlock()
	_, ok := q.inProgress[nodeID]
	return ok
}

func (q *Queue) IncrementRoundStatsCompleted(round int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	stats := q.getOrCreateRoundStatsUnlocked(round)
	stats.Completed++
}

// ResetRoundStatsCompleted zeros Completed for all rounds. Call when switching copy pass
// so pass 2 stats (files) don't include pass 1 completions (folders).
func (q *Queue) ResetRoundStatsCompleted() {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, stats := range q.roundStats {
		if stats != nil {
			stats.Completed = 0
		}
	}
}

func (q *Queue) IncrementRoundStatsFailed(round int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	stats := q.getOrCreateRoundStatsUnlocked(round)
	stats.Failed++
}

// getOrCreateRoundStatsUnlocked is a helper used internally by other locked methods
func (q *Queue) getOrCreateRoundStatsUnlocked(round int) *RoundStats {
	if q.roundStats[round] == nil {
		q.roundStats[round] = &RoundStats{}
	}
	return q.roundStats[round]
}

// RoundExpected returns the Expected count for round, or -1 if not set yet.
func (q *Queue) RoundExpected(round int) int {
	q.mu.RLock()
	defer q.mu.RUnlock()
	if q.roundStats[round] == nil {
		return -1
	}
	return q.roundStats[round].Expected
}

// SetExpectedFromStatsBucket sets roundStats[round].Expected from src_stats/dst_stats PK reads.
func (q *Queue) SetExpectedFromStatsBucket(round int) {
	database := q.Database()
	if database == nil {
		return
	}
	queueType := GetQueueType(q.name)
	mode := q.GetMode()
	var expected int64
	var err error

	switch mode {
	case QueueModeTraversal:
		if database.Ops() != nil {
			side := opsdb.SideSRC
			if queueType == "DST" {
				side = opsdb.SideDST
			}
			expected, err = database.GetSchedCountAtDepth(side, opsdb.PhaseTrav, round, db.NodeTypeFolder)
			if err != nil {
				fmt.Println("error getting sched pending count at depth", err)
				return
			}
		} else if round == 0 {
			expected = 1
		} else {
			expected, err = stats.GetStatsCountAtDepth(database, queueType, round, db.StatsKey(db.StatsKindTraversal, db.StatusPending))
			if err != nil {
				fmt.Println("error getting pending traversal count at depth from stats", err)
				return
			}
		}
	case QueueModeRetry:
		if database.Ops() != nil {
			side := opsdb.SideSRC
			if queueType == "DST" {
				side = opsdb.SideDST
			}
			expected, err = database.GetSchedCountAtDepth(side, opsdb.PhaseTrav, round, db.NodeTypeFolder)
			if err != nil {
				fmt.Println("error getting sched pending count at depth for retry", err)
				return
			}
		} else {
			expected, err = stats.GetStatsCountAtDepth(database, queueType, round, db.StatsKey(db.StatsKindTraversal, db.StatusPending))
			if err != nil {
				fmt.Println("error getting pending traversal count at depth from stats", err)
				return
			}
		}
	case QueueModeGPL:
		expected, err = stats.GetGPLCountAtDepthFromLive(database, queueType, round, db.GPLStatusPending)
		if err != nil {
			fmt.Println("error getting pending gpl count at depth from live", err)
			return
		}
	case QueueModeCopy:
		copyPass := q.GetCopyPass()
		nodeType := db.NodeTypeFolder
		if copyPass == 2 {
			nodeType = db.NodeTypeFile
		}
		if database.Ops() != nil {
			expected, err = database.GetSchedCountAtDepth(opsdb.SideSRC, opsdb.PhaseCopy, round, nodeType)
			if err != nil {
				fmt.Println("error getting copy sched count at depth", err)
				return
			}
		} else {
			expected, err = stats.GetCopyCountAtDepth(database, round, nodeType, db.CopyStatusPending, false)
			if err != nil {
				fmt.Println("error getting copy count at depth", err)
				return
			}
		}
	case QueueModeCopyRetry:
		copyPass := q.GetCopyPass()
		nodeType := db.NodeTypeFolder
		if copyPass == 2 {
			nodeType = db.NodeTypeFile
		}
		expected, err = stats.GetCopyCountAtDepth(database, round, nodeType, db.CopyStatusFailed, false)
		if err != nil {
			fmt.Println("error getting copy count at depth", err)
			return
		}
	case QueueModeDelete:
		deletePass := q.GetCopyPass()
		nodeType := db.NodeTypeFolder
		if deletePass == 2 {
			nodeType = db.NodeTypeFile
		}
		if database.Ops() != nil {
			expected, err = database.GetSchedCountAtDepth(opsdb.SideSRC, opsdb.PhaseDel, round, nodeType)
			if err != nil {
				fmt.Println("error getting delete sched count at depth", err)
				return
			}
		} else {
			expected, err = stats.GetDeleteCountAtDepth(database, round, nodeType, db.DeleteStatusPendingExplicit, false)
			if err != nil {
				fmt.Println("error getting delete count at depth", err)
				return
			}
		}
	case QueueModeDeleteRetry:
		deletePass := q.GetCopyPass()
		nodeType := db.NodeTypeFolder
		if deletePass == 2 {
			nodeType = db.NodeTypeFile
		}
		expected, err = stats.GetDeleteCountAtDepth(database, round, nodeType, db.DeleteStatusFailed, false)
		if err != nil {
			fmt.Println("error getting delete count at depth", err)
			return
		}
	default:
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	stats := q.getOrCreateRoundStatsUnlocked(round)
	stats.Expected = int(expected)
}

func (q *Queue) appendExecutionTimeDelta(delta time.Duration) {
	q.mu.Lock()
	defer q.mu.Unlock()
	// Add to buffer (max 100 items)
	if len(q.executionTimeDeltas) >= 100 {
		// Remove oldest item (FIFO)
		q.executionTimeDeltas = q.executionTimeDeltas[1:]
	}
	q.executionTimeDeltas = append(q.executionTimeDeltas, delta)
}

func (q *Queue) clearExecutionTimeDeltas() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.executionTimeDeltas = q.executionTimeDeltas[:0]
}

// Batch operations

// StateSnapshot returns a snapshot of queue state for use in logic functions
type QueueStateSnapshot struct {
	State              QueueState
	Round              int
	PendingCount       int
	InProgressCount    int
	Pulling            bool
	LastPullWasPartial bool
	FirstPullForRound  bool
	PullLowWM          int
	Database           *db.DB
	Mode               QueueMode
}

func (q *Queue) StateSnapshot() QueueStateSnapshot {
	q.mu.RLock()
	defer q.mu.RUnlock()
	leaseCap := effectiveLeaseBatchSize()
	if q.leaseBatchSize > 0 {
		leaseCap = q.leaseBatchSize
		if leaseCap > maxLeaseBatchSize {
			leaseCap = maxLeaseBatchSize
		}
	}
	wm := leaseCap / 4
	if wm < 1 {
		wm = 1
	}
	return QueueStateSnapshot{
		State:              q.state,
		Round:              q.round,
		PendingCount:       len(q.pendingBuff),
		InProgressCount:    len(q.inProgress),
		Pulling:            q.pulling,
		LastPullWasPartial: q.lastPullWasPartial,
		FirstPullForRound:  q.firstPullForRound,
		PullLowWM:          wm,
		Database:           q.database,
		Mode:               q.mode,
	}
}

// recordDequeueSkipLocked bumps dequeue skip counters. Caller must hold q.mu.
func (q *Queue) recordDequeueSkipLocked(reason string) (shouldLog bool, queueRound int, state QueueState, workers, pendingBuf, inProgress int, oldRoundSkips, emptyIDSkips, inProgressSkips int64) {
	switch reason {
	case "old_round":
		q.dequeueSkipOldRound++
	case "empty_id":
		q.dequeueSkipEmptyID++
	case "already_in_progress":
		q.dequeueSkipInProgress++
	}
	queueRound = q.round
	state = q.state
	workers = len(q.workers)
	pendingBuf = len(q.pendingBuff)
	inProgress = len(q.inProgress)
	oldRoundSkips = q.dequeueSkipOldRound
	emptyIDSkips = q.dequeueSkipEmptyID
	inProgressSkips = q.dequeueSkipInProgress
	if q.name == "dst" && q.coordinator != nil && q.coordinator.IsCompleted("src") {
		now := time.Now()
		if q.dequeueDebugLastLogAt.IsZero() || now.Sub(q.dequeueDebugLastLogAt) >= 2*time.Second {
			q.dequeueDebugLastLogAt = now
			shouldLog = true
			q.dequeueSkipOldRound = 0
			q.dequeueSkipEmptyID = 0
			q.dequeueSkipInProgress = 0
		}
	}
	return shouldLog, queueRound, state, workers, pendingBuf, inProgress, oldRoundSkips, emptyIDSkips, inProgressSkips
}

// MarkUserCancelled records a Progress Monitor cancel so this node cannot be
// re-added or re-leased for the rest of the run (same-session suppress).
func (q *Queue) MarkUserCancelled(nodeID string) {
	if q == nil || nodeID == "" {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.userCancelled == nil {
		q.userCancelled = make(map[string]struct{})
	}
	q.userCancelled[nodeID] = struct{}{}
}

// WasUserCancelled reports whether nodeID was cancelled this run.
func (q *Queue) WasUserCancelled(nodeID string) bool {
	if q == nil || nodeID == "" {
		return false
	}
	q.mu.RLock()
	defer q.mu.RUnlock()
	_, ok := q.userCancelled[nodeID]
	return ok
}

// Add enqueues a task into the pending buffer. Returns false if task is nil, has empty ID, or is already in progress.
func (q *Queue) Add(task *TaskBase) bool {
	if task == nil {
		return false
	}
	nodeID := task.ID
	if nodeID == "" {
		// With deterministic IDs, task.ID should always be pre-computed
		// This is a programming error if we reach here
		if logservice.LS != nil {
			err := logservice.LS.Log("error",
				"enqueuePending called with empty task.ID - this indicates a bug in ID generation",
				"queue", q.name, q.name)
			if err != nil {
				fmt.Println("error logging", err)
			}
		}
		return false
	}

	// Atomically check and add in a single lock
	q.mu.Lock()
	defer q.mu.Unlock()

	if _, cancelled := q.userCancelled[nodeID]; cancelled {
		return false
	}
	if _, exists := q.inProgress[nodeID]; exists {
		return false
	}

	q.notePendingAdmit(task)
	q.pendingBuff = append(q.pendingBuff, task)
	return true
}

// leaseAdmitOnce pops up to maxN pending tasks and marks each in-progress under one lock.
// Prefer this over a bare pendingBuff pop so completion checks never see a floating lease.
func (q *Queue) leaseAdmitOnce(maxN int) []*TaskBase {
	if maxN <= 0 {
		maxN = 1
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	out := make([]*TaskBase, 0, maxN)
	for len(out) < maxN {
		task := q.popPendingAdmitLocked()
		if task == nil {
			break
		}
		out = append(out, task)
	}
	return out
}

// popPendingAdmitLocked pops one pending task and records it in-progress.
// Empty / cancelled / already-in-progress entries are skipped (not left floating).
// Caller must hold q.mu. Old-round buffered tasks are still leased.
func (q *Queue) popPendingAdmitLocked() *TaskBase {
	for len(q.pendingBuff) > 0 {
		task := q.pendingBuff[0]
		q.pendingBuff = q.pendingBuff[1:]
		if task == nil || task.ID == "" {
			q.recordDequeueSkipLocked("empty_id")
			continue
		}
		if _, exists := q.inProgress[task.ID]; exists {
			q.recordDequeueSkipLocked("already_in_progress")
			continue
		}
		if _, cancelled := q.userCancelled[task.ID]; cancelled {
			continue
		}
		task.Locked = true
		task.LeaseTime = time.Now()
		q.noteLeaseMove(task)
		q.addInProgressLocked(task.ID, task, "")
		return task
	}
	return nil
}
