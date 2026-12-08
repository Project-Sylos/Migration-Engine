// Copyright 2025 Sylos contributors
// SPDX-License-Identifier: LGPL-2.1-or-later

package queue

import (
	"time"

	"github.com/Project-Sylos/Sylos-FS/pkg/types"
)

// Task types
const (
	TaskTypeSrcTraversal = "src-traversal"
	TaskTypeDstTraversal = "dst-traversal"
	TaskTypeUpload       = "upload"
	TaskTypeCopy         = "copy"
	TaskTypeCopyFolder   = "copy-folder" // Copy phase: create folder
	TaskTypeCopyFile     = "copy-file"   // Copy phase: copy file with streaming
	TaskTypeDeleteFolder = "delete-folder"
	TaskTypeDeleteFile   = "delete-file"
	TaskTypeGPL          = "gpl-revalidate"
)

// SrcNodeMeta holds Depth and CopyStatus for an SRC node; used by DST tasks at completion to avoid per-child DB lookups.
type SrcNodeMeta struct {
	Depth           int
	TraversalStatus string
	CopyStatus      string
	DeleteStatus    string
	GPLState        string
}

// RetryDstChild holds DST child node meta for retry DST cleanup; populated at pull to avoid per-child DB lookups.
type RetryDstChild struct {
	ID              string
	Depth           int
	TraversalStatus string
}

// RetryDstCleanup holds DST counterpart and its children meta for SRC folder tasks in retry mode; populated at pull.
type RetryDstCleanup struct {
	DstID        string
	DstDepth     int
	DstOldStatus string
	Children     []RetryDstChild
}

// TaskBase represents the foundational structure for all task types.
// Workers lease tasks, mark them Locked, and attempt execution.
// Tasks are identified by ULID (ID) for internal tracking.
type TaskBase struct {
	ID                    string                 // ULID for internal tracking (database keys)
	Type                  string                 // Task type: "src-traversal", "dst-traversal", "upload", etc.
	Folder                types.Folder           // Folder to process (if applicable)
	File                  types.File             // File to process (if applicable)
	Locked                bool                   // Whether this task is currently leased by a worker
	Attempts              int                    // Number of execution attempts
	Status                string                 // Execution result: "successful", "failed" (set by queue)
	WorkerResult          string                 // Worker execution result: "success", "error" (set by worker before ReportTaskResult)
	LastError             string                 // Error message from last execution attempt (set by worker, written by queue)
	ExpectedFolders       []types.Folder         // Expected folders (dst tasks only)
	ExpectedFiles         []types.File           // Expected files (dst tasks only)
	ExpectedSrcIDMap      map[string]string      // Map of Type+Name -> SRC node ID for matching (dst tasks only)
	ExpectedSrcNodeMeta   map[string]SrcNodeMeta // SRC node Depth/CopyStatus keyed by SRC ID (dst tasks only, populated at pull)
	SrcParentDeleteStatus string                 // SRC parent delete_status at pull (dst traversal + copy; avoids per-child DB lookup at complete)
	RetryDstCleanup       *RetryDstCleanup       // DST counterpart + children meta for SRC folder in retry mode (populated at pull)
	DiscoveredChildren    []ChildResult          // Children discovered during execution
	Round                 int                    // The round this task belongs to (for buffer coordination)
	LeaseTime             time.Time              // Time when task was leased (for execution time tracking)
	CopyStatus            string                 // Current SRC copy status from DB (used to preserve copy_status on traversal completion events)
	DeleteStatus          string                 // Current SRC delete status from DB (delete phase)
	// Copy phase specific fields
	CopyPass             int    // Copy pass number (1 for folders, 2 for files)
	SrcLogicalPath       string // SRC root-relative path at pull time (immune to dst adapter path metadata)
	SrcLogicalParentPath string // SRC parent path at pull time
	SrcTraversalStatus   string // SRC node traversal_status at pull time (preserved when writing copy_status events)
	// ExclusionSource is sealed at pull (discovery-retry marks / manual exclude provenance).
	ExclusionSource    string
	BytesTransferred   int64  // Bytes transferred for file copy tasks (absolute offset; atomic in ReportTaskBytesTransferred)
	bytesLivePublished int64  // Bytes already added to Queue.bytesCopiedLive for this task
	liveBytesDone      int32  // 1 after complete/fail/abandon; ReportTaskBytesTransferred becomes a no-op
	DstParentID        string // Destination parent folder ServiceID for FS create
	DstParentNodeID    string // Destination parent folder internal UUID (id_map)
	// Prefetched at copy pull for paired SRC→DST peers (no per-task Badger hits).
	DstPeerID         string // Mapped DST node id
	DstPeerCopyStatus string // DST bookkeeping copy status (needs_overwrite / already_existed / …)
	DstPeerServiceID  string // Mapped DST FS service id (for delete-before-create)
	ResolvedDstName   string // Basename/segment from accepted path_events (empty = use original name)
	ParentGPLState    string // Parent gpl_state JSON (GPL cascade)
	GPLState          string // This node's gpl_state JSON (GPL cascade)
	// ProgressAlreadyExists: DST existence precheck found an up-to-date match; complete as
	// successful but count under already-exists progress (not streamed copy bytes).
	ProgressAlreadyExists bool
	// Transfer checkpoint (file copy); copy_status stays pending while Offset > 0 or DstRef set.
	XferOffset      int64
	XferSrcSize     int64
	XferSrcMTime    string
	XferDstRef      string // attempt marker: set at OpenWrite, cleared only on success
	XferResumeToken string // opaque provider resume token (e.g. Graph uploadUrl)
	// Lease ownership (set at lease time; used to drop stale completions).
	LeaseOwner string
	LeaseEpoch uint64
	// UserCancelRequested is set when Progress Monitor cancels a live lease.
	// Soft grace asks the worker to stop; UserCancelHard is set when the grace
	// expires and the lease context is force-cancelled.
	UserCancelRequested bool
	UserCancelHard      bool
	// DisplayPath is the write-once root-relative name path for filter rules (SRC).
	DisplayPath string
	// IncludeOnlyJSON is JSON []child service IDs; empty = unrestricted ListChildren keep-all.
	IncludeOnlyJSON string
	// MemWeight is this attempt's running memory-weight total (pending/inFlight ledger).
	MemWeight int64
}

// ChildResult represents a discovered child node with its traversal status.
type ChildResult struct {
	Folder        types.Folder // Folder info (if folder)
	File          types.File   // File info (if file)
	Status        string       // "pending", "successful", "missing"; legacy "not_on_src"
	IsFile        bool         // true if this is a file, false if folder
	SrcID         string       // ULID of corresponding SRC node (for DST nodes only, set during matching)
	SrcCopyStatus   string // Copy status to update on SRC node (if SrcID is set and match found): "pending", "already_existed", empty if no update needed
	DstCopyStatus   string // DST bookkeeping copy status: destination_only / already_existed / needs_overwrite
	ExclusionSource string // optional SRC exclusion provenance (e.g. force_replace_copy for source_wins)
}

func folderFirstString(folderVal, fileVal string) string {
	if folderVal != "" {
		return folderVal
	}
	return fileVal
}

func taskNodeKind(taskType string, folder types.Folder, file types.File) (isFolder, isFile bool) {
	switch taskType {
	case TaskTypeCopyFolder, TaskTypeDeleteFolder:
		return true, false
	case TaskTypeCopyFile, TaskTypeDeleteFile:
		return false, true
	}
	return folder.ServiceID != "", file.ServiceID != ""
}

// Identifier returns the unique identifier for this task (absolute path).
func (t *TaskBase) Identifier() string {
	return folderFirstString(t.Folder.ServiceID, t.File.ServiceID)
}

// LocationPath returns the logical, root-relative path for this task.
// For Spectra/cloud this is often an id_path (UUID ancestry), not a display name path.
func (t *TaskBase) LocationPath() string {
	return folderFirstString(t.Folder.LocationPath, t.File.LocationPath)
}

// DisplayName returns the provider-reported basename for this task.
func (t *TaskBase) DisplayName() string {
	name := folderFirstString(t.Folder.DisplayName, t.File.DisplayName)
	if name != "" {
		return name
	}
	if t.ResolvedDstName != "" {
		return t.ResolvedDstName
	}
	return ""
}

// IsFolder returns whether this task represents a folder traversal.
// Copy phase: use TaskType (copy-folder) so folder tasks are recognized even when ServiceID is empty;
// traversal/retry still use Folder.ServiceID when Type is not copy-folder/copy-file.
func (t *TaskBase) IsFolder() bool {
	isFolder, _ := taskNodeKind(t.Type, t.Folder, t.File)
	return isFolder
}

// IsFile returns whether this task represents a file operation.
func (t *TaskBase) IsFile() bool {
	_, isFile := taskNodeKind(t.Type, t.Folder, t.File)
	return isFile
}

// UploadTask represents a task to upload a file from source to destination.
type UploadTask struct {
	TaskBase
	SrcId  string // Source file identifier
	DstId  string // Destination parent folder identifier
	DstCtx types.ServiceContext
}

// CopyTask represents a generic copy operation.
type CopyTask struct {
	TaskBase
	SrcId  string
	DstId  string
	DstCtx types.ServiceContext
}
