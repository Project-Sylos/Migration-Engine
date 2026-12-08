// Copyright 2025 Sylos contributors
// SPDX-License-Identifier: LGPL-2.1-or-later

package profile

import (
	fstypes "github.com/Project-Sylos/Sylos-FS/pkg/types"

	"github.com/Project-Sylos/Migration-Engine/pkg/queue"
)

// ActiveOperations returns FS operations performed by workers for this context.
func ActiveOperations(ctx queue.ScalingContext) []FSOperation {
	switch ctx.Mode {
	case queue.ScalingModeCopy, queue.ScalingModeCopyRetry:
		if ctx.CopyPass == 1 {
			return []FSOperation{OpCreateFolder}
		}
		return []FSOperation{OpDownload, OpUpload}
	case queue.ScalingModeTraversal, queue.ScalingModeRetry:
		return []FSOperation{OpListChildren}
	case queue.ScalingModeDelete, queue.ScalingModeDeleteRetry:
		return []FSOperation{OpDelete}
	default:
		return nil
	}
}

// ResolveOperationProfile returns the composed OperationProfile for the context (before adapter pagination).
func ResolveOperationProfile(ctx queue.ScalingContext) OperationProfile {
	switch ctx.Mode {
	case queue.ScalingModeTraversal, queue.ScalingModeRetry:
		switch ctx.QueueName {
		case "src":
			return LookupOperationProfile(ctx.SrcProvider, "", OpListChildren)
		case "dst":
			return LookupOperationProfile(ctx.DstProvider, "", OpListChildren)
		default:
			if ctx.SrcProvider != "" {
				return LookupOperationProfile(ctx.SrcProvider, "", OpListChildren)
			}
			return LookupOperationProfile(ctx.DstProvider, "", OpListChildren)
		}
	case queue.ScalingModeCopy, queue.ScalingModeCopyRetry:
		if ctx.CopyPass == 1 {
			return LookupOperationProfile(ctx.DstProvider, "", OpCreateFolder)
		}
		srcDL := LookupOperationProfile(ctx.SrcProvider, "", OpDownload)
		dstUL := LookupOperationProfile(ctx.DstProvider, "", OpUpload)
		return ComposePipelineMin(srcDL, dstUL)
	case queue.ScalingModeDelete, queue.ScalingModeDeleteRetry:
		// Delete is SRC-only but shares a similar concurrency footprint with traversal.
		// Use each side's list_children profile and take the pipeline min so OneDrive↔Drive
		// (etc.) starts at the lower of the two traversal ceilings, not a single-worker default.
		srcList := LookupOperationProfile(ctx.SrcProvider, "", OpListChildren)
		if ctx.DstProvider == "" {
			return srcList
		}
		dstList := LookupOperationProfile(ctx.DstProvider, "", OpListChildren)
		if ctx.SrcProvider == "" {
			return dstList
		}
		return ComposePipelineMin(srcList, dstList)
	default:
		return LookupOperationProfile("generic", "", OpListChildren)
	}
}

// ResolveEffectiveProfile returns actuator-ready profile for the context.
func ResolveEffectiveProfile(ctx queue.ScalingContext, srcAdapter, dstAdapter fstypes.FSAdapter) FSPerformanceProfile {
	op := ResolveOperationProfile(ctx)
	prof := ToActuatorProfile(op)
	if !usesListKnobs(ctx) {
		return prof
	}
	var adapter fstypes.FSAdapter
	switch ctx.QueueName {
	case "src":
		adapter = srcAdapter
	case "dst":
		adapter = dstAdapter
	}
	if adapter != nil {
		prof = ApplyAdapterListPagination(prof, adapter)
	}
	return prof
}

func usesListKnobs(ctx queue.ScalingContext) bool {
	for _, op := range ActiveOperations(ctx) {
		if op == OpListChildren {
			return true
		}
	}
	return false
}

// ResolveInitialWorkers returns startup worker count for a scaling context.
func ResolveInitialWorkers(ctx queue.ScalingContext, requested int) int {
	op := ResolveOperationProfile(ctx)
	return EffectiveWorkersFromOperation(requested, op)
}
