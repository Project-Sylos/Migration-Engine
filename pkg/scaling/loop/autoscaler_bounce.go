// Copyright 2025 Sylos contributors
// SPDX-License-Identifier: LGPL-2.1-or-later

package loop

import (
	"fmt"
	"time"

	"github.com/Project-Sylos/Migration-Engine/pkg/scaling/softcap"
)

func (a *Autoscaler) bounceMaxCooldown() time.Duration {
	if a == nil {
		return 10 * time.Minute
	}
	if a.efficiency.MaxProbeCooldown > 0 {
		return a.efficiency.MaxProbeCooldown
	}
	return 10 * time.Minute
}

// noteSoftCapThrottle updates soft-cap ceiling memory and ratchets FS probe bounce
// after a real FS_THROTTLE worker drop (or inter-op increase at floor).
func (a *Autoscaler) noteSoftCapThrottle(st *softcap.State, now time.Time, rateLimitedUntil time.Time) {
	if a == nil || st == nil {
		return
	}
	st.RatchetProbeBounce(a.softCap.ProbeCooldown, a.bounceMaxCooldown(), now, rateLimitedUntil)
	if a.debugAutoscaler {
		a.debugAutoscalerPrint(fmt.Sprintf("  soft-cap probe bounce: wait=%s ceiling=%d softCap=%d",
			st.ProbeBounce.Round(time.Millisecond), st.CeilingSafe, st.SoftCap))
	}
}
