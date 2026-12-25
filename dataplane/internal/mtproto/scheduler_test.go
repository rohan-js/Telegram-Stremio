package mtproto

import (
	"math"
	"testing"
	"time"
)

func almostEqual(a, b, eps float64) bool {
	return math.Abs(a-b) <= eps
}

func TestScoreBot_DCGeographyNormalization(t *testing.T) {
	w := DefaultWeights()
	now := time.Unix(1_700_000_000, 0)

	// Same absolute TTFB (150ms) is 3.0x baseline for DC5 (50ms) but 1.0x for DC4 (150ms).
	b := BotStats{
		BotIdx:   0,
		Lane:     "warp",
		EWMAMbps: 10.0,
		EWMATTFB: 150 * time.Millisecond,
		Inflight: 0,
		Window:   4,
		Now:      now,
	}

	sDC5 := ScoreBot(b, 5, "", w)
	sDC4 := ScoreBot(b, 4, "", w)
	if sDC4 <= sDC5 {
		t.Fatalf("expected DC4 score (%.3f) > DC5 score (%.3f) for identical 150ms TTFB", sDC4, sDC5)
	}

	expectedDiff := w.TTFB * (3.0 - 1.0)
	if !almostEqual(sDC4-sDC5, expectedDiff, 1e-9) {
		t.Fatalf("unexpected DC normalization diff: got %.6f want %.6f", sDC4-sDC5, expectedDiff)
	}
}

func TestScoreBot_LaneDiversityPreference(t *testing.T) {
	w := DefaultWeights()
	same := BotStats{BotIdx: 0, Lane: "warp", EWMAMbps: 8, Window: 4}
	diff := BotStats{BotIdx: 1, Lane: "relay", EWMAMbps: 8, Window: 4}

	sSame := ScoreBot(same, 5, "warp", w)
	sDiff := ScoreBot(diff, 5, "warp", w)
	if !almostEqual(sDiff-sSame, w.LaneBonus, 1e-9) {
		t.Fatalf("expected lane diversity bonus %.3f, got %.6f", w.LaneBonus, sDiff-sSame)
	}
	if sDiff <= sSame {
		t.Fatalf("expected different lane to score higher")
	}
}

func TestScoreBot_MediaOnlyPreference(t *testing.T) {
	w := DefaultWeights()
	regular := BotStats{BotIdx: 0, Lane: "warp", MediaOnly: false, EWMAMbps: 8, Window: 4}
	media := BotStats{BotIdx: 1, Lane: "warp", MediaOnly: true, EWMAMbps: 8, Window: 4}

	sReg := ScoreBot(regular, 5, "", w)
	sMed := ScoreBot(media, 5, "", w)
	if !almostEqual(sMed-sReg, w.MediaOnly, 1e-9) {
		t.Fatalf("expected media_only bonus %.3f, got %.6f", w.MediaOnly, sMed-sReg)
	}
	if sMed <= sReg {
		t.Fatalf("expected media_only bot to score higher")
	}
}

func TestScoreBot_ErrorPenaltyExponentialDecay(t *testing.T) {
	w := DefaultWeights()
	now := time.Unix(1_700_000_000, 0)

	freshErr := BotStats{
		BotIdx:        0,
		EWMAMbps:      10,
		Window:        4,
		ErrorPenalty:  1.0,
		LastErrorTime: now,
		Now:           now,
	}
	decayedErr := freshErr
	decayedErr.LastErrorTime = now.Add(-60 * time.Second) // 1 * tau

	clean := BotStats{BotIdx: 0, EWMAMbps: 10, Window: 4, Now: now}

	sClean := ScoreBot(clean, 5, "", w)
	sFresh := ScoreBot(freshErr, 5, "", w)
	sDecayed := ScoreBot(decayedErr, 5, "", w)

	if !almostEqual(sClean-sFresh, 1.0, 1e-9) {
		t.Fatalf("expected fresh error penalty 1.0, got %.6f", sClean-sFresh)
	}
	wantDecayed := math.Exp(-1.0)
	if !almostEqual(sClean-sDecayed, wantDecayed, 1e-6) {
		t.Fatalf("expected decayed error penalty %.6f, got %.6f", wantDecayed, sClean-sDecayed)
	}
}

func TestAdaptiveHedgeDelay_Clamping(t *testing.T) {
	if got := AdaptiveHedgeDelay(10*time.Millisecond, 50*time.Millisecond); got != MinHedgeDelay {
		t.Fatalf("expected min clamp %v, got %v", MinHedgeDelay, got)
	}
	if got := AdaptiveHedgeDelay(3*time.Second, 5*time.Second); got != MaxHedgeDelay {
		t.Fatalf("expected max clamp %v, got %v", MaxHedgeDelay, got)
	}
	got := AdaptiveHedgeDelay(400*time.Millisecond, 900*time.Millisecond)
	if got != 900*time.Millisecond {
		t.Fatalf("expected 900ms, got %v", got)
	}
	got = AdaptiveHedgeDelay(800*time.Millisecond, 900*time.Millisecond)
	if got != 1000*time.Millisecond {
		t.Fatalf("expected 1.25x EWMA = 1000ms, got %v", got)
	}
}

func TestHedgeBudget_FivePercentCapAndExemptions(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	hb := NewHedgeBudget()
	hb.SetClock(func() time.Time { return now })

	// First 2 chunks are exempt even with zero prior RPCs.
	if !hb.AllowHedge(0, 0.80) {
		t.Fatalf("expected chunk 0 to be exempt from hedge budget")
	}
	if !hb.AllowHedge(1, 0.80) {
		t.Fatalf("expected chunk 1 to be exempt from hedge budget")
	}

	// Non-exempt chunk denied when 2 hedges already exist and RPC count is tiny.
	for i := 0; i < 40; i++ {
		hb.RecordRPC()
	}
	// 5% of 40 = 2 hedges allowed; 2 were already recorded by exempt chunks.
	if hb.AllowHedge(5, 0.80) {
		t.Fatalf("expected 3rd hedge to be rejected at 40 RPCs (5%% cap)")
	}

	// At 60 RPCs, 5% = 3 hedges allowed.
	for i := 0; i < 20; i++ {
		hb.RecordRPC()
	}
	if !hb.AllowHedge(5, 0.80) {
		t.Fatalf("expected 3rd hedge to be allowed at 60 RPCs (5%% cap)")
	}
	if hb.AllowHedge(6, 0.80) {
		t.Fatalf("expected 4th hedge to be rejected at 60 RPCs (5%% cap)")
	}

	// After rolling 60s window expires, old hedges are pruned.
	now = now.Add(61 * time.Second)
	for i := 0; i < 20; i++ {
		hb.RecordRPC()
	}
	if !hb.AllowHedge(10, 0.80) {
		t.Fatalf("expected hedge to be allowed after 60s window rollover")
	}
}

func TestHedgeBudget_HeadroomCircuitBreaker(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	hb := NewHedgeBudget()
	hb.SetClock(func() time.Time { return now })

	for i := 0; i < 100; i++ {
		hb.RecordRPC()
	}

	// Dropping below 0.25 trips the breaker (even for exempt chunks).
	if hb.AllowHedge(0, 0.20) {
		t.Fatalf("expected hedge suppressed when headroom < 0.25")
	}

	// Hysteresis: headroom in [0.25, 0.40] keeps breaker tripped.
	if hb.AllowHedge(0, 0.35) {
		t.Fatalf("expected hedge to remain suppressed at headroom 0.35 (<= 0.40)")
	}
	if hb.AllowHedge(5, 0.40) {
		t.Fatalf("expected hedge to remain suppressed at headroom 0.40 (must be > 0.40)")
	}

	// Recovering above 0.40 closes the breaker again.
	if !hb.AllowHedge(5, 0.45) {
		t.Fatalf("expected hedge re-enabled when headroom > 0.40")
	}
}

func TestCooldownTracker_BotDCScopingAndFloodKinds(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	ct := NewCooldownTracker()
	ct.SetClock(func() time.Time { return now })
	ct.SetRand(func() float64 { return 0.5 }) // +12.5% jitter

	dStd := ct.RecordFlood(1, 5, 10*time.Second, FloodWait)
	if dStd != 11250*time.Millisecond {
		t.Fatalf("unexpected FLOOD_WAIT duration: got %v want 11.25s", dStd)
	}

	// Same bot, different DC must NOT be cooling down.
	if cooling, _, _ := ct.IsCoolingDown(1, 4); cooling {
		t.Fatalf("expected (bot=1, dc=4) not to be affected by (bot=1, dc=5) cooldown")
	}
	// Different bot, same DC must NOT be cooling down.
	if cooling, _, _ := ct.IsCoolingDown(2, 5); cooling {
		t.Fatalf("expected (bot=2, dc=5) not to be affected by (bot=1, dc=5) cooldown")
	}

	// FLOOD_PREMIUM_WAIT gets 2x base wait.
	dPrem := ct.RecordFlood(2, 4, 10*time.Second, FloodPremiumWait)
	if dPrem != 22500*time.Millisecond {
		t.Fatalf("unexpected FLOOD_PREMIUM_WAIT duration: got %v want 22.5s", dPrem)
	}
	if cooling, rem, kind := ct.IsCoolingDown(2, 4); !cooling || kind != FloodPremiumWait || rem != dPrem {
		t.Fatalf("unexpected premium cooldown state: cooling=%v rem=%v kind=%v", cooling, rem, kind)
	}

	// Advance past standard cooldown expiry.
	now = now.Add(12 * time.Second)
	if cooling, _, _ := ct.IsCoolingDown(1, 5); cooling {
		t.Fatalf("expected (bot=1, dc=5) cooldown to have expired")
	}
	if cooling, _, _ := ct.IsCoolingDown(2, 4); !cooling {
		t.Fatalf("expected (bot=2, dc=4) premium cooldown to still be active")
	}
}
