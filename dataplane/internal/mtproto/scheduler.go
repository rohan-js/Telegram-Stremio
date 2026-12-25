package mtproto

import (
	"context"
	"math"
	"math/rand"
	"sync"
	"time"
)

// DefaultFWMark is the Linux SO_MARK value routed via the kernel wg-warp table.
const DefaultFWMark = 0x5741

const (
	// DefaultErrorTau is the exponential decay time constant for bot error penalties.
	DefaultErrorTau = 60 * time.Second

	// MinHedgeDelay and MaxHedgeDelay clamp AdaptiveHedgeDelay.
	MinHedgeDelay = 300 * time.Millisecond
	MaxHedgeDelay = 2200 * time.Millisecond

	// HedgeWindow is the rolling window over which the hedge budget is enforced.
	HedgeWindow = 60 * time.Second

	// MaxHedgeRatio caps hedged fetches at 5% of total RPCs inside HedgeWindow.
	MaxHedgeRatio = 0.05

	// HedgeExemptChunks exempts the first 2 chunks of a stream from the budget cap.
	HedgeExemptChunks = 2

	// HeadroomTripThreshold suppresses hedging when available headroom drops below 0.25.
	HeadroomTripThreshold = 0.25

	// HeadroomRecoverThreshold re-enables hedging only after headroom rises above 0.40.
	HeadroomRecoverThreshold = 0.40
)

// ChunkRequest describes a single MTProto file chunk fetch.
type ChunkRequest struct {
	BotIdx   int
	DC       int
	Location any // adapter-specific MTProto InputFileLocation
	Offset   int64
	Limit    int
}

// ChunkFetcher abstracts MTProto chunk retrieval so the scheduler and tests
// stay decoupled from gotd/td internals.
type ChunkFetcher interface {
	FetchChunk(ctx context.Context, req ChunkRequest) ([]byte, error)
}

// FloodKind distinguishes standard FLOOD_WAIT from FLOOD_PREMIUM_WAIT.
type FloodKind int

const (
	FloodWait FloodKind = iota
	FloodPremiumWait
)

func (k FloodKind) String() string {
	switch k {
	case FloodPremiumWait:
		return "flood_premium_wait"
	default:
		return "flood_wait"
	}
}

// BotStats captures live per-bot telemetry fed into ScoreBot.
type BotStats struct {
	BotIdx        int
	Lane          string
	MediaOnly     bool
	EWMAMbps      float64
	EWMATTFB      time.Duration
	Inflight      int
	Window        int
	ErrorPenalty  float64   // accumulated error weight (e.g. +1.0 per transient failure)
	LastErrorTime time.Time // zero means no recent error
	Now           time.Time // optional clock override for deterministic scoring; falls back to time.Now()
}

// Weights configures the cross-lane adaptive scoring function ScoreBot.
type Weights struct {
	Throughput  float64       // w1: weight on EWMA Mbps
	TTFB        float64       // w2: penalty weight on DC-normalized TTFB
	Saturation  float64       // w3: penalty weight on AIMD saturation I/W
	LaneBonus   float64       // w4: bonus for choosing a different lane than prevLane
	MediaOnly   float64       // w5: bonus for dedicated media_only bots
	ErrorWeight float64       // w6: penalty weight on exponentially decaying error score
	ErrorTau    time.Duration // decay constant (default 60s)
}

// DefaultWeights returns the tuned production defaults for cross-lane scheduling.
func DefaultWeights() Weights {
	return Weights{
		Throughput:  1.0,
		TTFB:        0.50,
		Saturation:  0.80,
		LaneBonus:   0.25, // w4
		MediaOnly:   0.60, // w5
		ErrorWeight: 1.0,
		ErrorTau:    DefaultErrorTau,
	}
}

// DCBaselineTTFB returns the geographic baseline TTFB for a Telegram DC.
// DC5 (Singapore) baseline is 50ms; DC4 (Amsterdam) baseline is 150ms.
func DCBaselineTTFB(dc int) time.Duration {
	switch dc {
	case 5:
		return 50 * time.Millisecond
	case 4:
		return 150 * time.Millisecond
	default:
		return 100 * time.Millisecond
	}
}

// ScoreBot computes the cross-lane adaptive score for candidate bot b serving dc.
// Higher scores are preferred.
//
// Formula:
//
//	score = w1 * ewmaMbps
//	      - w2 * (ewmaTTFB / dcBaselineTTFB(dc))
//	      - w3 * (inflight / max(window, 1))
//	      + w4 * laneDiversityBonus(b.Lane, prevLane)
//	      + w5 * mediaOnlyBonus(b.MediaOnly)
//	      - w6 * errorPenalty * exp(-dt / tau)
func ScoreBot(b BotStats, dc int, prevLane string, weights Weights) float64 {
	tau := weights.ErrorTau
	if tau <= 0 {
		tau = DefaultErrorTau
	}

	baseline := DCBaselineTTFB(dc)
	var ttfbNorm float64
	if b.EWMATTFB > 0 && baseline > 0 {
		ttfbNorm = float64(b.EWMATTFB) / float64(baseline)
	}

	window := b.Window
	if window <= 0 {
		window = 1
	}
	saturation := float64(b.Inflight) / float64(window)
	if saturation < 0 {
		saturation = 0
	}

	var laneBonus float64
	if prevLane != "" && b.Lane != "" && b.Lane != prevLane {
		laneBonus = weights.LaneBonus
	}

	var mediaBonus float64
	if b.MediaOnly {
		mediaBonus = weights.MediaOnly
	}

	var errPenalty float64
	if b.ErrorPenalty > 0 && !b.LastErrorTime.IsZero() {
		now := b.Now
		if now.IsZero() {
			now = time.Now()
		}
		age := now.Sub(b.LastErrorTime)
		if age < 0 {
			age = 0
		}
		errPenalty = b.ErrorPenalty * math.Exp(-age.Seconds()/tau.Seconds())
	}

	return weights.Throughput*b.EWMAMbps -
		weights.TTFB*ttfbNorm -
		weights.Saturation*saturation +
		laneBonus +
		mediaBonus -
		weights.ErrorWeight*errPenalty
}

// AdaptiveHedgeDelay computes the speculative hedge timer delay from EWMA and
// p90 TTFB, clamped to [300ms, 2200ms].
func AdaptiveHedgeDelay(ewmaTTFB, p90TTFB time.Duration) time.Duration {
	delay := p90TTFB
	if delay <= 0 {
		// Fallback when p90 has not warmed up yet.
		delay = time.Duration(float64(ewmaTTFB) * 1.5)
	} else if ewmaTTFB > 0 {
		// Blend p90 tail with 1.25x EWMA so transient spikes don't overshoot.
		candidate := time.Duration(float64(ewmaTTFB) * 1.25)
		if candidate > delay {
			delay = candidate
		}
	}
	if delay < MinHedgeDelay {
		return MinHedgeDelay
	}
	if delay > MaxHedgeDelay {
		return MaxHedgeDelay
	}
	return delay
}

// HedgeBudget enforces:
//  1. A rolling 60s cap keeping hedged fetches <= 5% of total RPCs.
//  2. Exemption for the first 2 chunks of a stream (chunkIdx < 2).
//  3. A headroom circuit-breaker: suppresses hedging when headroom < 0.25
//     and stays suppressed until headroom > 0.40.
type HedgeBudget struct {
	mu            sync.Mutex
	window        time.Duration
	maxRatio      float64
	exemptChunks  int
	tripThresh    float64
	recoverThresh float64
	tripped       bool
	rpcTimes      []time.Time
	hedgeTimes    []time.Time
	nowFn         func() time.Time
}

// NewHedgeBudget creates a HedgeBudget with production defaults.
func NewHedgeBudget() *HedgeBudget {
	return &HedgeBudget{
		window:        HedgeWindow,
		maxRatio:      MaxHedgeRatio,
		exemptChunks:  HedgeExemptChunks,
		tripThresh:    HeadroomTripThreshold,
		recoverThresh: HeadroomRecoverThreshold,
		nowFn:         time.Now,
	}
}

// SetClock overrides the clock function (intended for unit tests).
func (h *HedgeBudget) SetClock(fn func() time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if fn != nil {
		h.nowFn = fn
	}
}

// UpdateHeadroom feeds the latest capacity headroom in [0, 1] into the
// hysteresis circuit-breaker and reports whether the breaker is currently tripped.
func (h *HedgeBudget) UpdateHeadroom(headroom float64) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.updateHeadroomLocked(headroom)
	return h.tripped
}

func (h *HedgeBudget) updateHeadroomLocked(headroom float64) {
	if !h.tripped && headroom < h.tripThresh {
		h.tripped = true
	} else if h.tripped && headroom > h.recoverThresh {
		h.tripped = false
	}
}

// RecordRPC records a primary (non-hedged) MTProto RPC attempt.
func (h *HedgeBudget) RecordRPC() {
	h.mu.Lock()
	defer h.mu.Unlock()
	now := h.nowFn()
	h.pruneLocked(now)
	h.rpcTimes = append(h.rpcTimes, now)
}

// AllowHedge decides whether a hedged fetch may be issued for chunkIdx at the
// given headroom. When allowed, it reserves a hedge token in the rolling window
// (even for exempt chunks, so they do not silently bypass overall pressure stats
// if callers want visibility; set recordExempt=false behavior by only counting
// non-exempt against the ratio check).
func (h *HedgeBudget) AllowHedge(chunkIdx int, headroom float64) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	now := h.nowFn()
	h.pruneLocked(now)
	h.updateHeadroomLocked(headroom)

	if h.tripped {
		return false
	}

	if chunkIdx >= 0 && chunkIdx < h.exemptChunks {
		h.hedgeTimes = append(h.hedgeTimes, now)
		return true
	}

	totalRPCs := len(h.rpcTimes)
	if totalRPCs == 0 {
		return false
	}

	// Enforce (hedges + 1) <= floor(maxRatio * totalRPCs)
	nextHedges := len(h.hedgeTimes) + 1
	allowed := int(math.Floor(h.maxRatio * float64(totalRPCs)))
	if nextHedges > allowed {
		return false
	}

	h.hedgeTimes = append(h.hedgeTimes, now)
	return true
}

// Stats returns the current rolling RPC count, hedge count, and breaker state.
func (h *HedgeBudget) Stats() (rpcs int, hedges int, tripped bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.pruneLocked(h.nowFn())
	return len(h.rpcTimes), len(h.hedgeTimes), h.tripped
}

func (h *HedgeBudget) pruneLocked(now time.Time) {
	cutoff := now.Add(-h.window)
	h.rpcTimes = pruneBefore(h.rpcTimes, cutoff)
	h.hedgeTimes = pruneBefore(h.hedgeTimes, cutoff)
}

func pruneBefore(ts []time.Time, cutoff time.Time) []time.Time {
	i := 0
	for i < len(ts) && ts[i].Before(cutoff) {
		i++
	}
	if i == 0 {
		return ts
	}
	// Copy forward to avoid retaining stale backing-array references indefinitely.
	rem := copy(ts, ts[i:])
	return ts[:rem]
}

// BotDCKey uniquely scopes a cooldown entry to a specific (bot, DC) pair.
type BotDCKey struct {
	BotIdx int
	DC     int
}

type cooldownEntry struct {
	until   time.Time
	kind    FloodKind
	strikes int
}

// CooldownTracker tracks per-(botIdx, dcID) flood cooldowns with separate
// FLOOD_WAIT vs FLOOD_PREMIUM_WAIT handling and exponential jitter backoff.
type CooldownTracker struct {
	mu      sync.Mutex
	entries map[BotDCKey]cooldownEntry
	maxWait time.Duration
	nowFn   func() time.Time
	randFn  func() float64 // returns [0, 1)
}

// NewCooldownTracker creates a CooldownTracker with sensible safety caps.
func NewCooldownTracker() *CooldownTracker {
	return &CooldownTracker{
		entries: make(map[BotDCKey]cooldownEntry),
		maxWait: 15 * time.Minute,
		nowFn:   time.Now,
		randFn:  rand.Float64,
	}
}

// SetClock overrides the clock function (intended for unit tests).
func (c *CooldownTracker) SetClock(fn func() time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if fn != nil {
		c.nowFn = fn
	}
}

// SetRand overrides the [0, 1) random generator (intended for unit tests).
func (c *CooldownTracker) SetRand(fn func() float64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if fn != nil {
		c.randFn = fn
	}
}

// RecordFlood records a FLOOD_WAIT or FLOOD_PREMIUM_WAIT for (botIdx, dcID)
// and returns the actual jittered cooldown duration applied.
//
// FLOOD_PREMIUM_WAIT uses a stricter base multiplier (2x) and steeper strike
// backoff than regular FLOOD_WAIT because Telegram throttles non-premium
// accounts harder on consecutive hits.
func (c *CooldownTracker) RecordFlood(botIdx, dcID int, wait time.Duration, kind FloodKind) time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := c.nowFn()
	key := BotDCKey{BotIdx: botIdx, DC: dcID}
	entry := c.entries[key]

	if entry.until.After(now) {
		entry.strikes++
	} else {
		entry.strikes = 1
	}
	entry.kind = kind

	if wait <= 0 {
		wait = time.Second
	}

	// Exponential strike backoff capped to keep waits bounded.
	expShift := entry.strikes - 1
	if expShift > 4 {
		expShift = 4
	}
	backoff := wait * time.Duration(1<<expShift)
	if kind == FloodPremiumWait {
		backoff *= 2
	}

	// Multiplicative jitter in [1.0, 1.25] + small additive floor up to 1s.
	r := c.randFn()
	if r < 0 {
		r = 0
	}
	if r > 1 {
		r = 1
	}
	jitter := time.Duration(float64(backoff) * 0.25 * r)
	total := backoff + jitter
	if total > c.maxWait {
		total = c.maxWait
	}

	entry.until = now.Add(total)
	c.entries[key] = entry
	return total
}

// IsCoolingDown reports whether (botIdx, dcID) is currently in cooldown,
// returning the remaining duration and flood kind.
func (c *CooldownTracker) IsCoolingDown(botIdx, dcID int) (bool, time.Duration, FloodKind) {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := c.nowFn()
	key := BotDCKey{BotIdx: botIdx, DC: dcID}
	entry, ok := c.entries[key]
	if !ok {
		return false, 0, FloodWait
	}
	if !entry.until.After(now) {
		delete(c.entries, key)
		return false, 0, FloodWait
	}
	return true, entry.until.Sub(now), entry.kind
}

// Clear removes any active cooldown for (botIdx, dcID).
func (c *CooldownTracker) Clear(botIdx, dcID int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.entries, BotDCKey{BotIdx: botIdx, DC: dcID})
}

// SelectBest picks the highest-scoring non-cooling-down bot from candidates.
// Returns the chosen BotStats and true, or zero value and false if all are cooling down.
func SelectBest(candidates []BotStats, dc int, prevLane string, weights Weights, cooldowns *CooldownTracker) (BotStats, bool) {
	var best BotStats
	var bestScore float64
	found := false

	for _, c := range candidates {
		if cooldowns != nil {
			if cooling, _, _ := cooldowns.IsCoolingDown(c.BotIdx, dc); cooling {
				continue
			}
		}
		s := ScoreBot(c, dc, prevLane, weights)
		if !found || s > bestScore {
			best = c
			bestScore = s
			found = true
		}
	}
	return best, found
}
