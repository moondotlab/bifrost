package governance

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/maximhq/bifrost/framework/configstore"
	configstoreTables "github.com/maximhq/bifrost/framework/configstore/tables"
	"gorm.io/gorm"
)

const (
	// budgetDeltaEpsilon suppresses zero-noise floating-point deltas so idle
	// nodes never emit UPDATE statements for unchanged budgets.
	budgetDeltaEpsilon = 1e-12

	// pullLookbackOverlap absorbs transactions whose updated_at was stamped
	// slightly before commit relative to the pull watermark.
	pullLookbackOverlap = 2 * time.Second

	// vkMissNegTTL bounds how long a missing virtual key lookup is cached as absent.
	vkMissNegTTL = 5 * time.Second

	// vkMissNegMaxEntries caps negative-cache memory under random invalid-key traffic.
	vkMissNegMaxEntries = 4096

	// vkMissLookupTimeout bounds on-demand DB lookups triggered by an inference miss.
	vkMissLookupTimeout = 3 * time.Second
)

// budgetDirtyBoundary tracks a local boundary advance that still needs to be
// persisted to the database.
type budgetDirtyBoundary struct {
	resetUsage bool
	lastReset  time.Time
}

// budgetDeltaRow is one budget's pending positive usage delta for an atomic
// DB accumulation flush.
type budgetDeltaRow struct {
	ID        string
	Delta     float64
	SnapUsage float64
	LastReset time.Time
	ResetGen  int64
	Gen       uint64
}

// budgetDBSnapshot holds the counter and override columns read back from the DB
// during atomic flush RETURNING clauses or incremental baseline pulls.
type budgetDBSnapshot struct {
	ID                      string
	CurrentUsage            float64
	LastReset               time.Time
	ResetGen                int64
	OverrideAmount          float64
	OverrideMode            configstoreTables.BudgetOverrideMode
	OverrideCyclesRemaining int
	OverrideCyclesTotal     int
	OverrideAnchorReset     *time.Time
}

// rateLimitDeltaRow is one rate limit's pending positive token/request deltas.
type rateLimitDeltaRow struct {
	ID               string
	TokenDelta       int64
	SnapTokens       int64
	TokenLastReset   time.Time
	RequestDelta     int64
	SnapRequests     int64
	RequestLastReset time.Time
	Gen              uint64
}

// rateLimitDBSnapshot holds the counter columns returned by DB flush/pull.
type rateLimitDBSnapshot struct {
	ID                  string
	TokenCurrentUsage   int64
	TokenLastReset      time.Time
	RequestCurrentUsage int64
	RequestLastReset    time.Time
}

// vkMissCall coordinates concurrent DB lookups for the same missing VK key or ID.
type vkMissCall struct {
	done  chan struct{}
	vk    *configstoreTables.TableVirtualKey
	found bool
}

// truncMicro normalizes timestamps to PostgreSQL timestamptz precision.
func truncMicro(t time.Time) time.Time {
	return t.UTC().Truncate(time.Microsecond)
}

// sameBoundary compares two reset boundaries tolerant of SQLite millisecond vs
// PostgreSQL microsecond serialization precision.
func sameBoundary(a, b time.Time) bool {
	d := a.Sub(b)
	if d < 0 {
		d = -d
	}
	return d < time.Millisecond
}

// markDirtyBudgetBoundaryLocked records a local budget boundary advance that must
// be persisted before delta flushes. Caller must hold LastDBUsagesBudgetsMu for writing.
func (gs *LocalGovernanceStore) markDirtyBudgetBoundaryLocked(budgetID string, resetUsage bool, lastReset time.Time) {
	if gs.dirtyBudgetBoundaries == nil {
		gs.dirtyBudgetBoundaries = make(map[string]budgetDirtyBoundary)
	}
	prev, exists := gs.dirtyBudgetBoundaries[budgetID]
	if exists && prev.lastReset.After(lastReset) {
		return
	}
	if exists && sameBoundary(prev.lastReset, lastReset) && prev.resetUsage {
		resetUsage = true
	}
	gs.dirtyBudgetBoundaries[budgetID] = budgetDirtyBoundary{
		resetUsage: resetUsage,
		lastReset:  truncMicro(lastReset),
	}
}

// clearDirtyBudgetBoundaries removes persisted budget boundary markers whose
// local boundary has not moved beyond what was written.
func (gs *LocalGovernanceStore) clearDirtyBudgetBoundaries(rows []budgetDumpRow) {
	if len(rows) == 0 {
		return
	}
	gs.LastDBUsagesBudgetsMu.Lock()
	defer gs.LastDBUsagesBudgetsMu.Unlock()
	if len(gs.dirtyBudgetBoundaries) == 0 {
		return
	}
	for _, row := range rows {
		dirty, exists := gs.dirtyBudgetBoundaries[row.ID]
		if !exists {
			continue
		}
		if !dirty.lastReset.After(truncMicro(row.LastReset)) {
			delete(gs.dirtyBudgetBoundaries, row.ID)
		}
	}
}

// markDirtyRateLimitBoundaryLocked records a local rate-limit boundary advance
// for one counter dimension. Caller must hold LastDBUsagesRateLimitsTokensMu for
// writing (and RequestsMu before TokensMu when holding both).
func (gs *LocalGovernanceStore) markDirtyRateLimitTokenBoundaryLocked(rateLimitID string, resetUsage bool) {
	if gs.dirtyRateLimitTokenBoundaries == nil {
		gs.dirtyRateLimitTokenBoundaries = make(map[string]bool)
	}
	if resetUsage || !gs.dirtyRateLimitTokenBoundaries[rateLimitID] {
		gs.dirtyRateLimitTokenBoundaries[rateLimitID] = resetUsage
	}
}

// markDirtyRateLimitRequestBoundaryLocked records a local request-window boundary
// advance. Caller must hold LastDBUsagesRateLimitsRequestsMu for writing.
func (gs *LocalGovernanceStore) markDirtyRateLimitRequestBoundaryLocked(rateLimitID string, resetUsage bool) {
	if gs.dirtyRateLimitRequestBoundaries == nil {
		gs.dirtyRateLimitRequestBoundaries = make(map[string]bool)
	}
	if resetUsage || !gs.dirtyRateLimitRequestBoundaries[rateLimitID] {
		gs.dirtyRateLimitRequestBoundaries[rateLimitID] = resetUsage
	}
}

// clearDirtyRateLimitBoundaries removes persisted dirty boundary markers for
// rate-limit dimensions written by ResetExpiredRateLimits.
func (gs *LocalGovernanceStore) clearDirtyRateLimitBoundaries(tokenRows, requestRows []rateLimitBoundaryRow) {
	if len(tokenRows) == 0 && len(requestRows) == 0 {
		return
	}
	gs.LastDBUsagesRateLimitsRequestsMu.Lock()
	gs.LastDBUsagesRateLimitsTokensMu.Lock()
	defer gs.LastDBUsagesRateLimitsTokensMu.Unlock()
	defer gs.LastDBUsagesRateLimitsRequestsMu.Unlock()
	for _, row := range tokenRows {
		rl := gs.LoadRateLimit(context.Background(), row.ID)
		if rl == nil || !rl.TokenLastReset.After(row.Boundary) {
			delete(gs.dirtyRateLimitTokenBoundaries, row.ID)
		}
	}
	for _, row := range requestRows {
		rl := gs.LoadRateLimit(context.Background(), row.ID)
		if rl == nil || !rl.RequestLastReset.After(row.Boundary) {
			delete(gs.dirtyRateLimitRequestBoundaries, row.ID)
		}
	}
}

// resetBudgetUsageAndBumpGenLocked zeroes a budget's usage and advances its
// persisted ResetGen mirror. Caller must hold LastDBUsagesBudgetsMu for writing.
func (gs *LocalGovernanceStore) resetBudgetUsageAndBumpGenLocked(budgetID string) (*configstoreTables.TableBudget, bool) {
	for {
		raw, exists := gs.budgets.Load(budgetID)
		if !exists || raw == nil {
			return nil, false
		}
		old, ok := raw.(*configstoreTables.TableBudget)
		if !ok || old == nil {
			return nil, false
		}
		clone := *old
		clone.CurrentUsage = 0
		clone.ResetGen++
		clone.RefreshOverrideCyclesRemaining()
		if gs.budgets.CompareAndSwap(budgetID, raw, &clone) {
			return &clone, true
		}
	}
}

// dbNow returns the database's current UTC timestamp on PostgreSQL (avoiding
// node clock skew against updated_at) and local UTC time on SQLite.
func dbNow(ctx context.Context, db *gorm.DB) time.Time {
	if db.Dialector.Name() == "postgres" {
		var now time.Time
		if err := db.WithContext(ctx).Raw("SELECT NOW()").Scan(&now).Error; err == nil && !now.IsZero() {
			return now.UTC()
		}
	}
	return time.Now().UTC()
}

// setPullWatermarks records the initial pull watermarks after cold DB load.
func (gs *LocalGovernanceStore) setPullWatermarks(ctx context.Context) {
	if gs.configStore == nil {
		return
	}
	now := time.Now().UTC()
	if db := gs.configStore.DB(); db != nil {
		now = dbNow(ctx, db)
	}
	gs.lastBudgetPullMu.Lock()
	gs.lastBudgetPullAt = now
	gs.lastBudgetPullMu.Unlock()
	gs.lastRateLimitPullMu.Lock()
	gs.lastRateLimitPullAt = now
	gs.lastRateLimitPullMu.Unlock()
}

// keepUnresetDeltaRows drops rows whose budget was reset locally after the snapshot.
func (gs *LocalGovernanceStore) keepUnresetDeltaRows(batch []budgetDeltaRow, gens map[string]uint64) []budgetDeltaRow {
	gs.LastDBUsagesBudgetsMu.RLock()
	defer gs.LastDBUsagesBudgetsMu.RUnlock()
	stale := 0
	for _, row := range batch {
		if gs.budgetResetGens[row.ID] != gens[row.ID] {
			stale++
		}
	}
	if stale == 0 {
		return batch
	}
	kept := make([]budgetDeltaRow, 0, len(batch)-stale)
	for _, row := range batch {
		if gs.budgetResetGens[row.ID] == gens[row.ID] {
			kept = append(kept, row)
		}
	}
	return kept
}

// keepUnresetRateLimitDeltaRows drops rows whose rate limit was reset locally after the snapshot.
func (gs *LocalGovernanceStore) keepUnresetRateLimitDeltaRows(batch []rateLimitDeltaRow, gens map[string]uint64) []rateLimitDeltaRow {
	gs.LastDBUsagesRateLimitsTokensMu.RLock()
	defer gs.LastDBUsagesRateLimitsTokensMu.RUnlock()
	stale := 0
	for _, row := range batch {
		if gs.rateLimitResetGens[row.ID] != gens[row.ID] {
			stale++
		}
	}
	if stale == 0 {
		return batch
	}
	kept := make([]rateLimitDeltaRow, 0, len(batch)-stale)
	for _, row := range batch {
		if gs.rateLimitResetGens[row.ID] == gens[row.ID] {
			kept = append(kept, row)
		}
	}
	return kept
}

// advanceBudgetBoundariesOnly advances last_reset and override fields without
// touching current_usage (used when calendar adoption moves a boundary forward).
func (gs *LocalGovernanceStore) advanceBudgetBoundariesOnly(ctx context.Context, tx *gorm.DB, batch []budgetDumpRow) error {
	if len(batch) == 0 {
		return nil
	}
	if !supportsBatchedDump(tx) {
		now := time.Now().UTC()
		for _, row := range batch {
			if err := tx.WithContext(ctx).
				Session(&gorm.Session{SkipHooks: true}).
				Model(&configstoreTables.TableBudget{}).
				Where("id = ? AND julianday(last_reset) < julianday(?)", row.ID, row.LastReset).
				Updates(map[string]interface{}{
					"last_reset":                row.LastReset,
					"override_amount":           row.OverrideAmount,
					"override_mode":             row.OverrideMode,
					"override_cycles_remaining": row.OverrideCyclesRemaining,
					"override_cycles_total":     row.OverrideCyclesTotal,
					"override_anchor_reset":     row.OverrideAnchorReset,
					"updated_at":                now,
				}).Error; err != nil {
				return fmt.Errorf("failed to advance budget boundary %s: %w", row.ID, err)
			}
		}
		return nil
	}
	table := configstoreTables.TableBudget{}.TableName()
	var sb strings.Builder
	args := make([]any, 0, len(batch)*7)
	sb.WriteString("UPDATE " + table + " AS t SET " +
		"last_reset = v.lr, " +
		"override_amount = v.oa, override_mode = v.om, override_cycles_remaining = v.ocr, " +
		"override_cycles_total = v.oct, override_anchor_reset = v.oar, " +
		"updated_at = NOW() FROM (VALUES ")
	for i, row := range batch {
		if i > 0 {
			sb.WriteString(",")
		}
		sb.WriteString("(?::varchar,?::double precision,?::varchar,?::integer,?::integer,?::timestamptz,?::timestamptz)")
		args = append(args, row.ID, row.OverrideAmount, string(row.OverrideMode),
			row.OverrideCyclesRemaining, row.OverrideCyclesTotal, row.OverrideAnchorReset, row.LastReset)
	}
	sb.WriteString(") AS v(id, oa, om, ocr, oct, oar, lr) WHERE t.id = v.id AND t.last_reset < v.lr")
	return tx.WithContext(ctx).Exec(sb.String(), args...).Error
}

// advanceRateLimitBoundariesOnly advances one rate-limit boundary column without
// clearing usage (used for calendar adoption).
func (gs *LocalGovernanceStore) advanceRateLimitBoundariesOnly(ctx context.Context, tx *gorm.DB, boundaryColumn string, batch []rateLimitBoundaryRow) error {
	if len(batch) == 0 {
		return nil
	}
	if !supportsBatchedDump(tx) {
		now := time.Now().UTC()
		for _, row := range batch {
			if err := tx.WithContext(ctx).
				Session(&gorm.Session{SkipHooks: true}).
				Model(&configstoreTables.TableRateLimit{}).
				Where("id = ? AND julianday("+boundaryColumn+") < julianday(?)", row.ID, row.Boundary).
				Updates(map[string]interface{}{
					boundaryColumn: row.Boundary,
					"updated_at":   now,
				}).Error; err != nil {
				return fmt.Errorf("failed to advance rate limit %s %s: %w", row.ID, boundaryColumn, err)
			}
		}
		return nil
	}
	var sb strings.Builder
	args := make([]any, 0, len(batch)*2)
	sb.WriteString("UPDATE " + configstoreTables.TableRateLimit{}.TableName() + " AS t SET " +
		boundaryColumn + " = v.b, updated_at = NOW() FROM (VALUES ")
	for i, row := range batch {
		if i > 0 {
			sb.WriteString(",")
		}
		sb.WriteString("(?::varchar,?::timestamptz)")
		args = append(args, row.ID, row.Boundary)
	}
	sb.WriteString(") AS v(id, b) WHERE t.id = v.id AND t." + boundaryColumn + " < v.b")
	return tx.WithContext(ctx).Exec(sb.String(), args...).Error
}

// flushBudgetDeltaBatch atomically adds positive local deltas in DB and returns
// the resulting authoritative DB rows for every matched budget.
func (gs *LocalGovernanceStore) flushBudgetDeltaBatch(ctx context.Context, tx *gorm.DB, batch []budgetDeltaRow) ([]budgetDBSnapshot, error) {
	if len(batch) == 0 {
		return nil, nil
	}
	if !supportsBatchedDump(tx) {
		now := time.Now().UTC()
		matched := make([]budgetDBSnapshot, 0, len(batch))
		for _, row := range batch {
			res := tx.WithContext(ctx).
				Session(&gorm.Session{SkipHooks: true}).
				Exec("UPDATE "+configstoreTables.TableBudget{}.TableName()+
					" SET current_usage = current_usage + ?, updated_at = ?"+
					" WHERE id = ? AND julianday(last_reset) = julianday(?) AND reset_gen = ?",
					row.Delta, now, row.ID, row.LastReset, row.ResetGen)
			if res.Error != nil {
				return nil, fmt.Errorf("failed to accumulate budget %s: %w", row.ID, res.Error)
			}
			if res.RowsAffected == 0 {
				continue
			}
			var got budgetDBSnapshot
			if err := tx.WithContext(ctx).
				Model(&configstoreTables.TableBudget{}).
				Select("id, current_usage, last_reset, reset_gen, override_amount, override_mode, override_cycles_remaining, override_cycles_total, override_anchor_reset").
				Where("id = ?", row.ID).
				Take(&got).Error; err != nil {
				return nil, fmt.Errorf("failed to read back budget %s: %w", row.ID, err)
			}
			matched = append(matched, got)
		}
		return matched, nil
	}

	table := configstoreTables.TableBudget{}.TableName()
	var sb strings.Builder
	args := make([]any, 0, len(batch)*4)
	sb.WriteString("UPDATE " + table + " AS t SET current_usage = t.current_usage + v.delta, updated_at = NOW() FROM (VALUES ")
	for i, row := range batch {
		if i > 0 {
			sb.WriteString(",")
		}
		sb.WriteString("(?::varchar,?::double precision,?::timestamptz,?::bigint)")
		args = append(args, row.ID, row.Delta, row.LastReset, row.ResetGen)
	}
	sb.WriteString(") AS v(id, delta, lr, rg) WHERE t.id = v.id AND t.last_reset = v.lr AND t.reset_gen = v.rg " +
		"RETURNING t.id, t.current_usage, t.last_reset, t.reset_gen, t.override_amount, t.override_mode, " +
		"t.override_cycles_remaining, t.override_cycles_total, t.override_anchor_reset")

	var matched []budgetDBSnapshot
	if err := tx.WithContext(ctx).Raw(sb.String(), args...).Scan(&matched).Error; err != nil {
		return nil, fmt.Errorf("failed to accumulate %d budgets: %w", len(batch), err)
	}
	return matched, nil
}

// syncBudgetsWithDB performs OSS multi-instance budget synchronization:
//  1. Persist dirty local boundary advances (strict last_reset < v.lr).
//  2. Atomically accumulate only positive local deltas (zero UPDATEs when idle).
//  3. Rebase flushed budgets preserving charges that arrived during the round trip.
//  4. Pull changed DB rows (plus any unmatched IDs) and merge remote updates/resets.
func (gs *LocalGovernanceStore) syncBudgetsWithDB(ctx context.Context) error {
	if gs.configStore == nil {
		return nil
	}

	// Snapshot under baseline read lock.
	gs.LastDBUsagesBudgetsMu.RLock()
	gens := make(map[string]uint64, len(gs.budgetResetGens))
	for k, v := range gs.budgetResetGens {
		gens[k] = v
	}
	var resetBoundaries, adoptBoundaries []budgetDumpRow
	boundaryGens := make(map[string]uint64, len(gs.dirtyBudgetBoundaries))
	var deltaRows []budgetDeltaRow
	gs.budgets.Range(func(key, value interface{}) bool {
		id, ok := key.(string)
		b, bOK := value.(*configstoreTables.TableBudget)
		if !ok || !bOK || b == nil {
			return true
		}
		if dirty, isDirty := gs.dirtyBudgetBoundaries[id]; isDirty {
			row := budgetDumpRow{
				ID:                      b.ID,
				CurrentUsage:            0,
				LastReset:               truncMicro(b.LastReset),
				OverrideAmount:          b.OverrideAmount,
				OverrideMode:            b.OverrideMode,
				OverrideCyclesRemaining: b.OverrideCyclesRemaining,
				OverrideCyclesTotal:     b.OverrideCyclesTotal,
				OverrideAnchorReset:     b.OverrideAnchorReset,
			}
			boundaryGens[id] = gens[id]
			if dirty.resetUsage {
				resetBoundaries = append(resetBoundaries, row)
			} else {
				adoptBoundaries = append(adoptBoundaries, row)
			}
		}
		lastDB := gs.LastDBUsagesBudgets[id]
		delta := b.CurrentUsage - lastDB
		if math.Abs(delta) < budgetDeltaEpsilon {
			delta = 0
		}
		if delta > 0 {
			deltaRows = append(deltaRows, budgetDeltaRow{
				ID:        b.ID,
				Delta:     delta,
				SnapUsage: b.CurrentUsage,
				LastReset: truncMicro(b.LastReset),
				ResetGen:  b.ResetGen,
				Gen:       gens[id],
			})
		}
		return true
	})
	gs.LastDBUsagesBudgetsMu.RUnlock()

	sort.Slice(resetBoundaries, func(i, j int) bool { return resetBoundaries[i].ID < resetBoundaries[j].ID })
	sort.Slice(adoptBoundaries, func(i, j int) bool { return adoptBoundaries[i].ID < adoptBoundaries[j].ID })
	sort.Slice(deltaRows, func(i, j int) bool { return deltaRows[i].ID < deltaRows[j].ID })

	// Phase A: persist dirty boundaries before flushing deltas.
	for start := 0; start < len(resetBoundaries); start += dumpBatchSize {
		end := min(start+dumpBatchSize, len(resetBoundaries))
		chunk := resetBoundaries[start:end]
		if err := gs.configStore.ExecuteTransaction(ctx, func(tx *gorm.DB) error {
			return gs.writeBudgetBatch(ctx, tx, chunk, "<")
		}); err != nil {
			if isDumpDeadlock(err) {
				gs.logger.Debug("Budget boundary reset chunk encountered deadlock - will retry next cycle")
				continue
			}
			return fmt.Errorf("failed to persist budget boundary resets: %w", err)
		}
		gs.clearDirtyBudgetBoundaries(chunk)
	}
	for start := 0; start < len(adoptBoundaries); start += dumpBatchSize {
		end := min(start+dumpBatchSize, len(adoptBoundaries))
		chunk := adoptBoundaries[start:end]
		if err := gs.configStore.ExecuteTransaction(ctx, func(tx *gorm.DB) error {
			return gs.advanceBudgetBoundariesOnly(ctx, tx, chunk)
		}); err != nil {
			if isDumpDeadlock(err) {
				gs.logger.Debug("Budget boundary adopt chunk encountered deadlock - will retry next cycle")
				continue
			}
			return fmt.Errorf("failed to advance budget boundaries: %w", err)
		}
		gs.clearDirtyBudgetBoundaries(chunk)
	}

	// Phase B: flush positive deltas atomically; idle nodes issue zero UPDATEs.
	flushedIDs := make(map[string]struct{}, len(deltaRows))
	unmatchedSet := make(map[string]struct{})
	for start := 0; start < len(deltaRows); start += dumpBatchSize {
		end := min(start+dumpBatchSize, len(deltaRows))
		chunk := gs.keepUnresetDeltaRows(deltaRows[start:end], gens)
		if len(chunk) == 0 {
			continue
		}
		var matched []budgetDBSnapshot
		if err := gs.configStore.ExecuteTransaction(ctx, func(tx *gorm.DB) error {
			var txErr error
			matched, txErr = gs.flushBudgetDeltaBatch(ctx, tx, chunk)
			return txErr
		}); err != nil {
			if isDumpDeadlock(err) {
				gs.logger.Debug("Budget delta chunk encountered deadlock - will retry next cycle")
				continue
			}
			return fmt.Errorf("failed to flush budget deltas to database: %w", err)
		}
		snapByID := make(map[string]budgetDeltaRow, len(chunk))
		for _, row := range chunk {
			snapByID[row.ID] = row
		}
		matchedByID := make(map[string]budgetDBSnapshot, len(matched))
		for _, m := range matched {
			matchedByID[m.ID] = m
		}

		gs.LastDBUsagesBudgetsMu.Lock()
		for _, snap := range chunk {
			m, ok := matchedByID[snap.ID]
			if !ok {
				unmatchedSet[snap.ID] = struct{}{}
				continue
			}
			flushedIDs[snap.ID] = struct{}{}
			if gs.budgetResetGens[snap.ID] != snap.Gen {
				continue
			}
			for {
				raw, exists := gs.budgets.Load(snap.ID)
				if !exists || raw == nil {
					break
				}
				old, ok := raw.(*configstoreTables.TableBudget)
				if !ok || old == nil {
					break
				}
				if !sameBoundary(old.LastReset, snap.LastReset) || old.ResetGen != snap.ResetGen {
					break
				}
				postSnapLocal := max(0.0, old.CurrentUsage-snap.SnapUsage)
				clone := *old
				clone.CurrentUsage = max(0.0, m.CurrentUsage+postSnapLocal)
				if gs.budgets.CompareAndSwap(snap.ID, raw, &clone) {
					gs.LastDBUsagesBudgets[snap.ID] = m.CurrentUsage
					break
				}
			}
		}
		gs.LastDBUsagesBudgetsMu.Unlock()
	}

	// Phase C: pull remote updates (and any unmatched rows from Phase B).
	unmatchedIDs := make([]string, 0, len(unmatchedSet))
	for id := range unmatchedSet {
		unmatchedIDs = append(unmatchedIDs, id)
	}
	return gs.pullBudgetsFromDB(ctx, flushedIDs, unmatchedIDs)
}

// pullBudgetsFromDB reads budgets updated since the last pull watermark (plus any
// explicit IDs) and merges remote spend/resets into local memory without dropping
// concurrent local charges.
func (gs *LocalGovernanceStore) pullBudgetsFromDB(ctx context.Context, flushedIDs map[string]struct{}, extraIDs []string) error {
	if gs.configStore == nil {
		return nil
	}
	db := gs.configStore.DB()
	if db == nil {
		return nil
	}

	gs.lastBudgetPullMu.Lock()
	lastPull := gs.lastBudgetPullAt
	gs.lastBudgetPullMu.Unlock()

	nextWatermark := dbNow(ctx, db)
	q := db.WithContext(ctx).
		Model(&configstoreTables.TableBudget{}).
		Select("id, current_usage, last_reset, reset_gen, override_amount, override_mode, override_cycles_remaining, override_cycles_total, override_anchor_reset")

	if !lastPull.IsZero() {
		cutoff := lastPull.Add(-pullLookbackOverlap)
		if len(extraIDs) > 0 {
			q = q.Where("updated_at >= ? OR id IN ?", cutoff, extraIDs)
		} else {
			q = q.Where("updated_at >= ?", cutoff)
		}
	} else if len(extraIDs) > 0 {
		// Initial pull fetches every row; extraIDs already included.
	}

	var rows []budgetDBSnapshot
	if err := q.Find(&rows).Error; err != nil {
		return fmt.Errorf("failed to pull budget baselines from database: %w", err)
	}
	gs.applyPulledBudgets(rows, flushedIDs)

	gs.lastBudgetPullMu.Lock()
	if nextWatermark.After(gs.lastBudgetPullAt) {
		gs.lastBudgetPullAt = nextWatermark
	}
	gs.lastBudgetPullMu.Unlock()
	return nil
}

// SyncBudgetsByID pulls the named budgets from DB immediately and applies remote
// resets or spend deltas (used by remote operator-reset notifications so they are
// idempotent even if the reset was already pulled).
func (gs *LocalGovernanceStore) SyncBudgetsByID(ctx context.Context, budgetIDs []string) error {
	if gs.configStore == nil || len(budgetIDs) == 0 {
		return nil
	}
	db := gs.configStore.DB()
	if db == nil {
		return nil
	}
	var rows []budgetDBSnapshot
	if err := db.WithContext(ctx).
		Model(&configstoreTables.TableBudget{}).
		Select("id, current_usage, last_reset, reset_gen, override_amount, override_mode, override_cycles_remaining, override_cycles_total, override_anchor_reset").
		Where("id IN ?", budgetIDs).
		Find(&rows).Error; err != nil {
		return fmt.Errorf("failed to sync budgets by ID: %w", err)
	}
	gs.applyPulledBudgets(rows, nil)
	return nil
}

// applyPulledBudgets merges authoritative DB budget snapshots into local memory.
func (gs *LocalGovernanceStore) applyPulledBudgets(rows []budgetDBSnapshot, flushedIDs map[string]struct{}) {
	if len(rows) == 0 {
		return
	}
	gs.LastDBUsagesBudgetsMu.Lock()
	defer gs.LastDBUsagesBudgetsMu.Unlock()
	for _, dbRow := range rows {
		dbLastReset := truncMicro(dbRow.LastReset)
		for {
			raw, exists := gs.budgets.Load(dbRow.ID)
			if !exists || raw == nil {
				break
			}
			old, ok := raw.(*configstoreTables.TableBudget)
			if !ok || old == nil {
				break
			}
			localLastReset := truncMicro(old.LastReset)
			isRemoteReset := dbLastReset.After(localLastReset) && !sameBoundary(dbLastReset, localLastReset) || dbRow.ResetGen > old.ResetGen
			if isRemoteReset {
				clone := *old
				clone.CurrentUsage = dbRow.CurrentUsage
				if dbLastReset.After(localLastReset) && !sameBoundary(dbLastReset, localLastReset) {
					clone.LastReset = dbRow.LastReset
				}
				clone.ResetGen = max(old.ResetGen, dbRow.ResetGen)
				clone.OverrideAmount = dbRow.OverrideAmount
				clone.OverrideMode = dbRow.OverrideMode
				clone.OverrideCyclesTotal = dbRow.OverrideCyclesTotal
				clone.OverrideAnchorReset = dbRow.OverrideAnchorReset
				clone.RefreshOverrideCyclesRemaining()
				if gs.budgets.CompareAndSwap(dbRow.ID, raw, &clone) {
					gs.LastDBUsagesBudgets[dbRow.ID] = dbRow.CurrentUsage
					gs.markBudgetResetLocked(dbRow.ID)
					if dbLastReset.After(localLastReset) && !sameBoundary(dbLastReset, localLastReset) {
						delete(gs.dirtyBudgetBoundaries, dbRow.ID)
					}
					break
				}
				continue
			}
			if _, justFlushed := flushedIDs[dbRow.ID]; justFlushed {
				break
			}
			if sameBoundary(dbLastReset, localLastReset) && dbRow.ResetGen == old.ResetGen {
				lastDB := gs.LastDBUsagesBudgets[dbRow.ID]
				if math.Abs(dbRow.CurrentUsage-lastDB) >= budgetDeltaEpsilon {
					clone := *old
					clone.CurrentUsage = max(0.0, old.CurrentUsage+dbRow.CurrentUsage-lastDB)
					if gs.budgets.CompareAndSwap(dbRow.ID, raw, &clone) {
						gs.LastDBUsagesBudgets[dbRow.ID] = dbRow.CurrentUsage
						break
					}
					continue
				}
			}
			break
		}
	}
}

// flushRateLimitDeltaBatch atomically adds positive local token/request deltas
// per dimension and returns the resulting authoritative DB rows.
func (gs *LocalGovernanceStore) flushRateLimitDeltaBatch(ctx context.Context, tx *gorm.DB, batch []rateLimitDeltaRow) ([]rateLimitDBSnapshot, error) {
	if len(batch) == 0 {
		return nil, nil
	}
	if !supportsBatchedDump(tx) {
		now := time.Now().UTC()
		matched := make([]rateLimitDBSnapshot, 0, len(batch))
		for _, row := range batch {
			res := tx.WithContext(ctx).
				Session(&gorm.Session{SkipHooks: true}).
				Exec("UPDATE "+configstoreTables.TableRateLimit{}.TableName()+
					" SET token_current_usage = CASE WHEN ? > 0 AND julianday(token_last_reset) = julianday(?) THEN token_current_usage + ? ELSE token_current_usage END,"+
					" request_current_usage = CASE WHEN ? > 0 AND julianday(request_last_reset) = julianday(?) THEN request_current_usage + ? ELSE request_current_usage END,"+
					" updated_at = ?"+
					" WHERE id = ? AND ((? > 0 AND julianday(token_last_reset) = julianday(?)) OR (? > 0 AND julianday(request_last_reset) = julianday(?)))",
					row.TokenDelta, row.TokenLastReset, row.TokenDelta,
					row.RequestDelta, row.RequestLastReset, row.RequestDelta,
					now, row.ID,
					row.TokenDelta, row.TokenLastReset,
					row.RequestDelta, row.RequestLastReset)
			if res.Error != nil {
				return nil, fmt.Errorf("failed to accumulate rate limit %s: %w", row.ID, res.Error)
			}
			if res.RowsAffected == 0 {
				continue
			}
			var got rateLimitDBSnapshot
			if err := tx.WithContext(ctx).
				Model(&configstoreTables.TableRateLimit{}).
				Select("id, token_current_usage, token_last_reset, request_current_usage, request_last_reset").
				Where("id = ?", row.ID).
				Take(&got).Error; err != nil {
				return nil, fmt.Errorf("failed to read back rate limit %s: %w", row.ID, err)
			}
			matched = append(matched, got)
		}
		return matched, nil
	}

	var sb strings.Builder
	args := make([]any, 0, len(batch)*5)
	sb.WriteString("UPDATE " + configstoreTables.TableRateLimit{}.TableName() + " AS t SET " +
		"token_current_usage = CASE WHEN v.td > 0 AND t.token_last_reset = v.tlr THEN t.token_current_usage + v.td ELSE t.token_current_usage END, " +
		"request_current_usage = CASE WHEN v.rd > 0 AND t.request_last_reset = v.rlr THEN t.request_current_usage + v.rd ELSE t.request_current_usage END, " +
		"updated_at = NOW() FROM (VALUES ")
	for i, row := range batch {
		if i > 0 {
			sb.WriteString(",")
		}
		sb.WriteString("(?::varchar,?::bigint,?::timestamptz,?::bigint,?::timestamptz)")
		args = append(args, row.ID, row.TokenDelta, row.TokenLastReset, row.RequestDelta, row.RequestLastReset)
	}
	sb.WriteString(") AS v(id, td, tlr, rd, rlr) WHERE t.id = v.id AND " +
		"((v.td > 0 AND t.token_last_reset = v.tlr) OR (v.rd > 0 AND t.request_last_reset = v.rlr)) " +
		"RETURNING t.id, t.token_current_usage, t.token_last_reset, t.request_current_usage, t.request_last_reset")

	var matched []rateLimitDBSnapshot
	if err := tx.WithContext(ctx).Raw(sb.String(), args...).Scan(&matched).Error; err != nil {
		return nil, fmt.Errorf("failed to accumulate %d rate limits: %w", len(batch), err)
	}
	return matched, nil
}

// syncRateLimitsWithDB performs OSS multi-instance rate-limit synchronization.
func (gs *LocalGovernanceStore) syncRateLimitsWithDB(ctx context.Context) error {
	if gs.configStore == nil {
		return nil
	}

	// Lock order: Requests before Tokens.
	gs.LastDBUsagesRateLimitsRequestsMu.RLock()
	gs.LastDBUsagesRateLimitsTokensMu.RLock()
	gens := make(map[string]uint64, len(gs.rateLimitResetGens))
	for k, v := range gs.rateLimitResetGens {
		gens[k] = v
	}
	var tokenResetBounds, tokenAdoptBounds, reqResetBounds, reqAdoptBounds []rateLimitBoundaryRow
	var deltaRows []rateLimitDeltaRow
	gs.rateLimits.Range(func(key, value interface{}) bool {
		id, ok := key.(string)
		rl, rlOK := value.(*configstoreTables.TableRateLimit)
		if !ok || !rlOK || rl == nil {
			return true
		}
		if resetUsage, isDirty := gs.dirtyRateLimitTokenBoundaries[id]; isDirty {
			row := rateLimitBoundaryRow{ID: id, Boundary: truncMicro(rl.TokenLastReset)}
			if resetUsage {
				tokenResetBounds = append(tokenResetBounds, row)
			} else {
				tokenAdoptBounds = append(tokenAdoptBounds, row)
			}
		}
		if resetUsage, isDirty := gs.dirtyRateLimitRequestBoundaries[id]; isDirty {
			row := rateLimitBoundaryRow{ID: id, Boundary: truncMicro(rl.RequestLastReset)}
			if resetUsage {
				reqResetBounds = append(reqResetBounds, row)
			} else {
				reqAdoptBounds = append(reqAdoptBounds, row)
			}
		}
		td := rl.TokenCurrentUsage - gs.LastDBUsagesTokensRateLimits[id]
		rd := rl.RequestCurrentUsage - gs.LastDBUsagesRequestsRateLimits[id]
		if td > 0 || rd > 0 {
			deltaRows = append(deltaRows, rateLimitDeltaRow{
				ID:               id,
				TokenDelta:       max(int64(0), td),
				SnapTokens:       rl.TokenCurrentUsage,
				TokenLastReset:   truncMicro(rl.TokenLastReset),
				RequestDelta:     max(int64(0), rd),
				SnapRequests:     rl.RequestCurrentUsage,
				RequestLastReset: truncMicro(rl.RequestLastReset),
				Gen:              gens[id],
			})
		}
		return true
	})
	gs.LastDBUsagesRateLimitsTokensMu.RUnlock()
	gs.LastDBUsagesRateLimitsRequestsMu.RUnlock()

	sortBounds := func(rows []rateLimitBoundaryRow) {
		sort.Slice(rows, func(i, j int) bool { return rows[i].ID < rows[j].ID })
	}
	sortBounds(tokenResetBounds)
	sortBounds(tokenAdoptBounds)
	sortBounds(reqResetBounds)
	sortBounds(reqAdoptBounds)
	sort.Slice(deltaRows, func(i, j int) bool { return deltaRows[i].ID < deltaRows[j].ID })

	// Phase A: persist dirty boundaries.
	persistResetBounds := func(usageCol, boundCol string, rows []rateLimitBoundaryRow, isToken bool) error {
		for start := 0; start < len(rows); start += dumpBatchSize {
			end := min(start+dumpBatchSize, len(rows))
			chunk := rows[start:end]
			if err := gs.configStore.ExecuteTransaction(ctx, func(tx *gorm.DB) error {
				return gs.resetRateLimitDimensionBatch(ctx, tx, usageCol, boundCol, chunk)
			}); err != nil {
				if isDumpDeadlock(err) {
					continue
				}
				return fmt.Errorf("failed to persist rate limit %s resets: %w", boundCol, err)
			}
			if isToken {
				gs.clearDirtyRateLimitBoundaries(chunk, nil)
			} else {
				gs.clearDirtyRateLimitBoundaries(nil, chunk)
			}
		}
		return nil
	}
	persistAdoptBounds := func(boundCol string, rows []rateLimitBoundaryRow, isToken bool) error {
		for start := 0; start < len(rows); start += dumpBatchSize {
			end := min(start+dumpBatchSize, len(rows))
			chunk := rows[start:end]
			if err := gs.configStore.ExecuteTransaction(ctx, func(tx *gorm.DB) error {
				return gs.advanceRateLimitBoundariesOnly(ctx, tx, boundCol, chunk)
			}); err != nil {
				if isDumpDeadlock(err) {
					continue
				}
				return fmt.Errorf("failed to advance rate limit %s boundaries: %w", boundCol, err)
			}
			if isToken {
				gs.clearDirtyRateLimitBoundaries(chunk, nil)
			} else {
				gs.clearDirtyRateLimitBoundaries(nil, chunk)
			}
		}
		return nil
	}
	if err := persistResetBounds("token_current_usage", "token_last_reset", tokenResetBounds, true); err != nil {
		return err
	}
	if err := persistResetBounds("request_current_usage", "request_last_reset", reqResetBounds, false); err != nil {
		return err
	}
	if err := persistAdoptBounds("token_last_reset", tokenAdoptBounds, true); err != nil {
		return err
	}
	if err := persistAdoptBounds("request_last_reset", reqAdoptBounds, false); err != nil {
		return err
	}

	// Phase B: flush positive deltas atomically.
	flushedTokenIDs := make(map[string]struct{}, len(deltaRows))
	flushedReqIDs := make(map[string]struct{}, len(deltaRows))
	unmatchedSet := make(map[string]struct{})
	for start := 0; start < len(deltaRows); start += dumpBatchSize {
		end := min(start+dumpBatchSize, len(deltaRows))
		chunk := gs.keepUnresetRateLimitDeltaRows(deltaRows[start:end], gens)
		if len(chunk) == 0 {
			continue
		}
		var matched []rateLimitDBSnapshot
		if err := gs.configStore.ExecuteTransaction(ctx, func(tx *gorm.DB) error {
			var txErr error
			matched, txErr = gs.flushRateLimitDeltaBatch(ctx, tx, chunk)
			return txErr
		}); err != nil {
			if isDumpDeadlock(err) {
				gs.logger.Debug("Rate limit delta chunk encountered deadlock - will retry next cycle")
				continue
			}
			return fmt.Errorf("failed to flush rate limit deltas to database: %w", err)
		}
		matchedByID := make(map[string]rateLimitDBSnapshot, len(matched))
		for _, m := range matched {
			matchedByID[m.ID] = m
		}

		// Lock order: Requests before Tokens.
		gs.LastDBUsagesRateLimitsRequestsMu.Lock()
		gs.LastDBUsagesRateLimitsTokensMu.Lock()
		for _, snap := range chunk {
			m, ok := matchedByID[snap.ID]
			if !ok {
				unmatchedSet[snap.ID] = struct{}{}
				continue
			}
			if gs.rateLimitResetGens[snap.ID] != snap.Gen {
				continue
			}
			tokMatch := snap.TokenDelta > 0 && sameBoundary(truncMicro(m.TokenLastReset), snap.TokenLastReset)
			reqMatch := snap.RequestDelta > 0 && sameBoundary(truncMicro(m.RequestLastReset), snap.RequestLastReset)
			if snap.TokenDelta > 0 && !tokMatch {
				unmatchedSet[snap.ID] = struct{}{}
			}
			if snap.RequestDelta > 0 && !reqMatch {
				unmatchedSet[snap.ID] = struct{}{}
			}
			if !tokMatch && !reqMatch {
				continue
			}
			for {
				raw, exists := gs.rateLimits.Load(snap.ID)
				if !exists || raw == nil {
					break
				}
				old, ok := raw.(*configstoreTables.TableRateLimit)
				if !ok || old == nil {
					break
				}
				clone := *old
				applyTok := tokMatch && sameBoundary(truncMicro(old.TokenLastReset), snap.TokenLastReset)
				applyReq := reqMatch && sameBoundary(truncMicro(old.RequestLastReset), snap.RequestLastReset)
				if !applyTok && !applyReq {
					break
				}
				if applyTok {
					post := max(int64(0), old.TokenCurrentUsage-snap.SnapTokens)
					clone.TokenCurrentUsage = max(int64(0), m.TokenCurrentUsage+post)
				}
				if applyReq {
					post := max(int64(0), old.RequestCurrentUsage-snap.SnapRequests)
					clone.RequestCurrentUsage = max(int64(0), m.RequestCurrentUsage+post)
				}
				if gs.rateLimits.CompareAndSwap(snap.ID, raw, &clone) {
					if applyTok {
						gs.LastDBUsagesTokensRateLimits[snap.ID] = m.TokenCurrentUsage
						flushedTokenIDs[snap.ID] = struct{}{}
					}
					if applyReq {
						gs.LastDBUsagesRequestsRateLimits[snap.ID] = m.RequestCurrentUsage
						flushedReqIDs[snap.ID] = struct{}{}
					}
					break
				}
			}
		}
		gs.LastDBUsagesRateLimitsTokensMu.Unlock()
		gs.LastDBUsagesRateLimitsRequestsMu.Unlock()
	}

	// Phase C: pull remote updates (and any unmatched IDs).
	unmatchedIDs := make([]string, 0, len(unmatchedSet))
	for id := range unmatchedSet {
		unmatchedIDs = append(unmatchedIDs, id)
	}
	return gs.pullRateLimitsFromDB(ctx, flushedTokenIDs, flushedReqIDs, unmatchedIDs)
}

// pullRateLimitsFromDB reads updated rate-limit rows from DB and merges them.
func (gs *LocalGovernanceStore) pullRateLimitsFromDB(ctx context.Context, flushedTok, flushedReq map[string]struct{}, extraIDs []string) error {
	if gs.configStore == nil {
		return nil
	}
	db := gs.configStore.DB()
	if db == nil {
		return nil
	}
	gs.lastRateLimitPullMu.Lock()
	lastPull := gs.lastRateLimitPullAt
	gs.lastRateLimitPullMu.Unlock()

	nextWatermark := dbNow(ctx, db)
	q := db.WithContext(ctx).
		Model(&configstoreTables.TableRateLimit{}).
		Select("id, token_current_usage, token_last_reset, request_current_usage, request_last_reset")
	if !lastPull.IsZero() {
		cutoff := lastPull.Add(-pullLookbackOverlap)
		if len(extraIDs) > 0 {
			q = q.Where("updated_at >= ? OR id IN ?", cutoff, extraIDs)
		} else {
			q = q.Where("updated_at >= ?", cutoff)
		}
	}
	var rows []rateLimitDBSnapshot
	if err := q.Find(&rows).Error; err != nil {
		return fmt.Errorf("failed to pull rate limit baselines from database: %w", err)
	}
	if len(rows) > 0 {
		// Lock order: Requests before Tokens.
		gs.LastDBUsagesRateLimitsRequestsMu.Lock()
		gs.LastDBUsagesRateLimitsTokensMu.Lock()
		for _, dbRow := range rows {
			dbTokLR := truncMicro(dbRow.TokenLastReset)
			dbReqLR := truncMicro(dbRow.RequestLastReset)
			for {
				raw, exists := gs.rateLimits.Load(dbRow.ID)
				if !exists || raw == nil {
					break
				}
				old, ok := raw.(*configstoreTables.TableRateLimit)
				if !ok || old == nil {
					break
				}
				localTokLR := truncMicro(old.TokenLastReset)
				localReqLR := truncMicro(old.RequestLastReset)
				clone := *old
				changed := false
				tokUpdated := false
				reqUpdated := false

				tokNewer := dbTokLR.After(localTokLR) && !sameBoundary(dbTokLR, localTokLR)
				_, tokFlushed := flushedTok[dbRow.ID]
				if tokNewer {
					clone.TokenCurrentUsage = dbRow.TokenCurrentUsage
					clone.TokenLastReset = dbRow.TokenLastReset
					changed = true
					tokUpdated = true
				} else if !tokFlushed && sameBoundary(dbTokLR, localTokLR) {
					lastDB := gs.LastDBUsagesTokensRateLimits[dbRow.ID]
					if dbRow.TokenCurrentUsage != lastDB {
						clone.TokenCurrentUsage = max(int64(0), old.TokenCurrentUsage+dbRow.TokenCurrentUsage-lastDB)
						changed = true
						tokUpdated = true
					}
				}

				reqNewer := dbReqLR.After(localReqLR) && !sameBoundary(dbReqLR, localReqLR)
				_, reqFlushed := flushedReq[dbRow.ID]
				if reqNewer {
					clone.RequestCurrentUsage = dbRow.RequestCurrentUsage
					clone.RequestLastReset = dbRow.RequestLastReset
					changed = true
					reqUpdated = true
				} else if !reqFlushed && sameBoundary(dbReqLR, localReqLR) {
					lastDB := gs.LastDBUsagesRequestsRateLimits[dbRow.ID]
					if dbRow.RequestCurrentUsage != lastDB {
						clone.RequestCurrentUsage = max(int64(0), old.RequestCurrentUsage+dbRow.RequestCurrentUsage-lastDB)
						changed = true
						reqUpdated = true
					}
				}

				if !changed {
					break
				}
				if gs.rateLimits.CompareAndSwap(dbRow.ID, raw, &clone) {
					if tokUpdated {
						gs.LastDBUsagesTokensRateLimits[dbRow.ID] = dbRow.TokenCurrentUsage
						if tokNewer {
							delete(gs.dirtyRateLimitTokenBoundaries, dbRow.ID)
						}
					}
					if reqUpdated {
						gs.LastDBUsagesRequestsRateLimits[dbRow.ID] = dbRow.RequestCurrentUsage
						if reqNewer {
							delete(gs.dirtyRateLimitRequestBoundaries, dbRow.ID)
						}
					}
					if tokNewer || reqNewer {
						gs.markRateLimitResetLocked(dbRow.ID)
					}
					break
				}
			}
		}
		gs.LastDBUsagesRateLimitsTokensMu.Unlock()
		gs.LastDBUsagesRateLimitsRequestsMu.Unlock()
	}

	gs.lastRateLimitPullMu.Lock()
	if nextWatermark.After(gs.lastRateLimitPullAt) {
		gs.lastRateLimitPullAt = nextWatermark
	}
	gs.lastRateLimitPullMu.Unlock()
	return nil
}

// RefreshConfigFromDatabase performs a concurrency-safe full refresh of
// governance configuration from the database without replacing sync.Map values.
// Live usage counters are preserved via the existing Upsert/Update methods.
func (gs *LocalGovernanceStore) RefreshConfigFromDatabase(ctx context.Context) error {
	if gs.configStore == nil {
		return nil
	}
	// Flush local usage deltas and pull remote baselines first.
	if err := gs.DumpBudgets(ctx, nil); err != nil {
		gs.logger.Warn("cluster refresh: budget sync failed: %v", err)
	}
	if err := gs.DumpRateLimits(ctx, nil, nil); err != nil {
		gs.logger.Warn("cluster refresh: rate limit sync failed: %v", err)
	}

	customers, err := gs.configStore.GetCustomers(ctx)
	if err != nil {
		return fmt.Errorf("failed to refresh customers: %w", err)
	}
	teams, err := gs.configStore.GetTeams(ctx, "")
	if err != nil {
		return fmt.Errorf("failed to refresh teams: %w", err)
	}
	virtualKeys, err := gs.configStore.GetVirtualKeys(ctx)
	if err != nil {
		return fmt.Errorf("failed to refresh virtual keys: %w", err)
	}
	modelConfigs, err := gs.configStore.GetModelConfigs(ctx)
	if err != nil {
		return fmt.Errorf("failed to refresh model configs: %w", err)
	}
	providers, err := gs.configStore.GetProviders(ctx)
	if err != nil {
		return fmt.Errorf("failed to refresh providers: %w", err)
	}

	activeCustomers := make(map[string]struct{}, len(customers))
	for i := range customers {
		activeCustomers[customers[i].ID] = struct{}{}
		gs.UpdateCustomerInMemory(ctx, &customers[i], nil)
	}
	activeTeams := make(map[string]struct{}, len(teams))
	for i := range teams {
		activeTeams[teams[i].ID] = struct{}{}
		gs.UpdateTeamInMemory(ctx, &teams[i], nil)
	}
	activeVKs := make(map[string]struct{}, len(virtualKeys))
	for i := range virtualKeys {
		activeVKs[virtualKeys[i].ID] = struct{}{}
		gs.UpdateVirtualKeyInMemory(ctx, &virtualKeys[i], nil, nil, nil)
	}
	activeMCs := make(map[string]struct{}, len(modelConfigs))
	for i := range modelConfigs {
		activeMCs[modelConfigs[i].ID] = struct{}{}
		gs.UpdateModelConfigInMemory(ctx, &modelConfigs[i])
	}
	activeProviders := make(map[string]struct{}, len(providers))
	for i := range providers {
		activeProviders[providers[i].Name] = struct{}{}
		gs.UpdateProviderInMemory(ctx, &providers[i])
	}

	// Evict deleted entities without replacing sync.Map values.
	var staleVKs []string
	gs.virtualKeysByID.Range(func(key, _ interface{}) bool {
		if id, ok := key.(string); ok {
			if _, alive := activeVKs[id]; !alive {
				staleVKs = append(staleVKs, id)
			}
		}
		return true
	})
	for _, id := range staleVKs {
		gs.DeleteVirtualKeyInMemory(ctx, id)
	}

	var staleCustomers []string
	gs.customers.Range(func(key, _ interface{}) bool {
		if id, ok := key.(string); ok {
			if _, alive := activeCustomers[id]; !alive {
				staleCustomers = append(staleCustomers, id)
			}
		}
		return true
	})
	for _, id := range staleCustomers {
		gs.DeleteCustomerInMemory(ctx, id)
	}

	var staleTeams []string
	gs.teams.Range(func(key, _ interface{}) bool {
		if id, ok := key.(string); ok {
			if _, alive := activeTeams[id]; !alive {
				staleTeams = append(staleTeams, id)
			}
		}
		return true
	})
	for _, id := range staleTeams {
		gs.DeleteTeamInMemory(ctx, id)
	}

	var staleMCs []string
	gs.modelConfigs.Range(func(_, value interface{}) bool {
		if mc, ok := value.(*configstoreTables.TableModelConfig); ok && mc != nil {
			if _, alive := activeMCs[mc.ID]; !alive {
				staleMCs = append(staleMCs, mc.ID)
			}
		}
		return true
	})
	for _, id := range staleMCs {
		gs.DeleteModelConfigInMemory(ctx, id)
	}

	var staleProviders []string
	gs.providers.Range(func(key, _ interface{}) bool {
		if name, ok := key.(string); ok {
			if _, alive := activeProviders[name]; !alive {
				staleProviders = append(staleProviders, name)
			}
		}
		return true
	})
	for _, name := range staleProviders {
		gs.DeleteProviderInMemory(ctx, name)
	}

	if err := gs.loadVirtualMCPs(ctx); err != nil {
		gs.logger.Warn("cluster refresh: failed to reload virtual MCP assignments: %v", err)
	}
	return nil
}

// clearVKMissNegativeCache removes the given VK credential strings from the
// miss negative cache so newly created or rotated keys become visible immediately.
func (gs *LocalGovernanceStore) clearVKMissNegativeCache(values ...string) {
	gs.vkMissMu.Lock()
	defer gs.vkMissMu.Unlock()
	if len(gs.vkMissNeg) == 0 {
		return
	}
	for _, v := range values {
		if v != "" {
			delete(gs.vkMissNeg, v)
		}
	}
}

// clearVKIDMissNegativeCache removes a VK row ID from the ID-keyed negative cache.
func (gs *LocalGovernanceStore) clearVKIDMissNegativeCache(vkID string) {
	if vkID == "" {
		return
	}
	gs.vkMissMu.Lock()
	defer gs.vkMissMu.Unlock()
	delete(gs.vkIDMissNeg, vkID)
}

// installMissLoadedVK populates a DB-loaded VK along with its parent customer,
// team (including their budgets and rate limits, which preloadVirtualKeyBaseRelations
// omits), and VK-scoped model configs without clobbering existing live usage.
func (gs *LocalGovernanceStore) installMissLoadedVK(ctx context.Context, vk *configstoreTables.TableVirtualKey) {
	if vk == nil {
		return
	}
	loadedCustomerID := ""
	if vk.CustomerID != nil && *vk.CustomerID != "" && gs.configStore != nil {
		if cust, err := gs.configStore.GetCustomer(ctx, *vk.CustomerID); err == nil && cust != nil {
			gs.UpdateCustomerInMemory(ctx, cust, nil)
			loadedCustomerID = cust.ID
		} else if vk.Customer != nil {
			if err != nil {
				gs.logger.Warn("vk miss-load: failed to load customer %s for VK %s: %v", *vk.CustomerID, vk.ID, err)
			}
			gs.UpdateCustomerInMemory(ctx, vk.Customer, nil)
			loadedCustomerID = vk.Customer.ID
		}
	} else if vk.Customer != nil {
		gs.UpdateCustomerInMemory(ctx, vk.Customer, nil)
		loadedCustomerID = vk.Customer.ID
	}

	if vk.TeamID != nil && *vk.TeamID != "" && gs.configStore != nil {
		if team, err := gs.configStore.GetTeam(ctx, *vk.TeamID); err == nil && team != nil {
			gs.UpdateTeamInMemory(ctx, team, nil)
			if team.CustomerID != nil && *team.CustomerID != "" && *team.CustomerID != loadedCustomerID {
				if cust, cErr := gs.configStore.GetCustomer(ctx, *team.CustomerID); cErr == nil && cust != nil {
					gs.UpdateCustomerInMemory(ctx, cust, nil)
				} else if cErr != nil {
					gs.logger.Warn("vk miss-load: failed to load team customer %s for VK %s: %v", *team.CustomerID, vk.ID, cErr)
				}
			}
		} else if vk.Team != nil {
			if err != nil {
				gs.logger.Warn("vk miss-load: failed to load team %s for VK %s: %v", *vk.TeamID, vk.ID, err)
			}
			gs.UpdateTeamInMemory(ctx, vk.Team, nil)
		}
	} else if vk.Team != nil {
		gs.UpdateTeamInMemory(ctx, vk.Team, nil)
	}

	if gs.configStore != nil {
		if mcs, err := gs.configStore.GetModelConfigsByScopeAndScopeIDs(ctx, configstoreTables.ModelConfigScopeVirtualKey, []string{vk.ID}); err == nil {
			for i := range mcs {
				gs.UpdateModelConfigInMemory(ctx, &mcs[i])
			}
		} else {
			gs.logger.Warn("vk miss-load: failed to load model configs for VK %s: %v", vk.ID, err)
		}
	}
	gs.UpdateVirtualKeyInMemory(ctx, vk, nil, nil, nil)
	gs.clearVKMissNegativeCache(vk.Value.GetValue(), vk.PreviousValue.GetValue())
	gs.clearVKIDMissNegativeCache(vk.ID)
}

// loadVirtualKeyOnMiss fetches an unknown VK value from the database behind a
// per-key singleflight and bounded negative cache.
func (gs *LocalGovernanceStore) loadVirtualKeyOnMiss(ctx context.Context, vkValue string) (*configstoreTables.TableVirtualKey, bool) {
	if gs.configStore == nil || vkValue == "" {
		return nil, false
	}
	now := time.Now()
	gs.vkMissMu.Lock()
	if exp, neg := gs.vkMissNeg[vkValue]; neg {
		if now.Before(exp) {
			gs.vkMissMu.Unlock()
			return nil, false
		}
		delete(gs.vkMissNeg, vkValue)
	}
	if call, inflight := gs.vkMissInFlight[vkValue]; inflight {
		gs.vkMissMu.Unlock()
		<-call.done
		return call.vk, call.found
	}
	if gs.vkMissInFlight == nil {
		gs.vkMissInFlight = make(map[string]*vkMissCall)
	}
	call := &vkMissCall{done: make(chan struct{})}
	gs.vkMissInFlight[vkValue] = call
	gs.vkMissMu.Unlock()

	defer func() {
		gs.vkMissMu.Lock()
		delete(gs.vkMissInFlight, vkValue)
		gs.vkMissMu.Unlock()
		close(call.done)
	}()

	lookupCtx, cancel := context.WithTimeout(ctx, vkMissLookupTimeout)
	defer cancel()

	vk, err := gs.configStore.GetVirtualKeyByValue(lookupCtx, vkValue)
	if err != nil {
		if errors.Is(err, configstore.ErrNotFound) {
			gs.recordVKMissNegative(vkValue)
			return nil, false
		}
		gs.logger.Warn("vk miss-load: database lookup failed: %v", err)
		return nil, false
	}
	if vk == nil {
		gs.recordVKMissNegative(vkValue)
		return nil, false
	}
	gs.installMissLoadedVK(lookupCtx, vk)
	if loaded, ok := gs.virtualKeys.Load(vkValue); ok {
		if resolved, ok := loaded.(*configstoreTables.TableVirtualKey); ok && resolved != nil {
			call.vk = resolved
			call.found = true
			return resolved, true
		}
	}
	call.vk = vk
	call.found = true
	return vk, true
}

// loadVirtualKeyByIDOnMiss fetches an unknown VK row ID from the database behind
// a per-ID singleflight and bounded negative cache.
func (gs *LocalGovernanceStore) loadVirtualKeyByIDOnMiss(ctx context.Context, vkID string) (*configstoreTables.TableVirtualKey, bool) {
	if gs.configStore == nil || vkID == "" {
		return nil, false
	}
	now := time.Now()
	gs.vkMissMu.Lock()
	if exp, neg := gs.vkIDMissNeg[vkID]; neg {
		if now.Before(exp) {
			gs.vkMissMu.Unlock()
			return nil, false
		}
		delete(gs.vkIDMissNeg, vkID)
	}
	if call, inflight := gs.vkIDMissInFlight[vkID]; inflight {
		gs.vkMissMu.Unlock()
		<-call.done
		return call.vk, call.found
	}
	if gs.vkIDMissInFlight == nil {
		gs.vkIDMissInFlight = make(map[string]*vkMissCall)
	}
	call := &vkMissCall{done: make(chan struct{})}
	gs.vkIDMissInFlight[vkID] = call
	gs.vkMissMu.Unlock()

	defer func() {
		gs.vkMissMu.Lock()
		delete(gs.vkIDMissInFlight, vkID)
		gs.vkMissMu.Unlock()
		close(call.done)
	}()

	lookupCtx, cancel := context.WithTimeout(ctx, vkMissLookupTimeout)
	defer cancel()

	vk, err := gs.configStore.GetVirtualKey(lookupCtx, vkID)
	if err != nil {
		if errors.Is(err, configstore.ErrNotFound) {
			gs.recordVKIDMissNegative(vkID)
			return nil, false
		}
		gs.logger.Warn("vk by-id miss-load: database lookup failed for %s: %v", vkID, err)
		return nil, false
	}
	if vk == nil {
		gs.recordVKIDMissNegative(vkID)
		return nil, false
	}
	gs.installMissLoadedVK(lookupCtx, vk)
	if loaded, ok := gs.virtualKeysByID.Load(vkID); ok {
		if resolved, ok := loaded.(*configstoreTables.TableVirtualKey); ok && resolved != nil {
			call.vk = resolved
			call.found = true
			return resolved, true
		}
	}
	call.vk = vk
	call.found = true
	return vk, true
}

func (gs *LocalGovernanceStore) recordVKMissNegative(vkValue string) {
	gs.vkMissMu.Lock()
	defer gs.vkMissMu.Unlock()
	if gs.vkMissNeg == nil {
		gs.vkMissNeg = make(map[string]time.Time)
	}
	now := time.Now()
	if len(gs.vkMissNeg) >= vkMissNegMaxEntries {
		for k, exp := range gs.vkMissNeg {
			if !now.Before(exp) {
				delete(gs.vkMissNeg, k)
			}
		}
		if len(gs.vkMissNeg) >= vkMissNegMaxEntries {
			gs.vkMissNeg = make(map[string]time.Time)
		}
	}
	gs.vkMissNeg[vkValue] = now.Add(vkMissNegTTL)
}

func (gs *LocalGovernanceStore) recordVKIDMissNegative(vkID string) {
	gs.vkMissMu.Lock()
	defer gs.vkMissMu.Unlock()
	if gs.vkIDMissNeg == nil {
		gs.vkIDMissNeg = make(map[string]time.Time)
	}
	now := time.Now()
	if len(gs.vkIDMissNeg) >= vkMissNegMaxEntries {
		for k, exp := range gs.vkIDMissNeg {
			if !now.Before(exp) {
				delete(gs.vkIDMissNeg, k)
			}
		}
		if len(gs.vkIDMissNeg) >= vkMissNegMaxEntries {
			gs.vkIDMissNeg = make(map[string]time.Time)
		}
	}
	gs.vkIDMissNeg[vkID] = now.Add(vkMissNegTTL)
}
