package governance

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/configstore"
	configstoreTables "github.com/maximhq/bifrost/framework/configstore/tables"
	"github.com/maximhq/bifrost/framework/postgresconn"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

// countingUpdateConfigStore wraps a ConfigStore to count UPDATE statements and
// optionally fire a callback before the transaction runs.
type countingUpdateConfigStore struct {
	configstore.ConfigStore
	updates atomic.Int64
	onTx    func()
	once    sync.Once
}

func (c *countingUpdateConfigStore) ExecuteTransaction(ctx context.Context, fn func(tx *gorm.DB) error) error {
	if c.onTx != nil {
		c.once.Do(c.onTx)
	}
	return c.ConfigStore.ExecuteTransaction(ctx, fn)
}

func newSQLiteMultiInstanceStore(t *testing.T) (*countingUpdateConfigStore, func()) {
	t.Helper()
	ctx := context.Background()
	logger := NewMockLogger()
	inner, err := configstore.NewConfigStore(ctx, &configstore.Config{
		Enabled: true,
		Type:    configstore.ConfigStoreTypeSQLite,
		Config:  &configstore.SQLiteConfig{Path: t.TempDir() + "/multi.db"},
	}, logger)
	require.NoError(t, err)
	wrapped := &countingUpdateConfigStore{ConfigStore: inner}
	require.NoError(t, inner.DB().Callback().Update().After("gorm:update").Register("mi:count_update", func(*gorm.DB) {
		wrapped.updates.Add(1)
	}))
	require.NoError(t, inner.DB().Callback().Raw().After("gorm:raw").Register("mi:count_raw", func(db *gorm.DB) {
		if db.Statement.SQL.Len() >= 6 {
			s := db.Statement.SQL.String()
			if len(s) >= 6 && (s[:6] == "UPDATE" || s[:6] == "update") {
				wrapped.updates.Add(1)
			}
		}
	}))
	return wrapped, func() { require.NoError(t, inner.Close(ctx)) }
}

func openRawPostgresSchema(t *testing.T) *gorm.DB {
	t.Helper()
	cfg := &postgresconn.Config{
		Host:     schemas.NewSecretVar(pgEnvOr("BIFROST_TEST_PG_HOST", "localhost")),
		Port:     schemas.NewSecretVar(pgEnvOr("BIFROST_TEST_PG_PORT", "5432")),
		User:     schemas.NewSecretVar(pgEnvOr("BIFROST_TEST_PG_USER", "bifrost")),
		Password: schemas.NewSecretVar(pgEnvOr("BIFROST_TEST_PG_PASSWORD", "bifrost_password")),
		DBName:   schemas.NewSecretVar(pgEnvOr("BIFROST_TEST_PG_DB", "bifrost")),
		SSLMode:  schemas.NewSecretVar("disable"),
	}
	admin, err := postgresconn.Open(postgresconn.BuildDSN(cfg)+" connect_timeout=2", cfg, gormlogger.Discard)
	if err == nil {
		err = admin.Exec("SELECT 1").Error
	}
	if err != nil {
		t.Skipf("local Postgres unavailable: %v", err)
	}
	schema := fmt.Sprintf("mi_pg_%d", time.Now().UnixNano())
	require.NoError(t, admin.Exec("CREATE SCHEMA "+schema).Error)
	t.Cleanup(func() {
		_ = admin.Exec("DROP SCHEMA " + schema + " CASCADE").Error
		postgresconn.Close(admin, nil)
	})
	db, err := postgresconn.Open(postgresconn.BuildDSN(cfg)+" search_path="+schema, cfg, gormlogger.Discard)
	require.NoError(t, err)
	t.Cleanup(func() { postgresconn.Close(db, nil) })
	require.NoError(t, db.AutoMigrate(&configstoreTables.TableRateLimit{}, &configstoreTables.TableBudget{}))
	return db
}

// TestMultiInstanceBudget_IdleNodeNeverOverwritesAndConverges verifies the
// exact production incident fix: an idle stale replica never regresses DB usage
// and converges its in-memory view to the active replica's spend.
func TestMultiInstanceBudget_IdleNodeNeverOverwritesAndConverges(t *testing.T) {
	ctx := context.Background()
	cs, cleanup := newSQLiteMultiInstanceStore(t)
	defer cleanup()
	logger := NewMockLogger()

	now := time.Now().UTC().Truncate(time.Second)
	b := buildBudgetWithUsage("cust-b1", 100.0, 0.168522408, "1M")
	b.CreatedAt, b.UpdatedAt, b.LastReset = now, now, now
	require.NoError(t, cs.CreateBudget(ctx, b))

	nodeA, err := NewLocalGovernanceStore(ctx, logger, cs, nil, nil, nil)
	require.NoError(t, err)
	nodeB, err := NewLocalGovernanceStore(ctx, logger, cs, nil, nil, nil)
	require.NoError(t, err)

	// Node A charges +5.50 and flushes.
	require.NoError(t, nodeA.BumpBudgetUsage(ctx, b.ID, 5.50))
	require.NoError(t, nodeA.DumpBudgets(ctx, nil))

	got, err := cs.GetBudget(ctx, b.ID)
	require.NoError(t, err)
	require.InDelta(t, 5.668522408, got.CurrentUsage, 1e-6)

	// Node B is idle (delta == 0): must issue zero UPDATEs and converge to DB.
	cs.updates.Store(0)
	require.NoError(t, nodeB.DumpBudgets(ctx, nil))
	require.Equal(t, int64(0), cs.updates.Load(), "idle node must emit zero UPDATEs")

	got, err = cs.GetBudget(ctx, b.ID)
	require.NoError(t, err)
	require.InDelta(t, 5.668522408, got.CurrentUsage, 1e-6, "idle node must never regress DB")
	require.InDelta(t, 5.668522408, nodeB.LoadBudget(ctx, b.ID).CurrentUsage, 1e-6, "idle node must converge in memory")
}

// TestMultiInstanceBudget_ConcurrentSpendSumsCleanly verifies two replicas
// charging simultaneously accumulate cleanly without lost updates.
func TestMultiInstanceBudget_ConcurrentSpendSumsCleanly(t *testing.T) {
	ctx := context.Background()
	cs, cleanup := newSQLiteMultiInstanceStore(t)
	defer cleanup()
	logger := NewMockLogger()

	now := time.Now().UTC().Truncate(time.Second)
	b := buildBudgetWithUsage("cust-sum", 100.0, 1.0, "1M")
	b.CreatedAt, b.UpdatedAt, b.LastReset = now, now, now
	require.NoError(t, cs.CreateBudget(ctx, b))

	nodeA, err := NewLocalGovernanceStore(ctx, logger, cs, nil, nil, nil)
	require.NoError(t, err)
	nodeB, err := NewLocalGovernanceStore(ctx, logger, cs, nil, nil, nil)
	require.NoError(t, err)

	require.NoError(t, nodeA.BumpBudgetUsage(ctx, b.ID, 1.25))
	require.NoError(t, nodeB.BumpBudgetUsage(ctx, b.ID, 2.50))

	require.NoError(t, nodeA.DumpBudgets(ctx, nil))
	require.NoError(t, nodeB.DumpBudgets(ctx, nil))
	// Second sync lets nodeA pull nodeB's committed spend.
	require.NoError(t, nodeA.DumpBudgets(ctx, nil))

	got, err := cs.GetBudget(ctx, b.ID)
	require.NoError(t, err)
	require.InDelta(t, 4.75, got.CurrentUsage, 1e-6)
	require.InDelta(t, 4.75, nodeA.LoadBudget(ctx, b.ID).CurrentUsage, 1e-6)
	require.InDelta(t, 4.75, nodeB.LoadBudget(ctx, b.ID).CurrentUsage, 1e-6)
}

// TestMultiInstanceBudget_InFlightChargeDuringFlushPreserved verifies charges
// arriving while DumpBudgets is mid-transaction are neither lost nor double-counted.
func TestMultiInstanceBudget_InFlightChargeDuringFlushPreserved(t *testing.T) {
	ctx := context.Background()
	cs, cleanup := newSQLiteMultiInstanceStore(t)
	defer cleanup()
	logger := NewMockLogger()

	now := time.Now().UTC().Truncate(time.Second)
	b := buildBudgetWithUsage("cust-inflight", 100.0, 0.0, "1M")
	b.CreatedAt, b.UpdatedAt, b.LastReset = now, now, now
	require.NoError(t, cs.CreateBudget(ctx, b))

	nodeA, err := NewLocalGovernanceStore(ctx, logger, cs, nil, nil, nil)
	require.NoError(t, err)

	require.NoError(t, nodeA.BumpBudgetUsage(ctx, b.ID, 0.60))
	cs.onTx = func() {
		require.NoError(t, nodeA.BumpBudgetUsage(ctx, b.ID, 0.40))
	}
	require.NoError(t, nodeA.DumpBudgets(ctx, nil))

	got, err := cs.GetBudget(ctx, b.ID)
	require.NoError(t, err)
	require.InDelta(t, 0.60, got.CurrentUsage, 1e-6)
	require.InDelta(t, 1.00, nodeA.LoadBudget(ctx, b.ID).CurrentUsage, 1e-6)

	cs.onTx = nil
	require.NoError(t, nodeA.DumpBudgets(ctx, nil))
	got, err = cs.GetBudget(ctx, b.ID)
	require.NoError(t, err)
	require.InDelta(t, 1.00, got.CurrentUsage, 1e-6)
	require.InDelta(t, 1.00, nodeA.LoadBudget(ctx, b.ID).CurrentUsage, 1e-6)
}

// TestMultiInstanceBudget_ManualResetBlocksStaleDelta verifies an operator reset
// on Node A (which increments reset_gen) rejects Node B's pre-reset delta.
func TestMultiInstanceBudget_ManualResetBlocksStaleDelta(t *testing.T) {
	ctx := context.Background()
	cs, cleanup := newSQLiteMultiInstanceStore(t)
	defer cleanup()
	logger := NewMockLogger()

	now := time.Now().UTC().Truncate(time.Second)
	b := buildBudgetWithUsage("cust-reset", 100.0, 5.0, "1M")
	b.CreatedAt, b.UpdatedAt, b.LastReset = now, now, now
	require.NoError(t, cs.CreateBudget(ctx, b))

	nodeA, err := NewLocalGovernanceStore(ctx, logger, cs, nil, nil, nil)
	require.NoError(t, err)
	nodeB, err := NewLocalGovernanceStore(ctx, logger, cs, nil, nil, nil)
	require.NoError(t, err)

	// Node B accumulates pre-reset spend (not yet flushed).
	require.NoError(t, nodeB.BumpBudgetUsage(ctx, b.ID, 1.0))

	// Operator resets budget on Node A.
	require.NoError(t, cs.UpdateBudgetUsage(ctx, b.ID, 0))
	_, ok := nodeA.ResetBudgetUsageInMemory(ctx, b.ID)
	require.True(t, ok)

	// Node B flushes its stale pre-reset delta: reset_gen mismatch must reject
	// the delta and pull the reset state (0, reset_gen=1).
	require.NoError(t, nodeB.DumpBudgets(ctx, nil))

	got, err := cs.GetBudget(ctx, b.ID)
	require.NoError(t, err)
	require.Equal(t, 0.0, got.CurrentUsage, "pre-reset delta must not resurrect cleared spend")
	require.Equal(t, int64(1), got.ResetGen)
	require.Equal(t, 0.0, nodeB.LoadBudget(ctx, b.ID).CurrentUsage)
	require.Equal(t, int64(1), nodeB.LoadBudget(ctx, b.ID).ResetGen)

	// Subsequent SyncBudgetsByID (simulating a delayed NOTIFY) must be idempotent
	// and preserve spend accrued after Node B already saw reset_gen=1.
	require.NoError(t, nodeB.BumpBudgetUsage(ctx, b.ID, 0.25))
	require.NoError(t, nodeB.SyncBudgetsByID(ctx, []string{b.ID}))
	require.InDelta(t, 0.25, nodeB.LoadBudget(ctx, b.ID).CurrentUsage, 1e-6)
}

// TestMultiInstanceRateLimit_DeltaAccumulationAndConvergence verifies tokens
// and requests accumulate cleanly across two active nodes and an idle third.
func TestMultiInstanceRateLimit_DeltaAccumulationAndConvergence(t *testing.T) {
	ctx := context.Background()
	cs, cleanup := newSQLiteMultiInstanceStore(t)
	defer cleanup()
	logger := NewMockLogger()

	now := time.Now().UTC().Truncate(time.Second)
	hour := "1h"
	rl := buildRateLimitWithUsage("rl-mi", 1_000_000, 10, 1_000, 2)
	rl.TokenResetDuration, rl.RequestResetDuration = &hour, &hour
	rl.CreatedAt, rl.UpdatedAt = now, now
	rl.TokenLastReset, rl.RequestLastReset = now, now
	require.NoError(t, cs.CreateRateLimit(ctx, rl))

	nodeA, err := NewLocalGovernanceStore(ctx, logger, cs, nil, nil, nil)
	require.NoError(t, err)
	nodeB, err := NewLocalGovernanceStore(ctx, logger, cs, nil, nil, nil)
	require.NoError(t, err)
	nodeC, err := NewLocalGovernanceStore(ctx, logger, cs, nil, nil, nil)
	require.NoError(t, err)

	require.NoError(t, nodeA.BumpRateLimitUsage(ctx, rl.ID, 100, true, true))
	require.NoError(t, nodeB.BumpRateLimitUsage(ctx, rl.ID, 250, true, true))

	require.NoError(t, nodeA.DumpRateLimits(ctx, nil, nil))
	require.NoError(t, nodeB.DumpRateLimits(ctx, nil, nil))

	cs.updates.Store(0)
	require.NoError(t, nodeC.DumpRateLimits(ctx, nil, nil))
	require.Equal(t, int64(0), cs.updates.Load(), "idle rate-limit node must emit zero UPDATEs")

	require.NoError(t, nodeA.DumpRateLimits(ctx, nil, nil))
	got, err := cs.GetRateLimit(ctx, rl.ID)
	require.NoError(t, err)
	require.Equal(t, int64(360), got.TokenCurrentUsage)
	require.Equal(t, int64(4), got.RequestCurrentUsage)
	require.Equal(t, int64(360), nodeA.LoadRateLimit(ctx, rl.ID).TokenCurrentUsage)
	require.Equal(t, int64(4), nodeA.LoadRateLimit(ctx, rl.ID).RequestCurrentUsage)
	require.Equal(t, int64(360), nodeC.LoadRateLimit(ctx, rl.ID).TokenCurrentUsage)
	require.Equal(t, int64(4), nodeC.LoadRateLimit(ctx, rl.ID).RequestCurrentUsage)
}

// TestMultiInstanceBudget_PostgresDeltaBatchSQL verifies the PostgreSQL
// UPDATE ... FROM (VALUES ...) ... RETURNING delta SQL directly against a
// real PostgreSQL server, including concurrent deltas and reset_gen guards.
func TestMultiInstanceBudget_PostgresDeltaBatchSQL(t *testing.T) {
	ctx := context.Background()
	db := openRawPostgresSchema(t)
	gs := &LocalGovernanceStore{logger: NewMockLogger()}
	now := time.Now().UTC().Truncate(time.Microsecond)

	b := buildBudgetWithUsage("pg-delta-b", 100.0, 0.168522408, "1M")
	b.CreatedAt, b.UpdatedAt, b.LastReset = now, now, now
	require.NoError(t, db.Create(b).Error)

	// Two independent nodes flush positive deltas sequentially against the same base.
	gotA, err := gs.flushBudgetDeltaBatch(ctx, db, []budgetDeltaRow{
		{ID: b.ID, Delta: 5.50, SnapUsage: 5.668522408, LastReset: now, ResetGen: 0},
	})
	require.NoError(t, err)
	require.Len(t, gotA, 1)
	require.InDelta(t, 5.668522408, gotA[0].CurrentUsage, 1e-6)

	gotB, err := gs.flushBudgetDeltaBatch(ctx, db, []budgetDeltaRow{
		{ID: b.ID, Delta: 2.00, SnapUsage: 2.168522408, LastReset: now, ResetGen: 0},
	})
	require.NoError(t, err)
	require.Len(t, gotB, 1)
	require.InDelta(t, 7.668522408, gotB[0].CurrentUsage, 1e-6)

	// Simulate manual reset incrementing reset_gen to 1.
	require.NoError(t, db.Exec("UPDATE governance_budgets SET current_usage = 0, reset_gen = reset_gen + 1, updated_at = NOW() WHERE id = ?", b.ID).Error)

	// Stale pre-reset delta (reset_gen=0) must match 0 rows.
	gotStale, err := gs.flushBudgetDeltaBatch(ctx, db, []budgetDeltaRow{
		{ID: b.ID, Delta: 3.00, SnapUsage: 3.168522408, LastReset: now, ResetGen: 0},
	})
	require.NoError(t, err)
	require.Empty(t, gotStale)

	var persisted configstoreTables.TableBudget
	require.NoError(t, db.First(&persisted, "id = ?", b.ID).Error)
	require.Equal(t, 0.0, persisted.CurrentUsage)
	require.Equal(t, int64(1), persisted.ResetGen)
}

// TestMultiInstanceRateLimit_PostgresDeltaBatchSQL verifies the PostgreSQL
// rate-limit delta batch SQL accumulates both dimensions independently.
func TestMultiInstanceRateLimit_PostgresDeltaBatchSQL(t *testing.T) {
	ctx := context.Background()
	db := openRawPostgresSchema(t)
	gs := &LocalGovernanceStore{logger: NewMockLogger()}
	now := time.Now().UTC().Truncate(time.Microsecond)
	hour := "1h"

	rl := buildRateLimitWithUsage("pg-delta-rl", 1_000_000, 10, 1_000, 1)
	rl.TokenResetDuration, rl.RequestResetDuration = &hour, &hour
	rl.CreatedAt, rl.UpdatedAt = now, now
	rl.TokenLastReset, rl.RequestLastReset = now, now
	require.NoError(t, db.Create(rl).Error)

	// Node A adds tokens+requests; Node B adds only tokens while request window moved forward.
	matched, err := gs.flushRateLimitDeltaBatch(ctx, db, []rateLimitDeltaRow{
		{ID: rl.ID, TokenDelta: 50, TokenLastReset: now, RequestDelta: 2, RequestLastReset: now},
	})
	require.NoError(t, err)
	require.Len(t, matched, 1)
	require.Equal(t, int64(60), matched[0].TokenCurrentUsage)
	require.Equal(t, int64(3), matched[0].RequestCurrentUsage)

	staleReq := now.Add(-time.Hour)
	matched2, err := gs.flushRateLimitDeltaBatch(ctx, db, []rateLimitDeltaRow{
		{ID: rl.ID, TokenDelta: 40, TokenLastReset: now, RequestDelta: 9, RequestLastReset: staleReq},
	})
	require.NoError(t, err)
	require.Len(t, matched2, 1)
	require.Equal(t, int64(100), matched2[0].TokenCurrentUsage)
	require.Equal(t, int64(3), matched2[0].RequestCurrentUsage, "stale request boundary must be ignored")
}

// TestVirtualKeyMissLoad_AndNegativeCache verifies GetVirtualKey loads a newly
// created key on demand, populates its customer/budget, and caches misses.
func TestVirtualKeyMissLoad_AndNegativeCache(t *testing.T) {
	ctx := context.Background()
	cs, cleanup := newSQLiteMultiInstanceStore(t)
	defer cleanup()
	logger := NewMockLogger()

	var queryCount atomic.Int64
	require.NoError(t, cs.DB().Callback().Query().After("gorm:query").Register("mi:count_vk_query", func(db *gorm.DB) {
		if db.Statement.Table == (configstoreTables.TableVirtualKey{}).TableName() {
			queryCount.Add(1)
		}
	}))

	store, err := NewLocalGovernanceStore(ctx, logger, cs, nil, nil, nil)
	require.NoError(t, err)

	// Missing key: queried once, then served from negative cache.
	queryCount.Store(0)
	vk, ok := store.GetVirtualKey(ctx, "sk-bf-missing-key")
	require.False(t, ok)
	require.Nil(t, vk)
	first := queryCount.Load()
	require.GreaterOrEqual(t, first, int64(1))

	vk, ok = store.GetVirtualKey(ctx, "sk-bf-missing-key")
	require.False(t, ok)
	require.Nil(t, vk)
	require.Equal(t, first, queryCount.Load(), "negative cache must prevent repeat DB lookups")

	// Create VK + customer + budget directly in DB (simulating another instance).
	now := time.Now().UTC().Truncate(time.Second)
	custBudget := buildBudgetWithUsage("vk-miss-cb", 50.0, 2.0, "1M")
	custBudget.CreatedAt, custBudget.UpdatedAt, custBudget.LastReset = now, now, now
	cust := &configstoreTables.TableCustomer{ID: "vk-miss-cust", Name: "miss-cust"}
	require.NoError(t, cs.CreateBudget(ctx, custBudget))
	require.NoError(t, cs.CreateCustomer(ctx, cust))
	custBudget.CustomerID = &cust.ID
	require.NoError(t, cs.DB().Session(&gorm.Session{SkipHooks: true}).Model(&configstoreTables.TableBudget{}).Where("id = ?", custBudget.ID).Update("customer_id", cust.ID).Error)

	isActive := true
	newVK := &configstoreTables.TableVirtualKey{
		ID:         "vk-miss-id",
		Name:       "miss-vk",
		Value:      *schemas.NewSecretVar("sk-bf-new-on-peer"),
		IsActive:   &isActive,
		CustomerID: &cust.ID,
	}
	require.NoError(t, cs.CreateVirtualKey(ctx, newVK))

	// Miss-load succeeds and hydrates customer + budget into memory.
	loaded, ok := store.GetVirtualKey(ctx, "sk-bf-new-on-peer")
	require.True(t, ok)
	require.NotNil(t, loaded)
	require.Equal(t, newVK.ID, loaded.ID)
	require.NotNil(t, store.LoadBudget(ctx, custBudget.ID))
}

// TestRefreshConfigFromDatabase_ConcurrentRaceFree exercises full config
// refresh concurrently with hot-path reads and usage bumps under -race.
func TestRefreshConfigFromDatabase_ConcurrentRaceFree(t *testing.T) {
	ctx := context.Background()
	cs, cleanup := newSQLiteMultiInstanceStore(t)
	defer cleanup()
	logger := NewMockLogger()

	now := time.Now().UTC().Truncate(time.Second)
	b := buildBudgetWithUsage("race-b", 1000.0, 1.0, "1M")
	b.CreatedAt, b.UpdatedAt, b.LastReset = now, now, now
	require.NoError(t, cs.CreateBudget(ctx, b))

	store, err := NewLocalGovernanceStore(ctx, logger, cs, nil, nil, nil)
	require.NoError(t, err)

	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(3)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				_ = store.BumpBudgetUsage(ctx, b.ID, 0.01)
			}
		}
	}()
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				_ = store.LoadBudget(ctx, b.ID)
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 5; i++ {
			require.NoError(t, store.RefreshConfigFromDatabase(ctx))
		}
		close(stop)
	}()
	wg.Wait()
	require.Greater(t, store.LoadBudget(ctx, b.ID).CurrentUsage, 1.0)
}
