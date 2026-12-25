package logstore

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
)

func TestHasChSelectiveBloomFilter(t *testing.T) {
	assert.False(t, hasChSelectiveBloomFilter(SearchFilters{}))
	assert.False(t, hasChSelectiveBloomFilter(SearchFilters{Models: []string{"deepseek-v4-pro"}}))
	assert.False(t, hasChSelectiveBloomFilter(SearchFilters{CustomerIDs: []string{"cust-1"}}))

	assert.True(t, hasChSelectiveBloomFilter(SearchFilters{VirtualKeyIDs: []string{"vk-1"}}))
	assert.True(t, hasChSelectiveBloomFilter(SearchFilters{UserIDs: []string{"u-1"}}))
	assert.True(t, hasChSelectiveBloomFilter(SearchFilters{SelectedKeyIDs: []string{"sk-1"}}))
	assert.True(t, hasChSelectiveBloomFilter(SearchFilters{AgentCorrelationID: "ac-1"}))
	assert.True(t, hasChSelectiveBloomFilter(SearchFilters{ParentRequestID: "pr-1"}))
	assert.True(t, hasChSelectiveBloomFilter(SearchFilters{RequestID: "req-1"}))
}

func TestApplyChBloomPrefilterSQL(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{DryRun: true})
	require.NoError(t, err)

	start := time.Date(2026, 12, 18, 0, 0, 0, 0, time.UTC)
	end := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)

	stmt := applyChBloomPrefilter(db.Model(&Log{}), SearchFilters{
		VirtualKeyIDs: []string{"vk-1"},
		StartTime:     &start,
		EndTime:       &end,
	}).Distinct("id", "timestamp").Limit(chSearchCandidateLimit + 1).Find(&[]chLogKey{}).Statement

	sql := stmt.SQL.String()
	assert.Contains(t, sql, "virtual_key_id IN")
	assert.Contains(t, sql, "timestamp >=")
	assert.Contains(t, sql, "timestamp <=")
	assert.NotContains(t, sql, "customer_id")

	// RequestID lookup skips time bounds, matching RDBLogStore.applyFilters.
	reqStmt := applyChBloomPrefilter(db.Model(&Log{}), SearchFilters{
		RequestID:     "req-123",
		VirtualKeyIDs: []string{"vk-1"},
		StartTime:     &start,
		EndTime:       &end,
	}).Find(&[]chLogKey{}).Statement
	assert.Contains(t, reqStmt.SQL.String(), "id =")
	assert.NotContains(t, reqStmt.SQL.String(), "timestamp >=")
	assert.NotContains(t, reqStmt.SQL.String(), "timestamp <=")
}

func TestChCandidateBounds(t *testing.T) {
	ids, loMs, hiMs := chCandidateBounds(nil)
	assert.Nil(t, ids)
	assert.Zero(t, loMs)
	assert.Zero(t, hiMs)

	t1 := time.Date(2026, 12, 20, 10, 0, 0, 100_000_000, time.UTC)
	t2 := time.Date(2026, 12, 22, 12, 0, 0, 250_000_000, time.UTC)
	ids, loMs, hiMs = chCandidateBounds([]chLogKey{
		{ID: "b", Timestamp: t2},
		{ID: "a", Timestamp: t1},
		{ID: "b", Timestamp: t2},
	})
	assert.Equal(t, []string{"b", "a"}, ids)
	assert.Equal(t, t1.UnixMilli(), loMs)
	assert.Equal(t, t2.UnixMilli()+1, hiMs)
}

func TestChReorderLogsByKey(t *testing.T) {
	keys := []chLogKey{{ID: "third"}, {ID: "missing"}, {ID: "first"}, {ID: "second"}}
	hydrated := []Log{{ID: "first"}, {ID: "second"}, {ID: "third"}}
	ordered := chReorderLogsByKey(keys, hydrated)
	require.Len(t, ordered, 3)
	assert.Equal(t, "third", ordered[0].ID)
	assert.Equal(t, "first", ordered[1].ID)
	assert.Equal(t, "second", ordered[2].ID)
	assert.Empty(t, chReorderLogsByKey(nil, hydrated))
	assert.Empty(t, chReorderLogsByKey(keys, nil))
}
