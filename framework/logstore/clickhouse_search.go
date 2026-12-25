package logstore

import (
	"context"
	"errors"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"golang.org/x/sync/errgroup"
	"gorm.io/gorm"
)

// chSearchCandidateLimit caps how many candidate (id, timestamp) pairs the
// final=0 bloom-filter pre-filter binds back into the FINAL SearchLogs query.
// High-volume keys exceeding this cap fall back to the un-narrowed window while
// still benefiting from two-phase late materialization.
const chSearchCandidateLimit = 10000

type chLogKey struct {
	ID        string    `gorm:"column:id"`
	Timestamp time.Time `gorm:"column:timestamp"`
}

// hasChSelectiveBloomFilter reports whether filters carries at least one
// scalar column backed by a ClickHouse bloom_filter skip index on logs
// (clickhousemigrate.go). Under connection-level final=1, ClickHouse ignores
// skip indexes on mutable columns, so SearchLogs pre-filters with final=0
// using these predicates first (matching withChildAggregates).
func hasChSelectiveBloomFilter(filters SearchFilters) bool {
	return filters.RequestID != "" ||
		len(filters.VirtualKeyIDs) > 0 ||
		len(filters.UserIDs) > 0 ||
		len(filters.SelectedKeyIDs) > 0 ||
		filters.AgentCorrelationID != "" ||
		filters.ParentRequestID != ""
}

// applyChBloomPrefilter applies only bloom-indexed scalar predicates and
// time-window bounds for the final=0 over-matching candidate scan.
func applyChBloomPrefilter(db *gorm.DB, filters SearchFilters) *gorm.DB {
	if filters.RequestID != "" {
		return db.Where("id = ?", filters.RequestID)
	}
	if len(filters.VirtualKeyIDs) > 0 {
		db = db.Where("virtual_key_id IN ?", filters.VirtualKeyIDs)
	}
	if len(filters.UserIDs) > 0 {
		db = db.Where("user_id IN ?", filters.UserIDs)
	}
	if len(filters.SelectedKeyIDs) > 0 {
		db = db.Where("selected_key_id IN ?", filters.SelectedKeyIDs)
	}
	if filters.AgentCorrelationID != "" {
		db = db.Where("agent_correlation_id = ?", filters.AgentCorrelationID)
	}
	if filters.ParentRequestID != "" {
		db = db.Where("parent_request_id = ? AND id <> parent_request_id", filters.ParentRequestID)
	}
	if filters.StartTime != nil {
		placeholder, arg := timestampBound("clickhouse", *filters.StartTime, lowerTimeBound)
		db = db.Where("timestamp >= "+placeholder, arg)
	}
	if filters.EndTime != nil {
		placeholder, arg := timestampBound("clickhouse", *filters.EndTime, upperTimeBound)
		db = db.Where("timestamp <= "+placeholder, arg)
	}
	return db
}

// chCandidateBounds extracts unique candidate IDs and the inclusive epoch-ms
// range covering every row timestamp (+1 ms upper slack for sub-ms precision).
func chCandidateBounds(rows []chLogKey) (ids []string, loMs int64, hiMs int64) {
	if len(rows) == 0 {
		return nil, 0, 0
	}
	seen := make(map[string]struct{}, len(rows))
	ids = make([]string, 0, len(rows))
	lo, hi := rows[0].Timestamp, rows[0].Timestamp
	for _, row := range rows {
		if _, ok := seen[row.ID]; !ok {
			seen[row.ID] = struct{}{}
			ids = append(ids, row.ID)
		}
		if row.Timestamp.Before(lo) {
			lo = row.Timestamp
		}
		if row.Timestamp.After(hi) {
			hi = row.Timestamp
		}
	}
	return ids, lo.UnixMilli(), hi.UnixMilli() + 1
}

// chReorderLogsByKey orders hydrated rows to match the exact sequence returned
// by the Phase 1 key query, skipping any ID that disappeared between phases.
func chReorderLogsByKey(keys []chLogKey, hydrated []Log) []Log {
	if len(keys) == 0 || len(hydrated) == 0 {
		return []Log{}
	}
	byID := make(map[string]Log, len(hydrated))
	for _, row := range hydrated {
		byID[row.ID] = row
	}
	ordered := make([]Log, 0, len(hydrated))
	for _, key := range keys {
		if row, ok := byID[key.ID]; ok {
			ordered = append(ordered, row)
		}
	}
	return ordered
}

// SearchLogs overrides RDBLogStore.SearchLogs on ClickHouse with two optimizations:
//
//  1. Bounded final=0 bloom-filter candidate pre-filter: when a selective
//     owner/id predicate is present, find matching immutable (id, timestamp)
//     keys without FINAL first so bloom_filter skip indexes prune irrelevant
//     granules, then feed those keys back under idLookupContext (final=1 with
//     use_skip_indexes_if_final=1 restricted to id). Zero candidates return
//     immediately without running COUNT(*) or scanning wide payload columns.
//  2. Two-phase late materialization: Phase 1 selects only (id, timestamp)
//     under ORDER BY / LIMIT / OFFSET so ReplacingMergeTree FINAL does not
//     merge wide payload columns for discarded rows; Phase 2 hydrates
//     listSelectColumns() only for the page's <= limit IDs.
func (s *ClickHouseLogStore) SearchLogs(ctx context.Context, filters SearchFilters, pagination PaginationOptions) (*SearchResult, error) {
	orderClause := logsOrderClause(pagination.SortBy, pagination.Order)
	limit := pagination.Limit
	if limit <= 0 || limit > defaultMaxSearchLimit {
		limit = defaultMaxSearchLimit
	}
	pagination.Limit = limit

	var narrow func(*gorm.DB) *gorm.DB
	queryCtx := ctx

	if filters.ContentSearch == "" && hasChSelectiveBloomFilter(filters) {
		noFinal := clickhouse.Context(ctx, clickhouse.WithSettings(clickhouse.Settings{"final": 0}))
		var candidates []chLogKey
		err := applyChBloomPrefilter(s.db.WithContext(noFinal).Model(&Log{}), filters).
			Distinct("id", "timestamp").
			Limit(chSearchCandidateLimit + 1).
			Scan(&candidates).Error
		if err != nil {
			s.logger.Warn("logstore: clickhouse bloom prefilter unavailable, falling back to full scan: %v", err)
		} else if len(candidates) == 0 {
			hasLogs, hasErr := s.HasLogs(ctx)
			if hasErr != nil {
				return nil, hasErr
			}
			pagination.TotalCount = 0
			return &SearchResult{
				Logs:       []Log{},
				Pagination: pagination,
				Stats:      SearchStats{TotalRequests: 0},
				HasLogs:    hasLogs,
			}, nil
		} else if len(candidates) <= chSearchCandidateLimit {
			ids, loMs, hiMs := chCandidateBounds(candidates)
			narrow = func(db *gorm.DB) *gorm.DB {
				return db.Where("id IN ?", ids).
					Where("timestamp BETWEEN fromUnixTimestamp64Milli(?) AND fromUnixTimestamp64Milli(?)", loMs, hiMs)
			}
			queryCtx = s.idLookupContext(ctx)
		}
	}

	var totalCount int64
	var pageKeys []chLogKey
	g, gCtx := errgroup.WithContext(queryCtx)

	if !pagination.SkipCount {
		g.Go(func() error {
			countQuery := s.scopedLogsDB(gCtx).Model(&Log{})
			countQuery = s.applyFilters(countQuery, filters)
			if narrow != nil {
				countQuery = narrow(countQuery)
			}
			return countQuery.Count(&totalCount).Error
		})
	}

	g.Go(func() error {
		dataQuery := s.scopedLogsDB(gCtx).Model(&Log{})
		dataQuery = s.applyFilters(dataQuery, filters)
		if narrow != nil {
			dataQuery = narrow(dataQuery)
		}
		dataQuery = applyKeysetCursor(dataQuery, s.db.Dialector.Name(), pagination)
		dataQuery = dataQuery.Order(orderClause).Select("id, timestamp").Limit(limit)
		if pagination.Offset > 0 {
			dataQuery = dataQuery.Offset(pagination.Offset)
		}
		err := dataQuery.Find(&pageKeys).Error
		if err != nil && errors.Is(err, gorm.ErrRecordNotFound) {
			return nil
		}
		return err
	})

	if err := g.Wait(); err != nil {
		return nil, err
	}

	var logs []Log
	if len(pageKeys) > 0 {
		pageIDs, pageLoMs, pageHiMs := chCandidateBounds(pageKeys)
		var hydrated []Log
		if err := s.scopedLogsDB(s.idLookupContext(ctx)).Model(&Log{}).
			Where("id IN ?", pageIDs).
			Where("timestamp BETWEEN fromUnixTimestamp64Milli(?) AND fromUnixTimestamp64Milli(?)", pageLoMs, pageHiMs).
			Select(s.listSelectColumns()).
			Find(&hydrated).Error; err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, err
		}
		logs = chReorderLogsByKey(pageKeys, hydrated)
	} else {
		logs = []Log{}
	}

	if filters.RootsOnly {
		if err := s.attachChildAggregates(ctx, logs, filters); err != nil {
			return nil, err
		}
	}
	if filters.SessionGroupingActive() {
		if err := s.attachSessionAggregates(ctx, logs, filters); err != nil {
			return nil, err
		}
	}

	hasLogs := len(logs) > 0
	if !hasLogs {
		var err error
		hasLogs, err = s.HasLogs(ctx)
		if err != nil {
			return nil, err
		}
	}

	pagination.TotalCount = totalCount
	return &SearchResult{
		Logs:       logs,
		Pagination: pagination,
		Stats: SearchStats{
			TotalRequests: totalCount,
		},
		HasLogs: hasLogs,
	}, nil
}
