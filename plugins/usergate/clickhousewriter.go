package usergate

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"regexp"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/maximhq/bifrost/core/schemas"
)

var clickHouseIdentRe = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

// UsageEvent is a compact, fixed-shape record emitted once per completed request.
// It contains zero payload bodies or unbounded slices.
type UsageEvent struct {
	Timestamp        time.Time
	RequestID        string
	UserID           string
	Tier             string
	Provider         string
	Model            string
	RequestType      string
	Status           string
	ErrorType        string
	StatusCode       uint16
	InputTokens      uint32
	OutputTokens     uint32
	CacheReadTokens  uint32
	CacheWriteTokens uint32
	CostMicros       int64
	ReservedMicros   int64
	LatencyMs        uint32
	IsStream         bool
}

// UsageSink receives UsageEvents asynchronously without blocking the inference hot path.
type UsageSink interface {
	Enqueue(ev UsageEvent) bool
	Dropped() uint64
	Close(ctx context.Context) error
}

type batchFlusher func(ctx context.Context, batch []UsageEvent) error

// BatchUsageSink buffers UsageEvents in a bounded channel and flushes them in batches
// on size threshold or ticker interval. Memory is bounded by QueueCapacity * sizeof(UsageEvent).
type BatchUsageSink struct {
	ch            chan UsageEvent
	batchSize     int
	flushInterval time.Duration
	writeTimeout  time.Duration
	flusher       batchFlusher
	onClose       func() error
	logger        schemas.Logger

	mu        sync.RWMutex
	closed    bool
	dropped   atomic.Uint64
	done      chan struct{}
	closeOnce sync.Once
}

func newBatchUsageSink(queueCap, batchSize int, flushInterval, writeTimeout time.Duration, flusher batchFlusher, logger schemas.Logger) *BatchUsageSink {
	if queueCap <= 0 {
		queueCap = defaultClickHouseQueueCap
	}
	if batchSize <= 0 {
		batchSize = defaultClickHouseBatchSize
	}
	if batchSize > queueCap {
		batchSize = queueCap
	}
	if flushInterval <= 0 {
		flushInterval = defaultClickHouseFlushIntMs * time.Millisecond
	}
	if writeTimeout <= 0 {
		writeTimeout = defaultClickHouseWriteTimeoutMs * time.Millisecond
	}
	s := &BatchUsageSink{
		ch:            make(chan UsageEvent, queueCap),
		batchSize:     batchSize,
		flushInterval: flushInterval,
		writeTimeout:  writeTimeout,
		flusher:       flusher,
		logger:        logger,
		done:          make(chan struct{}),
	}
	go s.run()
	return s
}

// Enqueue attempts a non-blocking enqueue. Returns false and increments Dropped when full or closed.
func (s *BatchUsageSink) Enqueue(ev UsageEvent) bool {
	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		s.dropped.Add(1)
		return false
	}
	select {
	case s.ch <- ev:
		s.mu.RUnlock()
		return true
	default:
		s.mu.RUnlock()
		s.dropped.Add(1)
		return false
	}
}

// Dropped returns the total number of events dropped due to queue saturation or post-close calls.
func (s *BatchUsageSink) Dropped() uint64 {
	return s.dropped.Load()
}

func (s *BatchUsageSink) run() {
	defer close(s.done)

	ticker := time.NewTicker(s.flushInterval)
	defer ticker.Stop()

	batch := make([]UsageEvent, 0, s.batchSize)
	flush := func() {
		if len(batch) == 0 {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), s.writeTimeout)
		err := s.flusher(ctx, batch)
		cancel()
		if err != nil && s.logger != nil {
			s.logger.Warn("usergate: usage batch flush failed (%d events): %v", len(batch), err)
		}
		clear(batch)
		batch = batch[:0]
	}

	for {
		select {
		case ev, ok := <-s.ch:
			if !ok {
				flush()
				return
			}
			batch = append(batch, ev)
			if len(batch) >= s.batchSize {
				flush()
			}
		case <-ticker.C:
			flush()
		}
	}
}

// Close stops accepting new events and waits up to ctx for buffered events to drain and flush.
func (s *BatchUsageSink) Close(ctx context.Context) error {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		close(s.ch)
		s.mu.Unlock()
	})
	select {
	case <-s.done:
		if s.onClose != nil {
			return s.onClose()
		}
		return nil
	case <-ctx.Done():
		if s.onClose != nil {
			_ = s.onClose()
		}
		return ctx.Err()
	}
}

// NewClickHouseSink opens a native ClickHouse connection, optionally creates the target
// MergeTree table, and starts a bounded async BatchUsageSink.
func NewClickHouseSink(ctx context.Context, cfg ClickHouseConfig, logger schemas.Logger) (*BatchUsageSink, error) {
	if !clickHouseIdentRe.MatchString(cfg.Database) {
		return nil, fmt.Errorf("usergate: invalid clickhouse database identifier %q", cfg.Database)
	}
	if !clickHouseIdentRe.MatchString(cfg.Table) {
		return nil, fmt.Errorf("usergate: invalid clickhouse table identifier %q", cfg.Table)
	}
	if len(cfg.Addrs) == 0 {
		return nil, errors.New("usergate: clickhouse addrs is empty")
	}

	opts := &clickhouse.Options{
		Addr: cfg.Addrs,
		Auth: clickhouse.Auth{
			Database: cfg.Database,
			Username: secretVal(cfg.Username),
			Password: secretVal(cfg.Password),
		},
		DialTimeout: time.Duration(cfg.DialTimeoutMs) * time.Millisecond,
	}
	if cfg.Secure {
		opts.TLS = &tls.Config{
			MinVersion:         tls.VersionTLS12,
			InsecureSkipVerify: cfg.TLSInsecureSkipVerify,
		}
	}

	conn, err := clickhouse.Open(opts)
	if err != nil {
		return nil, fmt.Errorf("usergate: clickhouse open failed: %w", err)
	}
	pingCtx, cancel := context.WithTimeout(ctx, opts.DialTimeout)
	defer cancel()
	if err := conn.Ping(pingCtx); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("usergate: clickhouse ping failed: %w", err)
	}

	if cfg.AutoCreateTable == nil || *cfg.AutoCreateTable {
		ddl := buildCreateUsageTableDDL(cfg.Database, cfg.Table, cfg.RetentionDays)
		execCtx, execCancel := context.WithTimeout(ctx, opts.DialTimeout)
		defer execCancel()
		if err := conn.Exec(execCtx, ddl); err != nil {
			_ = conn.Close()
			return nil, fmt.Errorf("usergate: clickhouse create table failed: %w", err)
		}
	}

	insertSQL := fmt.Sprintf(
		"INSERT INTO %s.%s (timestamp, request_id, user_id, tier, provider, model, request_type, status, error_type, status_code, input_tokens, output_tokens, cache_read_tokens, cache_write_tokens, cost_micros, reserved_micros, latency_ms, is_stream)",
		cfg.Database, cfg.Table,
	)

	flusher := func(fctx context.Context, batch []UsageEvent) error {
		return sendClickHouseBatch(fctx, conn, insertSQL, batch)
	}
	sink := newBatchUsageSink(
		cfg.QueueCapacity,
		cfg.BatchSize,
		time.Duration(cfg.FlushIntervalMs)*time.Millisecond,
		time.Duration(cfg.WriteTimeoutMs)*time.Millisecond,
		flusher,
		logger,
	)
	sink.onClose = conn.Close
	return sink, nil
}

func buildCreateUsageTableDDL(database, table string, retentionDays int) string {
	if retentionDays <= 0 {
		retentionDays = defaultClickHouseRetentionDay
	}
	return fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.%s (
		timestamp DateTime64(3, 'UTC'),
		request_id String,
		user_id String,
		tier LowCardinality(String),
		provider LowCardinality(String),
		model LowCardinality(String),
		request_type LowCardinality(String),
		status LowCardinality(String),
		error_type LowCardinality(String),
		status_code UInt16,
		input_tokens UInt32,
		output_tokens UInt32,
		cache_read_tokens UInt32,
		cache_write_tokens UInt32,
		cost_micros Int64,
		reserved_micros Int64,
		latency_ms UInt32,
		is_stream Bool
	) ENGINE = MergeTree()
	PARTITION BY toYYYYMM(timestamp)
	ORDER BY (user_id, timestamp, request_id)
	TTL toDateTime(timestamp) + INTERVAL %d DAY`, database, table, retentionDays)
}

func sendClickHouseBatch(ctx context.Context, conn driver.Conn, insertSQL string, events []UsageEvent) error {
	batch, err := conn.PrepareBatch(ctx, insertSQL)
	if err != nil {
		return err
	}
	for i := range events {
		ev := &events[i]
		if err := batch.Append(
			ev.Timestamp,
			ev.RequestID,
			ev.UserID,
			ev.Tier,
			ev.Provider,
			ev.Model,
			ev.RequestType,
			ev.Status,
			ev.ErrorType,
			ev.StatusCode,
			ev.InputTokens,
			ev.OutputTokens,
			ev.CacheReadTokens,
			ev.CacheWriteTokens,
			ev.CostMicros,
			ev.ReservedMicros,
			ev.LatencyMs,
			ev.IsStream,
		); err != nil {
			return err
		}
	}
	return batch.Send()
}
