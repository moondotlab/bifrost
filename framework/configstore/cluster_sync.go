package configstore

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/maximhq/bifrost/framework/postgresconn"
)

const (
	// maxClusterEventPayloadBytes stays safely under PostgreSQL's 8000-byte NOTIFY limit.
	maxClusterEventPayloadBytes = 7500

	clusterListenWaitTimeout = 30 * time.Second
	clusterListenPingTimeout = 5 * time.Second
)

var validNotifyChannelRe = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)

// ClusterSyncProvider is an optional capability implemented by Postgres-backed
// config stores to broadcast and receive governance reload notifications across
// OSS replicas via PostgreSQL LISTEN/NOTIFY.
type ClusterSyncProvider interface {
	PublishClusterEvent(ctx context.Context, channel string, payload string) error
	ListenClusterEvents(ctx context.Context, channel string, onEvent func(payload string), onReconnect func()) error
}

// PublishClusterEvent sends a NOTIFY message on channel via the runtime DB pool.
// It is a no-op on non-Postgres stores (SQLite).
func (s *RDBConfigStore) PublishClusterEvent(ctx context.Context, channel string, payload string) error {
	if s.listenDSN == "" {
		return nil
	}
	if !validNotifyChannelRe.MatchString(channel) {
		return fmt.Errorf("invalid notify channel name %q", channel)
	}
	if len(payload) > maxClusterEventPayloadBytes {
		return fmt.Errorf("notify payload exceeds %d bytes (%d)", maxClusterEventPayloadBytes, len(payload))
	}
	db := s.DB()
	if db == nil {
		return fmt.Errorf("config store database is not initialized")
	}
	if err := db.WithContext(ctx).Exec("SELECT pg_notify(?, ?)", channel, payload).Error; err != nil {
		return fmt.Errorf("failed to publish cluster event on %s: %w", channel, err)
	}
	return nil
}

// ListenClusterEvents maintains a dedicated pgx connection listening on channel
// until ctx is cancelled. Reconnects with bounded backoff on connection loss and
// invokes onReconnect after every re-established connection so missed events are
// reconciled. It returns nil immediately on non-Postgres stores (SQLite).
func (s *RDBConfigStore) ListenClusterEvents(ctx context.Context, channel string, onEvent func(payload string), onReconnect func()) error {
	if s.listenDSN == "" {
		return nil
	}
	if !validNotifyChannelRe.MatchString(channel) {
		return fmt.Errorf("invalid notify channel name %q", channel)
	}

	const (
		initialBackoff = time.Second
		maxBackoff     = 10 * time.Second
	)
	backoff := initialBackoff
	connectedOnce := false

	for ctx.Err() == nil {
		connCtx, cancelConn := context.WithTimeout(ctx, 10*time.Second)
		var conn *pgx.Conn
		var err error
		connectedViaPoolHelper := false
		if db := s.DB(); db != nil {
			if sqlDB, dbErr := db.DB(); dbErr == nil {
				if c, ok, cErr := postgresconn.ConnectUnpooled(connCtx, sqlDB); ok {
					conn, err = c, cErr
					connectedViaPoolHelper = true
				}
			}
		}
		if !connectedViaPoolHelper {
			conn, err = pgx.Connect(connCtx, s.listenDSN)
		}
		cancelConn()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			s.logger.Warn("cluster sync: failed to connect LISTEN session (%s), retrying in %s: %v", channel, backoff, err)
			if !sleepWithContext(ctx, backoff) {
				return nil
			}
			backoff = min(backoff*2, maxBackoff)
			continue
		}

		listenCtx, cancelListen := context.WithTimeout(ctx, 10*time.Second)
		_, err = conn.Exec(listenCtx, "LISTEN "+channel)
		cancelListen()
		if err != nil {
			closePgxConn(conn)
			if ctx.Err() != nil {
				return nil
			}
			s.logger.Warn("cluster sync: LISTEN %s failed, retrying in %s: %v", channel, backoff, err)
			if !sleepWithContext(ctx, backoff) {
				return nil
			}
			backoff = min(backoff*2, maxBackoff)
			continue
		}

		backoff = initialBackoff
		if connectedOnce && onReconnect != nil {
			s.logger.Info("cluster sync: reconnected to LISTEN %s; reconciling state", channel)
			onReconnect()
		} else {
			s.logger.Info("cluster sync: listening on PostgreSQL channel %s", channel)
		}
		connectedOnce = true

		for ctx.Err() == nil {
			waitCtx, cancelWait := context.WithTimeout(ctx, clusterListenWaitTimeout)
			notif, waitErr := conn.WaitForNotification(waitCtx)
			cancelWait()
			if waitErr == nil {
				if notif != nil && onEvent != nil {
					onEvent(notif.Payload)
				}
				continue
			}
			if ctx.Err() != nil {
				break
			}
			if errors.Is(waitErr, context.DeadlineExceeded) {
				pingCtx, cancelPing := context.WithTimeout(ctx, clusterListenPingTimeout)
				pingErr := conn.Ping(pingCtx)
				cancelPing()
				if pingErr == nil {
					continue
				}
				s.logger.Warn("cluster sync: LISTEN %s ping failed, reconnecting: %v", channel, pingErr)
				break
			}
			s.logger.Warn("cluster sync: LISTEN %s interrupted, reconnecting: %v", channel, waitErr)
			break
		}

		closePgxConn(conn)
		if ctx.Err() != nil {
			return nil
		}
		if !sleepWithContext(ctx, backoff) {
			return nil
		}
		backoff = min(backoff*2, maxBackoff)
	}
	return nil
}

// HasClusterSync reports whether this store is backed by PostgreSQL LISTEN/NOTIFY.
func (s *RDBConfigStore) HasClusterSync() bool {
	return s.listenDSN != ""
}

func closePgxConn(conn *pgx.Conn) {
	if conn == nil {
		return
	}
	closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = conn.Close(closeCtx)
}

func sleepWithContext(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
