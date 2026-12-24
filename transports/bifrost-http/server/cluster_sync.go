package server

import (
	"context"
	"encoding/json"
	"time"

	"github.com/google/uuid"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/configstore"
	"github.com/maximhq/bifrost/transports/v2/bifrost-http/handlers"
)

const (
	clusterSyncChannel           = "bifrost_governance_sync"
	clusterSyncMaxPayloadBytes   = 7000
	clusterSyncPublishTimeout    = 2 * time.Second
	clusterSyncDispatchTimeout   = 30 * time.Second
	clusterSyncReconcileInterval = 60 * time.Second
)

type remoteClusterSyncContextKey struct{}

// withRemoteClusterSync marks ctx as originating from a remote cluster event so
// applying it locally never re-broadcasts back onto PostgreSQL NOTIFY.
func withRemoteClusterSync(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, remoteClusterSyncContextKey{}, true)
}

func isRemoteClusterSync(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(remoteClusterSyncContextKey{}).(bool)
	return v
}

type clusterSyncEvent struct {
	OriginNodeID string   `json:"n"`
	Kind         string   `json:"k"`
	ID           string   `json:"id,omitempty"`
	IDs          []string `json:"ids,omitempty"`
	Op           string   `json:"op"` // "reload", "remove", "reset"
	IsNew        bool     `json:"is_new,omitempty"`
	OwnerKind    string   `json:"ok,omitempty"`
	OwnerID      string   `json:"oid,omitempty"`
}

type governanceRefresher interface {
	RefreshConfigFromDatabase(ctx context.Context) error
}

type budgetIDSyncer interface {
	SyncBudgetsByID(ctx context.Context, budgetIDs []string) error
}

type postgresClusterSyncChecker interface {
	HasClusterSync() bool
}

// publishClusterSyncEvent broadcasts a committed governance/config mutation to
// peer replicas over PostgreSQL NOTIFY. Failures are logged and never fail the
// originating HTTP request.
func (s *BifrostHTTPServer) publishClusterSyncEvent(ctx context.Context, evt clusterSyncEvent) {
	if isRemoteClusterSync(ctx) || s.Config == nil || s.Config.ConfigStore == nil {
		return
	}
	provider, ok := s.Config.ConfigStore.(configstore.ClusterSyncProvider)
	if !ok {
		return
	}
	if checker, ok := s.Config.ConfigStore.(postgresClusterSyncChecker); ok && !checker.HasClusterSync() {
		return
	}
	if s.nodeID == "" {
		s.nodeID = uuid.NewString()
	}
	evt.OriginNodeID = s.nodeID
	payload, err := json.Marshal(evt)
	if err != nil {
		logger.Warn("cluster sync: failed to marshal event %s/%s: %v", evt.Kind, evt.Op, err)
		return
	}
	if len(payload) > clusterSyncMaxPayloadBytes {
		fallback, marshalErr := json.Marshal(clusterSyncEvent{
			OriginNodeID: s.nodeID,
			Kind:         "governance_all",
			Op:           "reload",
		})
		if marshalErr != nil {
			logger.Warn("cluster sync: failed to marshal fallback event: %v", marshalErr)
			return
		}
		payload = fallback
	}
	pubCtx, cancel := context.WithTimeout(context.Background(), clusterSyncPublishTimeout)
	defer cancel()
	if err := provider.PublishClusterEvent(pubCtx, clusterSyncChannel, string(payload)); err != nil {
		logger.Warn("cluster sync: failed to publish %s/%s event: %v", evt.Kind, evt.Op, err)
	}
}

// startClusterSync starts the PostgreSQL LISTEN/NOTIFY listener and periodic
// reconciliation safety net on OSS Postgres deployments.
func (s *BifrostHTTPServer) startClusterSync(ctx context.Context) {
	if s.Config == nil || s.Config.ConfigStore == nil {
		return
	}
	// Enterprise deployments run their own gossip coordinator.
	if ctx != nil && ctx.Value(schemas.BifrostContextKeyIsEnterprise) != nil {
		return
	}
	provider, ok := s.Config.ConfigStore.(configstore.ClusterSyncProvider)
	if !ok {
		return
	}
	if checker, ok := s.Config.ConfigStore.(postgresClusterSyncChecker); ok && !checker.HasClusterSync() {
		return
	}
	if s.nodeID == "" {
		s.nodeID = uuid.NewString()
	}
	baseCtx := ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	syncCtx, cancel := context.WithCancel(baseCtx)
	s.clusterSyncCancel = cancel

	s.clusterSyncWg.Add(2)
	go func() {
		defer s.clusterSyncWg.Done()
		if err := provider.ListenClusterEvents(syncCtx, clusterSyncChannel, s.handleClusterSyncPayload, s.handleClusterSyncReconnect); err != nil && syncCtx.Err() == nil {
			logger.Warn("cluster sync: listener exited: %v", err)
		}
	}()
	go func() {
		defer s.clusterSyncWg.Done()
		ticker := time.NewTicker(clusterSyncReconcileInterval)
		defer ticker.Stop()
		for {
			select {
			case <-syncCtx.Done():
				return
			case <-ticker.C:
				s.handleClusterSyncReconnect()
			}
		}
	}()
}

// stopClusterSync cancels and waits for cluster sync background goroutines.
func (s *BifrostHTTPServer) stopClusterSync() {
	if s.clusterSyncCancel != nil {
		s.clusterSyncCancel()
	}
	s.clusterSyncWg.Wait()
}

// handleClusterSyncReconnect runs a concurrency-safe full refresh of governance
// configuration and usage baselines to recover from any missed notifications.
func (s *BifrostHTTPServer) handleClusterSyncReconnect() {
	governancePlugin, err := s.getGovernancePlugin()
	if err != nil {
		return
	}
	refresher, ok := governancePlugin.GetGovernanceStore().(governanceRefresher)
	if !ok {
		return
	}
	rCtx, cancel := context.WithTimeout(withRemoteClusterSync(s.backgroundCtx()), clusterSyncDispatchTimeout)
	defer cancel()
	if err := refresher.RefreshConfigFromDatabase(rCtx); err != nil {
		logger.Warn("cluster sync: reconciliation refresh failed: %v", err)
	}
}

// handleClusterSyncPayload applies one remote cluster notification locally.
func (s *BifrostHTTPServer) handleClusterSyncPayload(payload string) {
	var evt clusterSyncEvent
	if err := json.Unmarshal([]byte(payload), &evt); err != nil {
		logger.Warn("cluster sync: ignoring malformed payload: %v", err)
		return
	}
	if evt.OriginNodeID == s.nodeID {
		return
	}
	rCtx, cancel := context.WithTimeout(withRemoteClusterSync(s.backgroundCtx()), clusterSyncDispatchTimeout)
	defer cancel()

	var err error
	switch evt.Kind {
	case "customer":
		if evt.Op == "remove" {
			err = s.RemoveCustomer(rCtx, evt.ID)
		} else {
			_, err = s.ReloadCustomer(rCtx, evt.ID)
		}
	case "team":
		if evt.Op == "remove" {
			err = s.RemoveTeam(rCtx, evt.ID)
		} else {
			_, err = s.ReloadTeam(rCtx, evt.ID)
		}
	case "vk":
		if evt.Op == "remove" {
			err = s.RemoveVirtualKey(rCtx, evt.ID)
		} else {
			_, err = s.ReloadVirtualKey(rCtx, evt.ID)
		}
	case "vks":
		err = s.ReloadVirtualKeys(rCtx, evt.IDs)
	case "budget_reset":
		// Pull authoritative DB reset_gen/current_usage rather than blindly
		// incrementing ResetGen and zeroing spend that may already have accrued
		// after a pull-based sync observed the reset.
		if governancePlugin, gErr := s.getGovernancePlugin(); gErr == nil {
			if syncer, ok := governancePlugin.GetGovernanceStore().(budgetIDSyncer); ok {
				err = syncer.SyncBudgetsByID(rCtx, evt.IDs)
				break
			}
		}
		err = s.ResetBudgetUsageInMemory(rCtx, handlers.BudgetUsageResetOwner{
			Kind: evt.OwnerKind,
			ID:   evt.OwnerID,
		}, evt.IDs)
	case "model_config":
		if evt.Op == "remove" {
			err = s.RemoveModelConfig(rCtx, evt.ID)
		} else {
			_, err = s.ReloadModelConfig(rCtx, evt.ID)
		}
	case "provider":
		if evt.Op == "remove" {
			err = s.RemoveProvider(rCtx, schemas.ModelProvider(evt.ID))
		} else {
			_, err = s.ReloadProvider(rCtx, schemas.ModelProvider(evt.ID), evt.IsNew)
		}
	case "routing_rule":
		if evt.Op == "remove" {
			err = s.RemoveRoutingRule(rCtx, evt.ID)
		} else {
			err = s.ReloadRoutingRule(rCtx, evt.ID)
		}
	case "client_config":
		err = s.ReloadClientConfigFromConfigStore(rCtx)
	case "governance_all":
		s.handleClusterSyncReconnect()
	default:
		logger.Debug("cluster sync: ignoring unknown event kind %q", evt.Kind)
	}
	if err != nil {
		logger.Warn("cluster sync: failed to apply remote event %s/%s (id=%s): %v", evt.Kind, evt.Op, evt.ID, err)
	}
}
