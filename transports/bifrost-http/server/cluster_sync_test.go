package server

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/maximhq/bifrost/framework/configstore"
	"github.com/maximhq/bifrost/transports/v2/bifrost-http/lib"
	"github.com/stretchr/testify/require"
)

type fakeClusterConfigStore struct {
	configstore.ConfigStore
	published []string
}

func (f *fakeClusterConfigStore) HasClusterSync() bool { return true }

func (f *fakeClusterConfigStore) PublishClusterEvent(_ context.Context, _ string, payload string) error {
	f.published = append(f.published, payload)
	return nil
}

func (f *fakeClusterConfigStore) ListenClusterEvents(context.Context, string, func(string), func()) error {
	return nil
}

func TestClusterSync_PublishSkipsRemoteContext(t *testing.T) {
	store := &fakeClusterConfigStore{}
	srv := &BifrostHTTPServer{
		nodeID: "node-a",
		Config: &lib.Config{ConfigStore: store},
	}

	srv.publishClusterSyncEvent(context.Background(), clusterSyncEvent{Kind: "customer", ID: "c1", Op: "reload"})
	require.Len(t, store.published, 1)

	var evt clusterSyncEvent
	require.NoError(t, json.Unmarshal([]byte(store.published[0]), &evt))
	require.Equal(t, "node-a", evt.OriginNodeID)
	require.Equal(t, "customer", evt.Kind)
	require.Equal(t, "c1", evt.ID)
	require.Equal(t, "reload", evt.Op)

	// Re-emitting inside a remote-sync context must be suppressed to avoid loops.
	srv.publishClusterSyncEvent(withRemoteClusterSync(context.Background()), clusterSyncEvent{Kind: "customer", ID: "c1", Op: "reload"})
	require.Len(t, store.published, 1)
}

func TestClusterSync_LargePayloadFallsBackToGovernanceAll(t *testing.T) {
	store := &fakeClusterConfigStore{}
	srv := &BifrostHTTPServer{
		nodeID: "node-a",
		Config: &lib.Config{ConfigStore: store},
	}
	ids := make([]string, 500)
	for i := range ids {
		ids[i] = "vk-long-identifier-0123456789abcdef"
	}
	srv.publishClusterSyncEvent(context.Background(), clusterSyncEvent{Kind: "vks", IDs: ids, Op: "reload"})
	require.Len(t, store.published, 1)

	var evt clusterSyncEvent
	require.NoError(t, json.Unmarshal([]byte(store.published[0]), &evt))
	require.Equal(t, "governance_all", evt.Kind)
	require.Equal(t, "reload", evt.Op)
	require.Empty(t, evt.IDs)
}

func TestClusterSync_IgnoresSelfOriginEvents(t *testing.T) {
	srv := &BifrostHTTPServer{nodeID: "node-a"}
	payload, err := json.Marshal(clusterSyncEvent{OriginNodeID: "node-a", Kind: "customer", ID: "c1", Op: "reload"})
	require.NoError(t, err)
	// Must return cleanly without attempting to read Config/ConfigStore.
	srv.handleClusterSyncPayload(string(payload))
}
