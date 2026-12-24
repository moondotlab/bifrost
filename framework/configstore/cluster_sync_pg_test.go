package configstore

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/postgresconn"
	"github.com/stretchr/testify/require"
)

func TestClusterSync_PostgresListenNotifyRoundTrip(t *testing.T) {
	host := os.Getenv("BIFROST_TEST_PG_HOST")
	if host == "" {
		host = "localhost"
	}
	port := os.Getenv("BIFROST_TEST_PG_PORT")
	if port == "" {
		port = "5432"
	}
	cfg := &postgresconn.Config{
		Host:     schemas.NewSecretVar(host),
		Port:     schemas.NewSecretVar(port),
		User:     schemas.NewSecretVar("bifrost"),
		Password: schemas.NewSecretVar("bifrost_password"),
		DBName:   schemas.NewSecretVar("bifrost"),
		SSLMode:  schemas.NewSecretVar("disable"),
	}
	store, err := NewConfigStore(context.Background(), &Config{
		Enabled: true,
		Type:    ConfigStoreTypePostgres,
		Config:  cfg,
	}, &mockLogger{})
	if err != nil {
		t.Skipf("local Postgres unavailable: %v", err)
	}
	t.Cleanup(func() { _ = store.Close(context.Background()) })

	provider, ok := store.(ClusterSyncProvider)
	require.True(t, ok, "Postgres ConfigStore must implement ClusterSyncProvider")

	channel := fmt.Sprintf("bifrost_test_sync_%d", time.Now().UnixNano())
	received := make(chan string, 1)

	listenCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = provider.ListenClusterEvents(listenCtx, channel, func(payload string) {
			select {
			case received <- payload:
			default:
			}
		}, nil)
	}()

	// Retry publish briefly while LISTEN connects.
	want := `{"n":"node-a","k":"customer","id":"c1","op":"reload"}`
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		require.NoError(t, provider.PublishClusterEvent(context.Background(), channel, want))
		select {
		case got := <-received:
			require.Equal(t, want, got)
			cancel()
			<-done
			return
		case <-time.After(100 * time.Millisecond):
		}
	}
	cancel()
	<-done
	t.Fatal("timed out waiting for PostgreSQL LISTEN/NOTIFY payload")
}
