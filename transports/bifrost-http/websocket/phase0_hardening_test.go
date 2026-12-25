package websocket

import (
	"testing"

	"github.com/maximhq/bifrost/core/schemas"
	"github.com/stretchr/testify/assert"
)

func TestPoolReturnClosedConnReleasesInFlightExactlyOnce(t *testing.T) {
	p := NewPool(&schemas.WSPoolConfig{
		MaxTotalConnections: 1,
		MaxIdlePerKey:       1,
	})
	defer p.Close()

	// Simulate an already-closed in-flight connection.
	conn := &UpstreamConn{
		provider: schemas.OpenAI,
		keyID:    "k1",
		endpoint: "wss://example.com",
	}
	conn.closed.Store(true)

	p.mu.Lock()
	p.inFlight = 1
	p.mu.Unlock()

	p.Return(conn)
	p.mu.Lock()
	assert.Equal(t, 0, p.inFlight)
	p.mu.Unlock()

	// Second Return / Discard must not underflow inFlight.
	p.Return(conn)
	p.Discard(conn)
	p.mu.Lock()
	assert.Equal(t, 0, p.inFlight)
	p.mu.Unlock()
}
