package usergate

import (
	"context"
	"fmt"
	"net"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/bytedance/sonic"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/stretchr/testify/require"
)

func extractHashTag(key string) string {
	start := strings.IndexByte(key, '{')
	if start < 0 {
		return ""
	}
	end := strings.IndexByte(key[start+1:], '}')
	if end <= 0 {
		return ""
	}
	return key[start+1 : start+1+end]
}

func TestRedisClusterHashTagsMatchPerUser(t *testing.T) {
	const (
		prefix = "ug"
		userID = "usr_01JXYZ999"
		reqID  = "req-42"
		bucket = int64(29000000)
	)
	keys := []string{
		userRPMKey(prefix, userID, bucket),
		userTPMKey(prefix, userID, bucket),
		userBalKey(prefix, userID),
		userSpentKey(prefix, userID),
		userKeysKey(prefix, userID),
		userResKey(prefix, userID, reqID),
	}
	for _, k := range keys {
		require.Equal(t, userID, extractHashTag(k), "key %q must share user hash tag", k)
	}
	require.Equal(t, "ug:apikey:abc123", apiKeyLookupKey(prefix, "abc123"))
}

func TestConfigValidationAndDefaults(t *testing.T) {
	cfg := &Config{}
	cfg.applyDefaults()
	require.Equal(t, AuthModeBoth, cfg.Auth.Mode)
	require.Equal(t, defaultAPIKeyCacheMaxEntries, cfg.Auth.APIKeyCacheMaxEntries)
	require.Equal(t, defaultReserveMicros, cfg.Quota.defaultReserveMicrosValue())
	// JWT is enabled by default mode "both" so missing keys must fail validation
	require.Error(t, cfg.Validate())

	cfg.Auth.Mode = AuthModeAPIKey
	require.NoError(t, cfg.Validate())

	// KeyPrefix containing braces rejected to protect Redis Cluster hash tags
	cfg.Redis.KeyPrefix = "ug:{prod}"
	require.Error(t, cfg.Validate())
	cfg.Redis.KeyPrefix = "ug"

	// Explicit 0 RPM/TPM/ReserveMicros must stay 0 (not overwritten to defaults)
	zeroCfg := &Config{
		Auth:  AuthConfig{Mode: AuthModeAPIKey},
		Redis: RedisConfig{Addrs: []string{"127.0.0.1:6379"}},
		Quota: QuotaConfig{
			DefaultRPM:           schemas.Ptr(int64(0)),
			DefaultTPM:           schemas.Ptr(int64(0)),
			DefaultReserveMicros: schemas.Ptr(int64(0)),
		},
	}
	zeroCfg.applyDefaults()
	require.Equal(t, int64(0), zeroCfg.Quota.defaultRPMValue())
	require.Equal(t, int64(0), zeroCfg.Quota.defaultTPMValue())
	require.Equal(t, int64(0), zeroCfg.Quota.defaultReserveMicrosValue())
	require.NoError(t, zeroCfg.Validate())
}

func TestRedisWindowBucket(t *testing.T) {
	s := &RedisQuotaStore{windowSec: 60}
	ts := time.Unix(125, 0)
	bucket, retryAfter := s.windowBucket(ts)
	require.Equal(t, int64(2), bucket)
	require.Equal(t, 55, retryAfter)
}

func startEphemeralRedis(t *testing.T) (string, func()) {
	t.Helper()
	bin, err := exec.LookPath("redis-server")
	if err != nil {
		t.Skip("redis-server not installed; skipping Lua behavioral test")
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := ln.Addr().(*net.TCPAddr).Port
	require.NoError(t, ln.Close())

	cmd := exec.Command(bin,
		"--port", fmt.Sprintf("%d", port),
		"--bind", "127.0.0.1",
		"--save", "",
		"--appendonly", "no",
		"--dir", t.TempDir(),
		"--loglevel", "warning",
	)
	require.NoError(t, cmd.Start())

	addr := fmt.Sprintf("127.0.0.1:%d", port)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		conn, dialErr := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if dialErr == nil {
			_ = conn.Close()
			return addr, func() {
				_ = cmd.Process.Kill()
				_, _ = cmd.Process.Wait()
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	_ = cmd.Process.Kill()
	_, _ = cmd.Process.Wait()
	t.Fatalf("redis-server failed to listen on %s", addr)
	return "", nil
}

func TestRedisQuotaStore_LuaScriptsEndToEnd(t *testing.T) {
	addr, stop := startEphemeralRedis(t)
	defer stop()

	cfg := &Config{
		Auth:  AuthConfig{Mode: AuthModeAPIKey},
		Redis: RedisConfig{Addrs: []string{addr}, KeyPrefix: "ugtest"},
		Quota: QuotaConfig{
			RateLimitWindowSeconds: 60,
			ReservationTTLSeconds:  60,
		},
	}
	cfg.applyDefaults()
	store, err := NewRedisQuotaStore(context.Background(), cfg.Redis, cfg.Quota)
	require.NoError(t, err)
	defer func() { require.NoError(t, store.Close()) }()

	ctx := context.Background()
	now := time.Unix(1_700_000_000, 0)

	// Seed balance: 100_000 micros ($0.10)
	require.NoError(t, store.client.Set(ctx, userBalKey("ugtest", "u1"), 100_000, 0).Err())

	// Seed API key record
	keyHash := hashKeyHex("sk-live-test")
	rawID, err := sonic.Marshal(&UserIdentity{UserID: "u1", Tier: "pro"})
	require.NoError(t, err)
	require.NoError(t, store.client.Set(ctx, apiKeyLookupKey("ugtest", keyHash), rawID, 0).Err())

	gotID, found, err := store.LookupAPIKey(ctx, keyHash)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, "u1", gotID.UserID)

	// Reserve #1 succeeds: balance 100_000 -> 50_000, RPM 0 -> 1
	r1, err := store.Reserve(ctx, ReserveRequest{
		UserID: "u1", RequestID: "lease-1", RPMLimit: 2, TPMLimit: 1000,
		ReserveMicros: 50_000, EnforceBalance: true, Now: now,
	})
	require.NoError(t, err)
	require.True(t, r1.Allowed)
	require.Equal(t, int64(50_000), r1.RemainingBalanceMicros)
	require.Equal(t, int64(1), r1.CurrentRPM)

	// Duplicate Reserve with same lease nonce is idempotent (no double charge, no extra RPM)
	r1Dup, err := store.Reserve(ctx, ReserveRequest{
		UserID: "u1", RequestID: "lease-1", RPMLimit: 2, TPMLimit: 1000,
		ReserveMicros: 50_000, EnforceBalance: true, Now: now,
	})
	require.NoError(t, err)
	require.True(t, r1Dup.Allowed)
	require.Equal(t, int64(50_000), r1Dup.RemainingBalanceMicros)
	require.Equal(t, int64(1), r1Dup.CurrentRPM)

	// Settle #1 with actual cost 20_000 (< reserved 50_000) -> refunds 30_000 -> balance 80_000
	s1, err := store.Settle(ctx, SettleRequest{
		UserID: "u1", RequestID: "lease-1", ActualMicros: 20_000, TotalTokens: 400,
		EnforceBalance: true, Now: now,
	})
	require.NoError(t, err)
	require.True(t, s1.Settled)
	require.Equal(t, int64(80_000), s1.NewBalanceMicros)

	// Double settle is idempotent (Settled == false, balance unchanged)
	s1Dup, err := store.Settle(ctx, SettleRequest{
		UserID: "u1", RequestID: "lease-1", ActualMicros: 20_000, TotalTokens: 0,
		EnforceBalance: true, Now: now,
	})
	require.NoError(t, err)
	require.False(t, s1Dup.Settled)

	// Reserve #2 succeeds: balance 80_000 -> 30_000, RPM 1 -> 2
	r2, err := store.Reserve(ctx, ReserveRequest{
		UserID: "u1", RequestID: "lease-2", RPMLimit: 2, TPMLimit: 1000,
		ReserveMicros: 50_000, EnforceBalance: true, Now: now,
	})
	require.NoError(t, err)
	require.True(t, r2.Allowed)
	require.Equal(t, int64(30_000), r2.RemainingBalanceMicros)

	// Reserve #3 denied by RPM limit (2 >= 2)
	r3, err := store.Reserve(ctx, ReserveRequest{
		UserID: "u1", RequestID: "lease-3", RPMLimit: 2, TPMLimit: 1000,
		ReserveMicros: 10_000, EnforceBalance: true, Now: now,
	})
	require.NoError(t, err)
	require.False(t, r3.Allowed)
	require.Equal(t, DenyReasonRPMExceeded, r3.DenyReason)
	require.Greater(t, r3.RetryAfterSeconds, 0)

	// Settle #2 with overage (actual 70_000 > reserved 50_000) -> deducts extra 20_000 -> balance 10_000, TPM 400+700=1100
	s2, err := store.Settle(ctx, SettleRequest{
		UserID: "u1", RequestID: "lease-2", ActualMicros: 70_000, TotalTokens: 700,
		EnforceBalance: true, Now: now,
	})
	require.NoError(t, err)
	require.True(t, s2.Settled)
	require.Equal(t, int64(10_000), s2.NewBalanceMicros)

	// Reserve #4 denied by TPM limit (1100 >= 1000)
	r4, err := store.Reserve(ctx, ReserveRequest{
		UserID: "u1", RequestID: "lease-4", RPMLimit: 10, TPMLimit: 1000,
		ReserveMicros: 5_000, EnforceBalance: true, Now: now,
	})
	require.NoError(t, err)
	require.False(t, r4.Allowed)
	require.Equal(t, DenyReasonTPMExceeded, r4.DenyReason)

	// Reserve #5 denied by insufficient balance (10_000 < 50_000)
	r5, err := store.Reserve(ctx, ReserveRequest{
		UserID: "u1", RequestID: "lease-5", RPMLimit: 10, TPMLimit: 5000,
		ReserveMicros: 50_000, EnforceBalance: true, Now: now,
	})
	require.NoError(t, err)
	require.False(t, r5.Allowed)
	require.Equal(t, DenyReasonInsufficientBalance, r5.DenyReason)
}

func TestRedisQuotaStore_SpentMicrosAndAdminStore(t *testing.T) {
	addr, stop := startEphemeralRedis(t)
	defer stop()
	ctx := context.Background()
	now := time.Unix(1_700_000_000, 0)

	cfg := &Config{
		Auth:  AuthConfig{Mode: AuthModeAPIKey},
		Redis: RedisConfig{Addrs: []string{addr}, KeyPrefix: "ug"},
		Quota: QuotaConfig{
			RateLimitWindowSeconds: 60,
			ReservationTTLSeconds:  600,
		},
	}
	cfg.applyDefaults()
	store, err := NewRedisQuotaStore(ctx, cfg.Redis, cfg.Quota)
	require.NoError(t, err)
	defer func() { _ = store.Close() }()

	userID := "prod:acc:u_admin"

	// Missing keys read as zeros.
	st, err := store.GetUserState(ctx, userID)
	require.NoError(t, err)
	require.Equal(t, UserState{UserID: userID, BalanceMicros: 0, SpentMicros: 0}, st)

	// Set initial balance and adjust.
	st, err = store.SetUserBalance(ctx, userID, 200_000, nil)
	require.NoError(t, err)
	require.Equal(t, UserState{UserID: userID, BalanceMicros: 200_000, SpentMicros: 0}, st)

	st, err = store.AdjustUserBalance(ctx, userID, 50_000)
	require.NoError(t, err)
	require.Equal(t, UserState{UserID: userID, BalanceMicros: 250_000, SpentMicros: 0}, st)

	// Reserve + settle increments spent_micros once, even on duplicate settlement.
	res, err := store.Reserve(ctx, ReserveRequest{
		UserID: userID, RequestID: "lease-a", RPMLimit: 100, TPMLimit: 100000,
		ReserveMicros: 50_000, EnforceBalance: true, Now: now,
	})
	require.NoError(t, err)
	require.True(t, res.Allowed)

	set1, err := store.Settle(ctx, SettleRequest{
		UserID: userID, RequestID: "lease-a", ActualMicros: 12_345, TotalTokens: 100,
		EnforceBalance: true, Now: now,
	})
	require.NoError(t, err)
	require.True(t, set1.Settled)
	require.Equal(t, int64(237_655), set1.NewBalanceMicros)

	// Duplicate settlement is ignored and must not double-increment spent_micros.
	setDup, err := store.Settle(ctx, SettleRequest{
		UserID: userID, RequestID: "lease-a", ActualMicros: 12_345, TotalTokens: 0,
		EnforceBalance: true, Now: now,
	})
	require.NoError(t, err)
	require.False(t, setDup.Settled)

	// Non-enforced settlement still increments monotonic spent_micros.
	setNoEnf, err := store.Settle(ctx, SettleRequest{
		UserID: userID, RequestID: "lease-no-enf", ActualMicros: 2_655, TotalTokens: 50,
		EnforceBalance: false, Now: now,
	})
	require.NoError(t, err)
	require.True(t, setNoEnf.Settled)

	st, err = store.GetUserState(ctx, userID)
	require.NoError(t, err)
	require.Equal(t, int64(237_655), st.BalanceMicros)
	require.Equal(t, int64(15_000), st.SpentMicros)

	// SetUserBalance with asOfSpentMicros deducts concurrent spend accrued after snapshot.
	asOf := int64(10_000)
	st, err = store.SetUserBalance(ctx, userID, 500_000, &asOf)
	require.NoError(t, err)
	require.Equal(t, int64(495_000), st.BalanceMicros)
	require.Equal(t, int64(15_000), st.SpentMicros)

	// API key CRUD + reassignment cleanup + revoke all.
	h1 := strings.Repeat("a", 64)
	h2 := strings.Repeat("b", 64)
	otherUser := "prod:acc:u_other"

	require.NoError(t, store.PutAPIKey(ctx, h1, &UserIdentity{UserID: userID, Tier: "pro", AllowedRelays: []string{"deepseek"}}))
	require.NoError(t, store.PutAPIKey(ctx, h2, &UserIdentity{UserID: userID, Tier: "pro"}))

	list, err := store.ListUserAPIKeyHashes(ctx, userID)
	require.NoError(t, err)
	require.Equal(t, []string{h1, h2}, list)

	// Reassign h1 to otherUser -> removed from userID index, added to otherUser index.
	require.NoError(t, store.PutAPIKey(ctx, h1, &UserIdentity{UserID: otherUser, Tier: "team"}))
	list, err = store.ListUserAPIKeyHashes(ctx, userID)
	require.NoError(t, err)
	require.Equal(t, []string{h2}, list)
	otherList, err := store.ListUserAPIKeyHashes(ctx, otherUser)
	require.NoError(t, err)
	require.Equal(t, []string{h1}, otherList)

	// Revoke all keys for userID clears h2 and its index without touching h1.
	revoked, err := store.RevokeUserAPIKeys(ctx, userID)
	require.NoError(t, err)
	require.Equal(t, []string{h2}, revoked)
	_, found, err := store.LookupAPIKey(ctx, h2)
	require.NoError(t, err)
	require.False(t, found)
	_, found, err = store.LookupAPIKey(ctx, h1)
	require.NoError(t, err)
	require.True(t, found)

	// DeleteAPIKey removes h1 and detaches it from otherUser index.
	deleted, err := store.DeleteAPIKey(ctx, h1)
	require.NoError(t, err)
	require.True(t, deleted)
	deleted, err = store.DeleteAPIKey(ctx, h1)
	require.NoError(t, err)
	require.False(t, deleted)
	otherList, err = store.ListUserAPIKeyHashes(ctx, otherUser)
	require.NoError(t, err)
	require.Empty(t, otherList)

	// Validation errors.
	_, err = store.GetUserState(ctx, "bad{user}")
	require.ErrorIs(t, err, ErrInvalidUserID)
	require.ErrorIs(t, store.PutAPIKey(ctx, "not-a-hash", &UserIdentity{UserID: userID}), ErrInvalidAPIKeyHash)
}

func TestRedisQuotaStore_CrossPodPubSubInvalidation(t *testing.T) {
	addr, stop := startEphemeralRedis(t)
	defer stop()
	ctx := context.Background()

	newPlugin := func() *UserGatePlugin {
		enforce := false
		cfg := &Config{
			Enabled: true,
			Auth: AuthConfig{
				Mode:                  AuthModeAPIKey,
				APIKeyPrefix:          "sk-ug-",
				APIKeyCacheTTLSeconds:         60,
				APIKeyNegativeCacheTTLSeconds: 60,
			},
			Redis: RedisConfig{Addrs: []string{addr}, KeyPrefix: "ug"},
			Quota: QuotaConfig{
				EnforceBalance:         &enforce,
				RateLimitWindowSeconds: 60,
				ReservationTTLSeconds:  600,
			},
		}
		cfg.applyDefaults()
		store, err := NewRedisQuotaStore(ctx, cfg.Redis, cfg.Quota)
		require.NoError(t, err)
		auth, err := NewAuthenticator(cfg.Auth, store)
		require.NoError(t, err)
		return InitWithDeps(cfg, nil, nil, auth, store, nil)
	}

	pA := newPlugin()
	pB := newPlugin()
	defer func() { _ = pA.Cleanup() }()
	defer func() { _ = pB.Cleanup() }()

	// Give Pub/Sub subscribers a moment to confirm subscription.
	time.Sleep(150 * time.Millisecond)

	rawKey, keyHash, err := pA.CreateAPIKey(ctx, &UserIdentity{UserID: "prod:acc:pubsub-u1", Tier: "free"})
	require.NoError(t, err)

	// Warm L1 cache on pod B.
	ctxB1 := schemas.NewBifrostContext(ctx, schemas.NoDeadline)
	resp, err := pB.HTTPTransportPreHook(ctxB1, &schemas.HTTPRequest{
		Method:  "POST",
		Path:    "/v1/chat/completions",
		Headers: map[string]string{"Authorization": "Bearer " + rawKey},
	})
	require.NoError(t, err)
	require.Nil(t, resp)

	// Revoke all on pod A -> pod B MUST evict its L1 cache immediately via Redis Pub/Sub.
	revoked, err := pA.RevokeUserAPIKeys(ctx, "prod:acc:pubsub-u1")
	require.NoError(t, err)
	require.Equal(t, []string{keyHash}, revoked)

	require.Eventually(t, func() bool {
		ctxB2 := schemas.NewBifrostContext(ctx, schemas.NoDeadline)
		r, err := pB.HTTPTransportPreHook(ctxB2, &schemas.HTTPRequest{
			Method:  "POST",
			Path:    "/v1/chat/completions",
			Headers: map[string]string{"Authorization": "Bearer " + rawKey},
		})
		return err == nil && r != nil && r.StatusCode == 401
	}, 2*time.Second, 20*time.Millisecond)

	// Re-insert via PutAPIKey on pod A -> pod B drops negative cache via Pub/Sub.
	require.NoError(t, pA.PutAPIKey(ctx, keyHash, &UserIdentity{UserID: "prod:acc:pubsub-u1", Tier: "free"}))
	require.Eventually(t, func() bool {
		ctxB3 := schemas.NewBifrostContext(ctx, schemas.NoDeadline)
		r, err := pB.HTTPTransportPreHook(ctxB3, &schemas.HTTPRequest{
			Method:  "POST",
			Path:    "/v1/chat/completions",
			Headers: map[string]string{"Authorization": "Bearer " + rawKey},
		})
		return err == nil && r == nil
	}, 2*time.Second, 20*time.Millisecond)

	// DeleteAPIKey on pod A -> pod B evicts positive cache via Pub/Sub.
	deleted, err := pA.DeleteAPIKey(ctx, keyHash)
	require.NoError(t, err)
	require.True(t, deleted)
	require.Eventually(t, func() bool {
		ctxB4 := schemas.NewBifrostContext(ctx, schemas.NoDeadline)
		r, err := pB.HTTPTransportPreHook(ctxB4, &schemas.HTTPRequest{
			Method:  "POST",
			Path:    "/v1/chat/completions",
			Headers: map[string]string{"Authorization": "Bearer " + rawKey},
		})
		return err == nil && r != nil && r.StatusCode == 401
	}, 2*time.Second, 20*time.Millisecond)
}
