package usergate

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/stretchr/testify/require"
)

type mockAPIKeyLookup struct {
	calls atomic.Int64
	keys  map[string]*UserIdentity
	err   error
}

func (m *mockAPIKeyLookup) LookupAPIKey(_ context.Context, keyHashHex string) (*UserIdentity, bool, error) {
	m.calls.Add(1)
	if m.err != nil {
		return nil, false, m.err
	}
	id, ok := m.keys[keyHashHex]
	return id, ok, nil
}

func testAuthConfig(mode string, secret string) AuthConfig {
	cfg := &Config{
		Auth: AuthConfig{
			Mode:      mode,
			JWTSecret: schemas.NewSecretVar(secret),
		},
	}
	cfg.applyDefaults()
	return cfg.Auth
}

func signHS256(t testing.TB, secret string, claims jwt.MapClaims) string {
	t.Helper()
	tok := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	s, err := tok.SignedString([]byte(secret))
	require.NoError(t, err)
	return s
}

func hashKeyHex(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

func TestAuthenticator_JWTHS256AndClaims(t *testing.T) {
	const secret = "super-secret-hmac-key-for-tests"
	cfg := testAuthConfig(AuthModeJWT, secret)
	cfg.JWTIssuer = "https://auth.example.com"
	cfg.JWTAudience = "bifrost"

	auth, err := NewAuthenticator(cfg, nil)
	require.NoError(t, err)

	now := time.Now()
	valid := signHS256(t, secret, jwt.MapClaims{
		"sub":            "user-123",
		"tier":           "pro",
		"rpm":            float64(120),
		"tpm":            float64(500000),
		"allowed_models": []string{"gpt-4*", "claude-3-7-sonnet"},
		"iss":            "https://auth.example.com",
		"aud":            "bifrost",
		"exp":            now.Add(time.Hour).Unix(),
	})

	id, err := auth.Authenticate(context.Background(), map[string]string{
		"authorization": "Bearer " + valid,
	})
	require.NoError(t, err)
	require.Equal(t, "user-123", id.UserID)
	require.Equal(t, "pro", id.Tier)
	require.Equal(t, int64(120), id.RPM)
	require.Equal(t, int64(500000), id.TPM)
	require.Equal(t, []string{"gpt-4*", "claude-3-7-sonnet"}, id.AllowedModels)

	// Braces in userID rejected (protects Redis Cluster hash-tag slot guarantee)
	braceSub := signHS256(t, secret, jwt.MapClaims{
		"sub": "}evil",
		"iss": "https://auth.example.com",
		"aud": "bifrost",
		"exp": now.Add(time.Hour).Unix(),
	})
	_, err = auth.Authenticate(context.Background(), map[string]string{"Authorization": "Bearer " + braceSub})
	require.ErrorIs(t, err, ErrUnauthorized)

	// Expired token rejected
	expired := signHS256(t, secret, jwt.MapClaims{
		"sub": "user-123",
		"iss": "https://auth.example.com",
		"aud": "bifrost",
		"exp": now.Add(-time.Minute).Unix(),
	})
	_, err = auth.Authenticate(context.Background(), map[string]string{"Authorization": "Bearer " + expired})
	require.ErrorIs(t, err, ErrUnauthorized)

	// Wrong signature rejected
	badSig := signHS256(t, "wrong-secret", jwt.MapClaims{
		"sub": "user-123",
		"iss": "https://auth.example.com",
		"aud": "bifrost",
		"exp": now.Add(time.Hour).Unix(),
	})
	_, err = auth.Authenticate(context.Background(), map[string]string{"Authorization": "Bearer " + badSig})
	require.ErrorIs(t, err, ErrUnauthorized)

	// Wrong issuer / audience / alg=none rejected
	for _, tok := range []string{
		signHS256(t, secret, jwt.MapClaims{"sub": "u", "iss": "https://evil.example.com", "aud": "bifrost", "exp": now.Add(time.Hour).Unix()}),
		signHS256(t, secret, jwt.MapClaims{"sub": "u", "iss": "https://auth.example.com", "aud": "other", "exp": now.Add(time.Hour).Unix()}),
	} {
		_, err = auth.Authenticate(context.Background(), map[string]string{"Authorization": "Bearer " + tok})
		require.ErrorIs(t, err, ErrUnauthorized)
	}

	noneTok := jwt.NewWithClaims(jwt.SigningMethodNone, jwt.MapClaims{
		"sub": "user-123",
		"iss": "https://auth.example.com",
		"aud": "bifrost",
		"exp": now.Add(time.Hour).Unix(),
	})
	noneStr, err := noneTok.SignedString(jwt.UnsafeAllowNoneSignatureType)
	require.NoError(t, err)
	_, err = auth.Authenticate(context.Background(), map[string]string{"Authorization": "Bearer " + noneStr})
	require.ErrorIs(t, err, ErrUnauthorized)
}

func TestAuthenticator_BothModeAPIKeyWithTwoDots(t *testing.T) {
	const dottedKey = "sk.user.secret"
	lookup := &mockAPIKeyLookup{
		keys: map[string]*UserIdentity{
			hashKeyHex(dottedKey): {UserID: "dot-user"},
		},
	}
	cfg := testAuthConfig(AuthModeBoth, "jwt-secret")
	auth, err := NewAuthenticator(cfg, lookup)
	require.NoError(t, err)

	id, err := auth.Authenticate(context.Background(), map[string]string{"x-api-key": dottedKey})
	require.NoError(t, err)
	require.Equal(t, "dot-user", id.UserID)
}

func TestAuthenticator_CustomClaimsOverflowGuard(t *testing.T) {
	const secret = "custom-claims-secret"
	cfg := testAuthConfig(AuthModeJWT, secret)
	cfg.ClaimUserID = "uid"
	auth, err := NewAuthenticator(cfg, nil)
	require.NoError(t, err)

	tok := signHS256(t, secret, jwt.MapClaims{
		"uid":            "u-custom",
		"rpm":            float64(1e20), // overflows int64
		"reserve_micros": float64(5000),
		"exp":            time.Now().Add(time.Hour).Unix(),
	})
	id, err := auth.Authenticate(context.Background(), map[string]string{"Authorization": "Bearer " + tok})
	require.NoError(t, err)
	require.Equal(t, "u-custom", id.UserID)
	require.Equal(t, int64(0), id.RPM, "overflow float64 must safely clamp to 0")
	require.Equal(t, int64(5000), id.ReserveMicros)
}

func TestAuthenticator_JWTRS256(t *testing.T) {
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	pubDER, err := x509.MarshalPKIXPublicKey(&priv.PublicKey)
	require.NoError(t, err)
	pubPEM := pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: pubDER})

	cfg := &Config{
		Auth: AuthConfig{
			Mode:            AuthModeJWT,
			JWTPublicKeyPEM: schemas.NewSecretVar(string(pubPEM)),
		},
	}
	cfg.applyDefaults()
	auth, err := NewAuthenticator(cfg.Auth, nil)
	require.NoError(t, err)

	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
		"sub": "rsa-user",
		"exp": time.Now().Add(time.Hour).Unix(),
	})
	signed, err := tok.SignedString(priv)
	require.NoError(t, err)

	id, err := auth.Authenticate(context.Background(), map[string]string{"Authorization": "Bearer " + signed})
	require.NoError(t, err)
	require.Equal(t, "rsa-user", id.UserID)

	// Algorithm confusion attack (HMAC signed with PEM bytes) must fail
	hmacTok := signHS256(t, string(pubPEM), jwt.MapClaims{
		"sub": "attacker",
		"exp": time.Now().Add(time.Hour).Unix(),
	})
	_, err = auth.Authenticate(context.Background(), map[string]string{"Authorization": "Bearer " + hmacTok})
	require.ErrorIs(t, err, ErrUnauthorized)
}

func TestAuthenticator_APIKeyCachingAndNegativeCache(t *testing.T) {
	const rawKey = "sk-ug-valid-key-123"
	lookup := &mockAPIKeyLookup{
		keys: map[string]*UserIdentity{
			hashKeyHex(rawKey): {UserID: "u-api", Tier: "starter"},
		},
	}

	cfg := &Config{
		Auth: AuthConfig{
			Mode:                          AuthModeAPIKey,
			APIKeyPrefix:                  "sk-ug-",
			APIKeyCacheMaxEntries:         1024,
			APIKeyCacheTTLSeconds:         30,
			APIKeyNegativeCacheTTLSeconds: 10,
		},
	}
	cfg.applyDefaults()
	auth, err := NewAuthenticator(cfg.Auth, lookup)
	require.NoError(t, err)

	_, err = auth.Authenticate(context.Background(), map[string]string{"x-api-key": "bad-prefix"})
	require.ErrorIs(t, err, ErrUnauthorized)
	require.Equal(t, int64(0), lookup.calls.Load())

	id, err := auth.Authenticate(context.Background(), map[string]string{"x-api-key": rawKey})
	require.NoError(t, err)
	require.Equal(t, "u-api", id.UserID)
	require.Equal(t, int64(1), lookup.calls.Load())

	// Second lookup served purely from L1
	id, err = auth.Authenticate(context.Background(), map[string]string{"x-api-key": rawKey})
	require.NoError(t, err)
	require.Equal(t, "u-api", id.UserID)
	require.Equal(t, int64(1), lookup.calls.Load())

	// Negative cache prevents repeated L2 calls on invalid key
	_, err = auth.Authenticate(context.Background(), map[string]string{"x-api-key": "sk-ug-nonexistent"})
	require.ErrorIs(t, err, ErrUnauthorized)
	_, err = auth.Authenticate(context.Background(), map[string]string{"x-api-key": "sk-ug-nonexistent"})
	require.ErrorIs(t, err, ErrUnauthorized)
	require.Equal(t, int64(2), lookup.calls.Load())

	// Disabled user & brace-containing userID rejected
	disabledKey := "sk-ug-disabled"
	lookup.keys[hashKeyHex(disabledKey)] = &UserIdentity{UserID: "u-dis", Disabled: true}
	_, err = auth.Authenticate(context.Background(), map[string]string{"x-api-key": disabledKey})
	require.ErrorIs(t, err, ErrUnauthorized)

	braceKey := "sk-ug-brace"
	lookup.keys[hashKeyHex(braceKey)] = &UserIdentity{UserID: "u{bad}"}
	_, err = auth.Authenticate(context.Background(), map[string]string{"x-api-key": braceKey})
	require.ErrorIs(t, err, ErrUnauthorized)
}

func TestIsModelAllowed(t *testing.T) {
	require.True(t, IsModelAllowed(nil, "gpt-4o"))
	require.True(t, IsModelAllowed([]string{"*"}, "claude-3-5-sonnet"))
	require.True(t, IsModelAllowed([]string{"gpt-4*"}, "gpt-4o-mini"))
	require.True(t, IsModelAllowed([]string{"gpt-4o"}, "gpt-4o"))
	require.False(t, IsModelAllowed([]string{"gpt-4*", "o1"}, "claude-3-opus"))
}

func BenchmarkAuthenticateJWT(b *testing.B) {
	const secret = "bench-secret-key"
	cfg := testAuthConfig(AuthModeJWT, secret)
	auth, err := NewAuthenticator(cfg, nil)
	if err != nil {
		b.Fatal(err)
	}
	signed := signHS256(b, secret, jwt.MapClaims{
		"sub":  "user-bench",
		"tier": "pro",
		"exp":  time.Now().Add(time.Hour).Unix(),
	})
	headers := map[string]string{"Authorization": "Bearer " + signed}
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := auth.Authenticate(ctx, headers); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkAuthenticateAPIKeyL1Hit(b *testing.B) {
	const rawKey = "sk-ug-bench-key"
	lookup := &mockAPIKeyLookup{
		keys: map[string]*UserIdentity{
			hashKeyHex(rawKey): {UserID: "user-bench", Tier: "pro"},
		},
	}
	cfg := &Config{Auth: AuthConfig{Mode: AuthModeAPIKey, APIKeyCacheMaxEntries: 10000, APIKeyCacheTTLSeconds: 60}}
	cfg.applyDefaults()
	auth, err := NewAuthenticator(cfg.Auth, lookup)
	if err != nil {
		b.Fatal(err)
	}
	headers := map[string]string{"x-api-key": rawKey}
	ctx := context.Background()
	if _, err := auth.Authenticate(ctx, headers); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := auth.Authenticate(ctx, headers); err != nil {
			b.Fatal(err)
		}
	}
}
