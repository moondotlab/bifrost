package usergate

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/stretchr/testify/require"
)

func mustES256Key(t testing.TB) (*ecdsa.PrivateKey, jwkEntry, []byte) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	xBytes := make([]byte, 32)
	yBytes := make([]byte, 32)
	priv.PublicKey.X.FillBytes(xBytes)
	priv.PublicKey.Y.FillBytes(yBytes)
	jwk := jwkEntry{
		Kty: "EC",
		Use: "sig",
		Alg: "ES256",
		Crv: "P-256",
		X:   base64.RawURLEncoding.EncodeToString(xBytes),
		Y:   base64.RawURLEncoding.EncodeToString(yBytes),
	}
	der, err := x509.MarshalPKIXPublicKey(&priv.PublicKey)
	require.NoError(t, err)
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der})
	return priv, jwk, pemBytes
}

func mustSignES256(t testing.TB, priv *ecdsa.PrivateKey, kid, sub, iss, aud string) string {
	t.Helper()
	now := time.Now()
	claims := jwt.MapClaims{
		"sub": sub,
		"iss": iss,
		"aud": aud,
		"iat": now.Unix(),
		"exp": now.Add(time.Minute).Unix(),
	}
	tok := jwt.NewWithClaims(jwt.SigningMethodES256, claims)
	if kid != "" {
		tok.Header["kid"] = kid
	}
	signed, err := tok.SignedString(priv)
	require.NoError(t, err)
	return signed
}

func TestMultiIssuerJWKSAndRotation(t *testing.T) {
	const (
		prodIssuer    = "https://prod.supabase.co/auth/v1"
		stagingIssuer = "https://staging.supabase.co/auth/v1"
		aud           = "authenticated"
	)

	prodPriv, prodJWK, _ := mustES256Key(t)
	prodJWK.Kid = "prod-kid-1"
	stagingPriv, stagingJWK, _ := mustES256Key(t)
	stagingJWK.Kid = "staging-kid-1"
	prodPrivV2, prodJWKV2, _ := mustES256Key(t)
	prodJWKV2.Kid = "prod-kid-2"

	var mu sync.Mutex
	prodKeys := []jwkEntry{prodJWK}

	prodSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		doc := jwksDocument{Keys: append([]jwkEntry(nil), prodKeys...)}
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(doc)
	}))
	defer prodSrv.Close()

	stagingSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(jwksDocument{Keys: []jwkEntry{stagingJWK}})
	}))
	defer stagingSrv.Close()

	cfg := &Config{
		Enabled: true,
		Auth: AuthConfig{
			Mode:                  AuthModeJWT,
			JWTJWKSURLs:           []string{prodSrv.URL, stagingSrv.URL},
			JWTIssuers:            []string{prodIssuer, stagingIssuer},
			JWTAudience:           aud,
			JWTJWKSRefreshSeconds: 60,
		},
	}
	cfg.applyDefaults()
	require.NoError(t, cfg.Validate())

	auth, err := NewAuthenticator(cfg.Auth, nil)
	require.NoError(t, err)
	defer auth.Close()

	// Valid prod JWT -> accepted
	id, err := auth.Authenticate(context.Background(), map[string]string{
		"Authorization": "Bearer " + mustSignES256(t, prodPriv, "prod-kid-1", "u-prod", prodIssuer, aud),
	})
	require.NoError(t, err)
	require.Equal(t, "u-prod", id.UserID)

	// Valid staging JWT -> accepted
	id, err = auth.Authenticate(context.Background(), map[string]string{
		"Authorization": "Bearer " + mustSignES256(t, stagingPriv, "staging-kid-1", "u-staging", stagingIssuer, aud),
	})
	require.NoError(t, err)
	require.Equal(t, "u-staging", id.UserID)

	// Untrusted issuer -> rejected
	_, err = auth.Authenticate(context.Background(), map[string]string{
		"Authorization": "Bearer " + mustSignES256(t, prodPriv, "prod-kid-1", "u-evil", "https://evil.example/auth/v1", aud),
	})
	require.ErrorIs(t, err, ErrUnauthorized)

	// Wrong audience -> rejected
	_, err = auth.Authenticate(context.Background(), map[string]string{
		"Authorization": "Bearer " + mustSignES256(t, prodPriv, "prod-kid-1", "u-prod", prodIssuer, "other-aud"),
	})
	require.ErrorIs(t, err, ErrUnauthorized)

	// Key rotation: add prod-kid-2 and trigger refresh
	mu.Lock()
	prodKeys = append(prodKeys, prodJWKV2)
	mu.Unlock()
	require.NoError(t, auth.jwks.refresh(context.Background()))

	id, err = auth.Authenticate(context.Background(), map[string]string{
		"Authorization": "Bearer " + mustSignES256(t, prodPrivV2, "prod-kid-2", "u-prod-v2", prodIssuer, aud),
	})
	require.NoError(t, err)
	require.Equal(t, "u-prod-v2", id.UserID)
}

func TestMultiPEMOfflineFallback(t *testing.T) {
	const (
		prodIssuer    = "https://prod.supabase.co/auth/v1"
		stagingIssuer = "https://staging.supabase.co/auth/v1"
		aud           = "authenticated"
	)

	prodPriv, _, prodPEM := mustES256Key(t)
	stagingPriv, _, stagingPEM := mustES256Key(t)
	bundle := string(prodPEM) + "\n" + string(stagingPEM)

	// Unreachable JWKS URL with valid multi-PEM seed boots cleanly.
	cfg := &Config{
		Enabled: true,
		Auth: AuthConfig{
			Mode:            AuthModeJWT,
			JWTJWKSURLs:     []string{"http://127.0.0.1:1/unreachable-jwks"},
			JWTPublicKeyPEM: schemas.NewSecretVar(bundle),
			JWTIssuers:      []string{prodIssuer, stagingIssuer},
			JWTAudience:     aud,
		},
	}
	cfg.applyDefaults()
	require.NoError(t, cfg.Validate())

	auth, err := NewAuthenticator(cfg.Auth, nil)
	require.NoError(t, err)
	defer auth.Close()

	// Tokens without kid still verify via multi-PEM fallback.
	id, err := auth.Authenticate(context.Background(), map[string]string{
		"Authorization": "Bearer " + mustSignES256(t, prodPriv, "", "u-prod", prodIssuer, aud),
	})
	require.NoError(t, err)
	require.Equal(t, "u-prod", id.UserID)

	id, err = auth.Authenticate(context.Background(), map[string]string{
		"Authorization": "Bearer " + mustSignES256(t, stagingPriv, "", "u-staging", stagingIssuer, aud),
	})
	require.NoError(t, err)
	require.Equal(t, "u-staging", id.UserID)
}

func BenchmarkVerifyJWT_MultiIssuerJWKS(b *testing.B) {
	const (
		prodIssuer    = "https://prod.supabase.co/auth/v1"
		stagingIssuer = "https://staging.supabase.co/auth/v1"
		aud           = "authenticated"
	)
	prodPriv, prodJWK, _ := mustES256Key(b)
	prodJWK.Kid = "prod-kid-1"
	_, stagingJWK, _ := mustES256Key(b)
	stagingJWK.Kid = "staging-kid-1"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(jwksDocument{Keys: []jwkEntry{prodJWK, stagingJWK}})
	}))
	defer srv.Close()

	cfg := &Config{
		Enabled: true,
		Auth: AuthConfig{
			Mode:        AuthModeJWT,
			JWTJWKSURLs: []string{srv.URL},
			JWTIssuers:  []string{prodIssuer, stagingIssuer},
			JWTAudience: aud,
		},
	}
	cfg.applyDefaults()
	auth, err := NewAuthenticator(cfg.Auth, nil)
	if err != nil {
		b.Fatal(err)
	}
	defer auth.Close()

	tok := mustSignES256(b, prodPriv, "prod-kid-1", "u-bench", prodIssuer, aud)
	headers := map[string]string{"Authorization": "Bearer " + tok}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := auth.Authenticate(context.Background(), headers); err != nil {
			b.Fatal(err)
		}
	}
}
