package usergate

import (
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

// ErrUnauthorized is returned when a request lacks valid credentials or the user is disabled.
var ErrUnauthorized = errors.New("usergate: unauthorized")

// UserIdentity holds the compact per-user auth and quota attributes resolved for a request.
type UserIdentity struct {
	UserID        string   `json:"user_id"`
	Tier          string   `json:"tier,omitempty"`
	RPM           int64    `json:"rpm,omitempty"`
	TPM           int64    `json:"tpm,omitempty"`
	ReserveMicros int64    `json:"reserve_micros,omitempty"`
	AllowedModels []string `json:"allowed_models,omitempty"`
	Disabled      bool     `json:"disabled,omitempty"`
}

// APIKeyLookup fetches an API key record by lowercase hex SHA-256 hash.
// Returning (nil, false, nil) indicates the key does not exist.
type APIKeyLookup interface {
	LookupAPIKey(ctx context.Context, keyHashHex string) (*UserIdentity, bool, error)
}

type cachedAPIKey struct {
	found    bool
	identity *UserIdentity
}

type headerSpec struct {
	raw    string
	lower  string
	isAuth bool
}

// defaultJWTClaims avoids map[string]any allocation on the default claim-name fast path.
type defaultJWTClaims struct {
	jwt.RegisteredClaims
	Tier          string   `json:"tier,omitempty"`
	RPM           int64    `json:"rpm,omitempty"`
	TPM           int64    `json:"tpm,omitempty"`
	ReserveMicros int64    `json:"reserve_micros,omitempty"`
	AllowedModels []string `json:"allowed_models,omitempty"`
	Disabled      bool     `json:"disabled,omitempty"`
}

// Authenticator verifies stateless JWTs and L1-cached API keys.
// Memory is strictly bounded by the sharded LRU capacity (O(cache_cap), never O(Users)).
type Authenticator struct {
	cfg               AuthConfig
	headers           []headerSpec
	usesDefaultClaims bool

	hmacSecret   []byte
	publicKey    any
	validMethods []string
	parser       *jwt.Parser

	apiKeyCache *shardedLRU[[sha256.Size]byte, cachedAPIKey]
	lookup      APIKeyLookup
	positiveTTL time.Duration
	negativeTTL time.Duration
	nowFunc     func() time.Time
	metrics     *userGateMetrics
}

// SetMetrics attaches low-cardinality Prometheus counters to this Authenticator.
// Must be called during initialization before serving concurrent traffic.
func (a *Authenticator) SetMetrics(m *userGateMetrics) {
	if a != nil {
		a.metrics = m
	}
}

// NewAuthenticator builds an Authenticator from validated AuthConfig and an optional L2 lookup store.
func NewAuthenticator(cfg AuthConfig, lookup APIKeyLookup) (*Authenticator, error) {
	specs := make([]headerSpec, 0, len(cfg.Headers))
	for _, h := range cfg.Headers {
		if h == "" {
			continue
		}
		specs = append(specs, headerSpec{
			raw:    h,
			lower:  strings.ToLower(h),
			isAuth: strings.EqualFold(h, "Authorization"),
		})
	}

	usesDefault := cfg.ClaimUserID == defaultClaimUserID &&
		cfg.ClaimTier == defaultClaimTier &&
		cfg.ClaimRPM == defaultClaimRPM &&
		cfg.ClaimTPM == defaultClaimTPM &&
		cfg.ClaimAllowedModels == defaultClaimAllowedModels

	a := &Authenticator{
		cfg:               cfg,
		headers:           specs,
		usesDefaultClaims: usesDefault,
		lookup:            lookup,
		positiveTTL:       time.Duration(cfg.APIKeyCacheTTLSeconds) * time.Second,
		negativeTTL:       time.Duration(cfg.APIKeyNegativeCacheTTLSeconds) * time.Second,
		nowFunc:           time.Now,
	}

	if cfg.allowsJWT() {
		var methods []string
		if secret := secretVal(cfg.JWTSecret); secret != "" {
			a.hmacSecret = []byte(secret)
			methods = append(methods,
				jwt.SigningMethodHS256.Alg(),
				jwt.SigningMethodHS384.Alg(),
				jwt.SigningMethodHS512.Alg(),
			)
		}
		if pemStr := secretVal(cfg.JWTPublicKeyPEM); pemStr != "" {
			pubKey, pubMethods, err := parsePublicKeyPEM([]byte(pemStr))
			if err != nil {
				return nil, fmt.Errorf("usergate: invalid jwt public key pem: %w", err)
			}
			a.publicKey = pubKey
			methods = append(methods, pubMethods...)
		}
		if len(methods) == 0 {
			return nil, errors.New("usergate: jwt auth enabled but neither jwt_secret nor jwt_public_key_pem is set")
		}
		a.validMethods = methods

		opts := []jwt.ParserOption{
			jwt.WithValidMethods(a.validMethods),
			jwt.WithExpirationRequired(),
		}
		if cfg.JWTIssuer != "" {
			opts = append(opts, jwt.WithIssuer(cfg.JWTIssuer))
		}
		if cfg.JWTAudience != "" {
			opts = append(opts, jwt.WithAudience(cfg.JWTAudience))
		}
		a.parser = jwt.NewParser(opts...)
	}

	if cfg.allowsAPIKey() {
		a.apiKeyCache = newShardedLRU[[sha256.Size]byte, cachedAPIKey](cfg.APIKeyCacheMaxEntries, hashSHA256Key)
	}

	return a, nil
}

func parsePublicKeyPEM(pemBytes []byte) (any, []string, error) {
	block, _ := pem.Decode(pemBytes)
	if block == nil {
		return nil, nil, errors.New("no PEM block found")
	}
	var parsed any
	var err error
	switch block.Type {
	case "PUBLIC KEY":
		parsed, err = x509.ParsePKIXPublicKey(block.Bytes)
	case "RSA PUBLIC KEY":
		parsed, err = x509.ParsePKCS1PublicKey(block.Bytes)
	case "CERTIFICATE":
		cert, certErr := x509.ParseCertificate(block.Bytes)
		if certErr != nil {
			return nil, nil, certErr
		}
		parsed = cert.PublicKey
	default:
		return nil, nil, fmt.Errorf("unsupported PEM block type %q", block.Type)
	}
	if err != nil {
		return nil, nil, err
	}

	switch parsed.(type) {
	case *rsa.PublicKey:
		return parsed, []string{
			jwt.SigningMethodRS256.Alg(),
			jwt.SigningMethodRS384.Alg(),
			jwt.SigningMethodRS512.Alg(),
		}, nil
	case *ecdsa.PublicKey:
		return parsed, []string{
			jwt.SigningMethodES256.Alg(),
			jwt.SigningMethodES384.Alg(),
			jwt.SigningMethodES512.Alg(),
		}, nil
	case ed25519.PublicKey:
		return parsed, []string{jwt.SigningMethodEdDSA.Alg()}, nil
	default:
		return nil, nil, fmt.Errorf("unsupported public key type %T", parsed)
	}
}

// isValidUserID rejects empty IDs and Redis Cluster hash-tag delimiters ('{', '}')
// so every user's keys are guaranteed to land on a single hash slot.
func isValidUserID(userID string) bool {
	return userID != "" && !strings.ContainsAny(userID, "{}")
}

// Authenticate extracts and verifies a credential from HTTP headers.
func (a *Authenticator) Authenticate(ctx context.Context, headers map[string]string) (*UserIdentity, error) {
	h := a.metrics.load()
	token := a.extractToken(headers)
	if token == "" {
		if h != nil {
			h.authNoneUnauthorized.Inc()
		}
		return nil, ErrUnauthorized
	}

	// If API key prefix matches, route straight to API key auth even if the key contains dots.
	if a.cfg.allowsAPIKey() && a.cfg.APIKeyPrefix != "" && strings.HasPrefix(token, a.cfg.APIKeyPrefix) {
		return a.verifyAPIKey(ctx, token)
	}

	if a.cfg.allowsJWT() && strings.Count(token, ".") == 2 {
		id, err := a.verifyJWT(token)
		if err == nil {
			if h != nil {
				h.authJWTOK.Inc()
			}
			return id, nil
		}
		if !a.cfg.allowsAPIKey() {
			if h != nil {
				h.authJWTUnauthorized.Inc()
			}
			return nil, err
		}
		// Fall through in "both" mode so API keys containing two dots still authenticate.
	}

	if a.cfg.allowsAPIKey() {
		return a.verifyAPIKey(ctx, token)
	}
	if h != nil {
		h.authNoneUnauthorized.Inc()
	}
	return nil, ErrUnauthorized
}

func (a *Authenticator) extractToken(headers map[string]string) string {
	if len(headers) == 0 {
		return ""
	}
	// Fast path: check canonical and lowercase names directly with zero map scans.
	for _, spec := range a.headers {
		raw := headers[spec.raw]
		if raw == "" && spec.lower != spec.raw {
			raw = headers[spec.lower]
		}
		if tok := parseCredentialHeader(raw, spec.isAuth); tok != "" {
			return tok
		}
	}
	// Slow path: single scan for non-canonical header casing.
	for _, spec := range a.headers {
		for k, v := range headers {
			if strings.EqualFold(k, spec.raw) {
				if tok := parseCredentialHeader(v, spec.isAuth); tok != "" {
					return tok
				}
			}
		}
	}
	return ""
}

func parseCredentialHeader(raw string, isAuth bool) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	if isAuth {
		if len(trimmed) > 7 && strings.EqualFold(trimmed[:7], "Bearer ") {
			return strings.TrimSpace(trimmed[7:])
		}
		return ""
	}
	return trimmed
}

const legacyVirtualKeyPrefix = "sk-bf-"

func hasPrefixFold(s, prefix string) bool {
	return len(s) >= len(prefix) && strings.EqualFold(s[:len(prefix)], prefix)
}

// ShouldPassthroughVirtualKey reports whether an HTTP request carries a legacy
// Bifrost virtual key (x-bf-vk or sk-bf-*) and no usergate API key prefix, so
// dual-mode deployments can delegate legacy callers to the governance plugin.
func (a *Authenticator) ShouldPassthroughVirtualKey(headers map[string]string) bool {
	if len(headers) == 0 {
		return false
	}
	// Never let a usergate-prefixed API key bypass usergate by smuggling x-bf-vk.
	if a.cfg.APIKeyPrefix != "" {
		if tok := a.extractToken(headers); hasPrefixFold(tok, a.cfg.APIKeyPrefix) {
			return false
		}
	}
	for k, v := range headers {
		trimmed := strings.TrimSpace(v)
		if trimmed == "" {
			continue
		}
		switch {
		case strings.EqualFold(k, "x-bf-vk"):
			return true
		case strings.EqualFold(k, "Authorization"):
			if hasPrefixFold(trimmed, "bearer ") {
				tok := strings.TrimSpace(trimmed[7:])
				if hasPrefixFold(tok, legacyVirtualKeyPrefix) {
					return true
				}
			}
		case strings.EqualFold(k, "x-api-key"),
			strings.EqualFold(k, "x-goog-api-key"),
			strings.EqualFold(k, "api-key"),
			strings.EqualFold(k, "xi-api-key"):
			if hasPrefixFold(trimmed, legacyVirtualKeyPrefix) {
				return true
			}
		}
	}
	return false
}

func (a *Authenticator) keyFunc(t *jwt.Token) (any, error) {
	switch t.Method.(type) {
	case *jwt.SigningMethodHMAC:
		if len(a.hmacSecret) == 0 {
			return nil, ErrUnauthorized
		}
		return a.hmacSecret, nil
	case *jwt.SigningMethodRSA, *jwt.SigningMethodECDSA, *jwt.SigningMethodEd25519:
		if a.publicKey == nil {
			return nil, ErrUnauthorized
		}
		return a.publicKey, nil
	default:
		return nil, ErrUnauthorized
	}
}

func (a *Authenticator) verifyJWT(tokenStr string) (*UserIdentity, error) {
	if a.usesDefaultClaims {
		var claims defaultJWTClaims
		token, err := a.parser.ParseWithClaims(tokenStr, &claims, a.keyFunc)
		if err != nil || !token.Valid || claims.Disabled || !isValidUserID(claims.Subject) {
			return nil, ErrUnauthorized
		}
		id := &UserIdentity{
			UserID:        claims.Subject,
			Tier:          claims.Tier,
			AllowedModels: claims.AllowedModels,
		}
		if claims.RPM > 0 {
			id.RPM = claims.RPM
		}
		if claims.TPM > 0 {
			id.TPM = claims.TPM
		}
		if claims.ReserveMicros > 0 {
			id.ReserveMicros = claims.ReserveMicros
		}
		return id, nil
	}

	claims := jwt.MapClaims{}
	token, err := a.parser.ParseWithClaims(tokenStr, claims, a.keyFunc)
	if err != nil || !token.Valid {
		return nil, ErrUnauthorized
	}

	userID := claimString(claims, a.cfg.ClaimUserID)
	if !isValidUserID(userID) {
		return nil, ErrUnauthorized
	}
	if disabled, ok := claims["disabled"].(bool); ok && disabled {
		return nil, ErrUnauthorized
	}
	id := &UserIdentity{
		UserID:        userID,
		Tier:          claimString(claims, a.cfg.ClaimTier),
		RPM:           claimInt64(claims, a.cfg.ClaimRPM),
		TPM:           claimInt64(claims, a.cfg.ClaimTPM),
		AllowedModels: claimStringSlice(claims, a.cfg.ClaimAllowedModels),
	}
	if rm := claimInt64(claims, "reserve_micros"); rm > 0 {
		id.ReserveMicros = rm
	}
	return id, nil
}

func (a *Authenticator) verifyAPIKey(ctx context.Context, rawKey string) (*UserIdentity, error) {
	h := a.metrics.load()
	if a.cfg.APIKeyPrefix != "" && !strings.HasPrefix(rawKey, a.cfg.APIKeyPrefix) {
		if h != nil {
			h.authAPIKeyUnauthorized.Inc()
		}
		return nil, ErrUnauthorized
	}

	keySum := sha256.Sum256([]byte(rawKey))
	now := a.nowFunc()
	if cached, ok := a.apiKeyCache.Get(keySum, now); ok {
		if !cached.found || cached.identity == nil || cached.identity.Disabled || !isValidUserID(cached.identity.UserID) {
			if h != nil {
				h.cacheNegHit.Inc()
				h.authAPIKeyUnauthorized.Inc()
			}
			return nil, ErrUnauthorized
		}
		if h != nil {
			h.cacheHit.Inc()
			h.authAPIKeyOK.Inc()
		}
		return cached.identity, nil
	}

	if h != nil {
		h.cacheMiss.Inc()
	}
	if a.lookup == nil {
		if h != nil {
			h.authAPIKeyUnauthorized.Inc()
		}
		return nil, ErrUnauthorized
	}
	keyHashHex := hex.EncodeToString(keySum[:])
	identity, found, err := a.lookup.LookupAPIKey(ctx, keyHashHex)
	if err != nil {
		if h != nil {
			h.cacheL2Error.Inc()
			h.authAPIKeyError.Inc()
		}
		return nil, err
	}
	if !found || identity == nil || identity.Disabled || !isValidUserID(identity.UserID) {
		if h != nil {
			h.cacheL2Miss.Inc()
			h.authAPIKeyUnauthorized.Inc()
		}
		if a.negativeTTL > 0 {
			a.apiKeyCache.Set(keySum, cachedAPIKey{found: false}, now.Add(a.negativeTTL))
		}
		return nil, ErrUnauthorized
	}
	if h != nil {
		h.cacheL2Hit.Inc()
		h.authAPIKeyOK.Inc()
	}
	if a.positiveTTL > 0 {
		a.apiKeyCache.Set(keySum, cachedAPIKey{found: true, identity: identity}, now.Add(a.positiveTTL))
	}
	return identity, nil
}

func claimString(claims jwt.MapClaims, key string) string {
	if key == "" {
		return ""
	}
	v, ok := claims[key]
	if !ok || v == nil {
		return ""
	}
	s, ok := v.(string)
	if !ok {
		return ""
	}
	return s
}

func claimInt64(claims jwt.MapClaims, key string) int64 {
	if key == "" {
		return 0
	}
	v, ok := claims[key]
	if !ok || v == nil {
		return 0
	}
	switch n := v.(type) {
	case float64:
		if n > 0 && !math.IsInf(n, 0) && n < float64(math.MaxInt64) {
			return int64(n)
		}
	case int64:
		if n > 0 {
			return n
		}
	case string:
		if parsed, err := strconv.ParseInt(strings.TrimSpace(n), 10, 64); err == nil && parsed > 0 {
			return parsed
		}
	}
	return 0
}

func claimStringSlice(claims jwt.MapClaims, key string) []string {
	if key == "" {
		return nil
	}
	v, ok := claims[key]
	if !ok || v == nil {
		return nil
	}
	switch s := v.(type) {
	case []string:
		return s
	case []any:
		out := make([]string, 0, len(s))
		for _, item := range s {
			if str, ok := item.(string); ok && str != "" {
				out = append(out, str)
			}
		}
		return out
	case string:
		if s == "" {
			return nil
		}
		parts := strings.Split(s, ",")
		out := make([]string, 0, len(parts))
		for _, p := range parts {
			if trimmed := strings.TrimSpace(p); trimmed != "" {
				out = append(out, trimmed)
			}
		}
		return out
	}
	return nil
}

// IsModelAllowed reports whether model is permitted by the user's allowlist.
// An empty allowlist or "*" permits every model. Entries ending in "*" match by prefix.
func IsModelAllowed(allowed []string, model string) bool {
	if len(allowed) == 0 || model == "" {
		return true
	}
	for _, pattern := range allowed {
		if pattern == "*" || pattern == model {
			return true
		}
		if strings.HasSuffix(pattern, "*") {
			prefix := strings.TrimSuffix(pattern, "*")
			if strings.HasPrefix(model, prefix) {
				return true
			}
		}
	}
	return false
}
