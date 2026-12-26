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
	"unicode"

	"github.com/golang-jwt/jwt/v5"
)

// ErrUnauthorized is returned when a request lacks valid credentials or the user is disabled.
var ErrUnauthorized = errors.New("usergate: unauthorized")

// Sentinel errors returned by usergate admin operations.
var (
	ErrInvalidUserID         = errors.New("usergate: invalid user_id")
	ErrInvalidAPIKeyHash     = errors.New("usergate: invalid api key hash")
	ErrAdminStoreUnavailable = errors.New("usergate: admin store unavailable")
)

// UserIdentity holds the compact per-user auth and quota attributes resolved for a request.
type UserIdentity struct {
	UserID        string   `json:"user_id"`
	Tier          string   `json:"tier,omitempty"`
	RPM           int64    `json:"rpm,omitempty"`
	TPM           int64    `json:"tpm,omitempty"`
	ReserveMicros int64    `json:"reserve_micros,omitempty"`
	AllowedModels []string `json:"allowed_models,omitempty"`
	AllowedRelays []string `json:"allowed_relays,omitempty"`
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
	AllowedRelays []string `json:"allowed_relays,omitempty"`
	Disabled      bool     `json:"disabled,omitempty"`
}

// Authenticator verifies stateless JWTs and L1-cached API keys.
// Memory is strictly bounded by the sharded LRU capacity (O(cache_cap), never O(Users)).
type Authenticator struct {
	cfg               AuthConfig
	headers           []headerSpec
	usesDefaultClaims bool

	hmacSecret       []byte
	staticPublicKeys []any
	jwks             *jwksCache
	allowedIssuers   map[string]struct{}
	validMethods     []string
	parser           *jwt.Parser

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
		methodSet := make(map[string]struct{}, 10)
		addMethod := func(m string) {
			if _, ok := methodSet[m]; !ok {
				methodSet[m] = struct{}{}
				a.validMethods = append(a.validMethods, m)
			}
		}

		if secret := secretVal(cfg.JWTSecret); secret != "" {
			a.hmacSecret = []byte(secret)
			addMethod(jwt.SigningMethodHS256.Alg())
			addMethod(jwt.SigningMethodHS384.Alg())
			addMethod(jwt.SigningMethodHS512.Alg())
		}
		if pemStr := secretVal(cfg.JWTPublicKeyPEM); pemStr != "" {
			pubKeys, pubMethods, err := parseAllPublicKeysPEM([]byte(pemStr))
			if err != nil {
				return nil, fmt.Errorf("usergate: invalid jwt public key pem: %w", err)
			}
			a.staticPublicKeys = pubKeys
			for _, m := range pubMethods {
				addMethod(m)
			}
		}
		if len(cfg.JWTJWKSURLs) > 0 {
			jc, err := newJWKSCache(cfg.JWTJWKSURLs, time.Duration(cfg.JWTJWKSRefreshSeconds)*time.Second, a.staticPublicKeys)
			if err != nil {
				return nil, err
			}
			a.jwks = jc
			// Allow all standard asymmetric algorithms so JWKS key rotations work without restarts.
			for _, m := range []string{
				jwt.SigningMethodES256.Alg(),
				jwt.SigningMethodES384.Alg(),
				jwt.SigningMethodES512.Alg(),
				jwt.SigningMethodRS256.Alg(),
				jwt.SigningMethodRS384.Alg(),
				jwt.SigningMethodRS512.Alg(),
				jwt.SigningMethodEdDSA.Alg(),
			} {
				addMethod(m)
			}
		}
		if len(a.validMethods) == 0 {
			return nil, errors.New("usergate: jwt auth enabled but neither jwt_secret, jwt_public_key_pem, nor jwt_jwks_urls is set")
		}

		if cfg.JWTIssuer != "" || len(cfg.JWTIssuers) > 0 {
			a.allowedIssuers = make(map[string]struct{}, 1+len(cfg.JWTIssuers))
			if cfg.JWTIssuer != "" {
				a.allowedIssuers[cfg.JWTIssuer] = struct{}{}
			}
			for _, iss := range cfg.JWTIssuers {
				if trimmed := strings.TrimSpace(iss); trimmed != "" {
					a.allowedIssuers[trimmed] = struct{}{}
				}
			}
		}

		opts := []jwt.ParserOption{
			jwt.WithValidMethods(a.validMethods),
			jwt.WithExpirationRequired(),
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

// Close stops any background JWKS refresh goroutine owned by this Authenticator.
func (a *Authenticator) Close() {
	if a != nil && a.jwks != nil {
		a.jwks.Close()
	}
}

// InvalidateAPIKeyHash removes a key hash from the local L1 API key cache.
// It is a safe no-op when API key caching is disabled or the hash is invalid.
func (a *Authenticator) InvalidateAPIKeyHash(keyHashHex string) {
	if a == nil || a.apiKeyCache == nil || ValidateAPIKeyHash(keyHashHex) != nil {
		return
	}
	var keySum [sha256.Size]byte
	if _, err := hex.Decode(keySum[:], []byte(keyHashHex)); err != nil {
		return
	}
	a.apiKeyCache.Delete(keySum)
}

func methodsForPublicKey(parsed any) []string {
	switch parsed.(type) {
	case *rsa.PublicKey:
		return []string{
			jwt.SigningMethodRS256.Alg(),
			jwt.SigningMethodRS384.Alg(),
			jwt.SigningMethodRS512.Alg(),
		}
	case *ecdsa.PublicKey:
		return []string{
			jwt.SigningMethodES256.Alg(),
			jwt.SigningMethodES384.Alg(),
			jwt.SigningMethodES512.Alg(),
		}
	case ed25519.PublicKey:
		return []string{jwt.SigningMethodEdDSA.Alg()}
	default:
		return nil
	}
}

func parseAllPublicKeysPEM(pemBytes []byte) ([]any, []string, error) {
	var keys []any
	var methods []string
	seen := make(map[string]struct{}, 6)
	rest := pemBytes
	for {
		block, remaining := pem.Decode(rest)
		if block == nil {
			break
		}
		rest = remaining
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
		pubMethods := methodsForPublicKey(parsed)
		if len(pubMethods) == 0 {
			return nil, nil, fmt.Errorf("unsupported public key type %T", parsed)
		}
		keys = append(keys, parsed)
		for _, m := range pubMethods {
			if _, ok := seen[m]; !ok {
				seen[m] = struct{}{}
				methods = append(methods, m)
			}
		}
	}
	if len(keys) == 0 {
		return nil, nil, errors.New("no PEM block found")
	}
	return keys, methods, nil
}

// isValidUserID rejects empty IDs and Redis Cluster hash-tag delimiters ('{', '}')
// so every user's keys are guaranteed to land on a single hash slot.
func isValidUserID(userID string) bool {
	return userID != "" && !strings.ContainsAny(userID, "{}")
}

// ValidateUserID checks that userID is safe for Redis Cluster hash tags, HTTP paths,
// and admin storage: non-empty, <= 128 bytes, no '{'/'}', no whitespace, and no ASCII
// control characters.
func ValidateUserID(userID string) error {
	if userID == "" || len(userID) > 128 {
		return ErrInvalidUserID
	}
	for _, r := range userID {
		if r == '{' || r == '}' || r < 0x20 || r == 0x7f || unicode.IsSpace(r) {
			return ErrInvalidUserID
		}
	}
	return nil
}

// ValidateAPIKeyHash checks that keyHashHex is a 64-character lowercase hex SHA-256 digest.
func ValidateAPIKeyHash(keyHashHex string) error {
	if len(keyHashHex) != sha256.Size*2 {
		return ErrInvalidAPIKeyHash
	}
	for i := 0; i < len(keyHashHex); i++ {
		c := keyHashHex[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return ErrInvalidAPIKeyHash
		}
	}
	return nil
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

func keyMatchesMethod(method jwt.SigningMethod, key any) bool {
	switch method.(type) {
	case *jwt.SigningMethodECDSA:
		_, ok := key.(*ecdsa.PublicKey)
		return ok
	case *jwt.SigningMethodRSA:
		_, ok := key.(*rsa.PublicKey)
		return ok
	case *jwt.SigningMethodEd25519:
		_, ok := key.(ed25519.PublicKey)
		return ok
	default:
		return false
	}
}

func (a *Authenticator) isIssuerAllowed(issuer string) bool {
	if len(a.allowedIssuers) == 0 {
		return true
	}
	_, ok := a.allowedIssuers[issuer]
	return ok
}

func (a *Authenticator) parseWithClaims(tokenStr string, claims jwt.Claims) (*jwt.Token, error) {
	var triedKey any
	tok, err := a.parser.ParseWithClaims(tokenStr, claims, func(t *jwt.Token) (any, error) {
		if _, isHMAC := t.Method.(*jwt.SigningMethodHMAC); isHMAC {
			if len(a.hmacSecret) == 0 {
				return nil, ErrUnauthorized
			}
			triedKey = a.hmacSecret
			return a.hmacSecret, nil
		}
		if a.jwks != nil {
			if snap := a.jwks.snapshot.Load(); snap != nil {
				if kid, ok := t.Header["kid"].(string); ok && kid != "" {
					if key, found := snap.byKID[kid]; found && keyMatchesMethod(t.Method, key) {
						triedKey = key
						return key, nil
					}
				}
				for _, key := range snap.keys {
					if keyMatchesMethod(t.Method, key) {
						triedKey = key
						return key, nil
					}
				}
			}
		}
		for _, key := range a.staticPublicKeys {
			if keyMatchesMethod(t.Method, key) {
				triedKey = key
				return key, nil
			}
		}
		return nil, ErrUnauthorized
	})
	if err == nil && tok != nil && tok.Valid {
		return tok, nil
	}
	// If the fast-path key didn't verify and it wasn't an HMAC token, try remaining matching candidate keys.
	if _, isHMAC := triedKey.([]byte); !isHMAC {
		var candidates []any
		if a.jwks != nil {
			if snap := a.jwks.snapshot.Load(); snap != nil {
				candidates = snap.keys
			}
		} else {
			candidates = a.staticPublicKeys
		}
		for _, cand := range candidates {
			if cand == triedKey {
				continue
			}
			candidate := cand
			tok, err = a.parser.ParseWithClaims(tokenStr, claims, func(t *jwt.Token) (any, error) {
				if !keyMatchesMethod(t.Method, candidate) {
					return nil, ErrUnauthorized
				}
				return candidate, nil
			})
			if err == nil && tok != nil && tok.Valid {
				return tok, nil
			}
		}
	}
	if err == nil {
		return nil, ErrUnauthorized
	}
	return nil, err
}

func (a *Authenticator) verifyJWT(tokenStr string) (*UserIdentity, error) {
	if a.usesDefaultClaims {
		var claims defaultJWTClaims
		token, err := a.parseWithClaims(tokenStr, &claims)
		if err != nil || !token.Valid || claims.Disabled || !isValidUserID(claims.Subject) || !a.isIssuerAllowed(claims.Issuer) {
			return nil, ErrUnauthorized
		}
		id := &UserIdentity{
			UserID:        claims.Subject,
			Tier:          claims.Tier,
			AllowedModels: claims.AllowedModels,
			AllowedRelays: claims.AllowedRelays,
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
	token, err := a.parseWithClaims(tokenStr, claims)
	if err != nil || !token.Valid || !a.isIssuerAllowed(claimString(claims, "iss")) {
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
		AllowedRelays: claimStringSlice(claims, "allowed_relays"),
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

// IsRelayAllowed reports whether relayName is permitted by the user's relay grants.
// Relays are deny-by-default: an empty allowlist or empty relayName is denied.
func IsRelayAllowed(allowed []string, relayName string) bool {
	if len(allowed) == 0 || relayName == "" {
		return false
	}
	for _, entry := range allowed {
		if entry == "*" || entry == relayName {
			return true
		}
	}
	return false
}
