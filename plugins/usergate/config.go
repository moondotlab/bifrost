package usergate

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"

	"github.com/bytedance/sonic"
	"github.com/maximhq/bifrost/core/schemas"
)

// PluginName is the built-in plugin identifier for usergate.
const PluginName = "usergate"

const (
	AuthModeJWT    = "jwt"
	AuthModeAPIKey = "apikey"
	AuthModeBoth   = "both"

	defaultClaimUserID        = "sub"
	defaultClaimTier          = "tier"
	defaultClaimRPM           = "rpm"
	defaultClaimTPM           = "tpm"
	defaultClaimAllowedModels = "allowed_models"

	microsPerUSD int64 = 1_000_000

	defaultAPIKeyCacheMaxEntries        = 100000
	defaultAPIKeyCacheTTLSeconds        = 30
	defaultAPIKeyNegativeCacheTTLSec    = 5
	defaultRedisKeyPrefix               = "ug"
	defaultRedisPoolSize                = 64
	defaultRedisDialTimeoutMs           = 5000
	defaultRedisReadTimeoutMs           = 2000
	defaultRedisWriteTimeoutMs          = 2000
	defaultRPM                    int64 = 60
	defaultTPM                    int64 = 100000
	defaultReserveMicros          int64 = 50000 // $0.05 in micro-dollars
	defaultReservationTTLSeconds        = 600
	defaultRateLimitWindowSeconds       = 60
	defaultSettleQueueCapacity          = 65536
	defaultSettleWorkers                = 16
	defaultShutdownTimeoutMs            = 5000
	defaultClickHouseDatabase           = "default"
	defaultClickHouseTable              = "user_usage_events"
	defaultClickHouseDialTimeoutMs      = 10000
	defaultClickHouseWriteTimeoutMs     = 10000
	defaultClickHouseQueueCap           = 65536
	defaultClickHouseBatchSize          = 1000
	defaultClickHouseFlushIntMs         = 1000
	defaultClickHouseRetentionDay       = 90
)

var defaultAuthHeaders = []string{"Authorization", "x-api-key"}
var defaultBypassPaths = []string{"/health", "/livez", "/readyz", "/metrics"}

// Config holds the runtime configuration for the embedded usergate plugin.
type Config struct {
	Enabled     bool             `json:"enabled,omitempty"`
	Auth        AuthConfig       `json:"auth,omitempty"`
	Redis       RedisConfig      `json:"redis,omitempty"`
	Quota       QuotaConfig      `json:"quota,omitempty"`
	ClickHouse  ClickHouseConfig `json:"clickhouse,omitempty"`
	BypassPaths []string         `json:"bypass_paths,omitempty"`
}

// AuthConfig configures stateless JWT verification and L1-cached API key auth.
type AuthConfig struct {
	Mode                          string             `json:"mode,omitempty"`
	Headers                       []string           `json:"headers,omitempty"`
	JWTSecret                     *schemas.SecretVar `json:"jwt_secret,omitempty"`
	JWTPublicKeyPEM               *schemas.SecretVar `json:"jwt_public_key_pem,omitempty"`
	JWTIssuer                     string             `json:"jwt_issuer,omitempty"`
	JWTIssuers                    []string           `json:"jwt_issuers,omitempty"`
	JWTJWKSURLs                   []string           `json:"jwt_jwks_urls,omitempty"`
	JWTJWKSRefreshSeconds         int                `json:"jwt_jwks_refresh_seconds,omitempty"`
	JWTAudience                   string             `json:"jwt_audience,omitempty"`
	ClaimUserID                   string             `json:"claim_user_id,omitempty"`
	ClaimTier                     string             `json:"claim_tier,omitempty"`
	ClaimRPM                      string             `json:"claim_rpm,omitempty"`
	ClaimTPM                      string             `json:"claim_tpm,omitempty"`
	ClaimAllowedModels            string             `json:"claim_allowed_models,omitempty"`
	APIKeyCacheMaxEntries         int                `json:"api_key_cache_max_entries,omitempty"`
	APIKeyCacheTTLSeconds         int                `json:"api_key_cache_ttl_seconds,omitempty"`
	APIKeyNegativeCacheTTLSeconds int                `json:"api_key_negative_cache_ttl_seconds,omitempty"`
	APIKeyPrefix                  string             `json:"api_key_prefix,omitempty"`
	PassthroughVirtualKeys        bool               `json:"passthrough_virtual_keys,omitempty"`
}

func (a AuthConfig) allowsJWT() bool {
	return a.Mode == AuthModeJWT || a.Mode == AuthModeBoth
}

func (a AuthConfig) allowsAPIKey() bool {
	return a.Mode == AuthModeAPIKey || a.Mode == AuthModeBoth
}

// RedisConfig configures standalone Redis or Redis Cluster for atomic quota state.
type RedisConfig struct {
	Addrs                 []string           `json:"addrs,omitempty"`
	ForceCluster          bool               `json:"force_cluster,omitempty"`
	Username              *schemas.SecretVar `json:"username,omitempty"`
	Password              *schemas.SecretVar `json:"password,omitempty"`
	DB                    int                `json:"db,omitempty"`
	KeyPrefix             string             `json:"key_prefix,omitempty"`
	UseTLS                bool               `json:"use_tls,omitempty"`
	TLSInsecureSkipVerify bool               `json:"tls_insecure_skip_verify,omitempty"`
	PoolSize              int                `json:"pool_size,omitempty"`
	DialTimeoutMs         int                `json:"dial_timeout_ms,omitempty"`
	ReadTimeoutMs         int                `json:"read_timeout_ms,omitempty"`
	WriteTimeoutMs        int                `json:"write_timeout_ms,omitempty"`
	FailOpen              bool               `json:"fail_open,omitempty"`
}

// QuotaConfig configures per-user RPM/TPM rate limits and reserve/settle billing.
// Monetary amounts use micro-dollars (1 USD = 1_000_000 micros) to avoid float drift.
// Pointer fields distinguish unset (apply default) from explicit 0 (unlimited / no reserve).
type QuotaConfig struct {
	DefaultRPM             *int64 `json:"default_rpm,omitempty"`
	DefaultTPM             *int64 `json:"default_tpm,omitempty"`
	EnforceBalance         *bool  `json:"enforce_balance,omitempty"`
	DefaultReserveMicros   *int64 `json:"default_reserve_micros,omitempty"`
	ReservationTTLSeconds  int    `json:"reservation_ttl_seconds,omitempty"`
	RateLimitWindowSeconds int    `json:"rate_limit_window_seconds,omitempty"`
	SettleQueueCapacity    int    `json:"settle_queue_capacity,omitempty"`
	SettleWorkers          int    `json:"settle_workers,omitempty"`
	ShutdownTimeoutMs      int    `json:"shutdown_timeout_ms,omitempty"`
}

func (q QuotaConfig) defaultRPMValue() int64 {
	if q.DefaultRPM == nil {
		return 0
	}
	return *q.DefaultRPM
}

func (q QuotaConfig) defaultTPMValue() int64 {
	if q.DefaultTPM == nil {
		return 0
	}
	return *q.DefaultTPM
}

func (q QuotaConfig) defaultReserveMicrosValue() int64 {
	if q.DefaultReserveMicros == nil {
		return 0
	}
	return *q.DefaultReserveMicros
}

func (q QuotaConfig) shouldEnforceBalance(hasRedis bool) bool {
	if q.EnforceBalance != nil {
		return *q.EnforceBalance
	}
	return hasRedis
}

// ClickHouseConfig configures the bounded async ClickHouse usage sink.
type ClickHouseConfig struct {
	Enabled               bool               `json:"enabled,omitempty"`
	Addrs                 []string           `json:"addrs,omitempty"`
	Database              string             `json:"database,omitempty"`
	Table                 string             `json:"table,omitempty"`
	Username              *schemas.SecretVar `json:"username,omitempty"`
	Password              *schemas.SecretVar `json:"password,omitempty"`
	Secure                bool               `json:"secure,omitempty"`
	TLSInsecureSkipVerify bool               `json:"tls_insecure_skip_verify,omitempty"`
	DialTimeoutMs         int                `json:"dial_timeout_ms,omitempty"`
	WriteTimeoutMs        int                `json:"write_timeout_ms,omitempty"`
	QueueCapacity         int                `json:"queue_capacity,omitempty"`
	BatchSize             int                `json:"batch_size,omitempty"`
	FlushIntervalMs       int                `json:"flush_interval_ms,omitempty"`
	RetentionDays         int                `json:"retention_days,omitempty"`
	AutoCreateTable       *bool              `json:"auto_create_table,omitempty"`
}

// IsEnabledFromEnv reports whether BIFROST_USERGATE_ENABLED is set to a truthy value.
func IsEnabledFromEnv() bool {
	return parseEnvBool("BIFROST_USERGATE_ENABLED")
}

// ConfigFromEnv constructs a Config populated from BIFROST_USERGATE_* environment variables.
func ConfigFromEnv() *Config {
	cfg := &Config{
		Enabled: IsEnabledFromEnv(),
		Auth: AuthConfig{
			Mode:                   strings.ToLower(strings.TrimSpace(os.Getenv("BIFROST_USERGATE_AUTH_MODE"))),
			PassthroughVirtualKeys: parseEnvBool("BIFROST_USERGATE_PASSTHROUGH_VIRTUAL_KEYS"),
		},
		Redis: RedisConfig{
			ForceCluster: parseEnvBool("BIFROST_USERGATE_REDIS_FORCE_CLUSTER"),
			UseTLS:       parseEnvBool("BIFROST_USERGATE_REDIS_TLS"),
			FailOpen:     parseEnvBool("BIFROST_USERGATE_REDIS_FAIL_OPEN"),
			KeyPrefix:    strings.TrimSpace(os.Getenv("BIFROST_USERGATE_REDIS_KEY_PREFIX")),
		},
		ClickHouse: ClickHouseConfig{
			Database: strings.TrimSpace(os.Getenv("BIFROST_USERGATE_CLICKHOUSE_DATABASE")),
			Table:    strings.TrimSpace(os.Getenv("BIFROST_USERGATE_CLICKHOUSE_TABLE")),
			Secure:   parseEnvBool("BIFROST_USERGATE_CLICKHOUSE_SECURE"),
		},
	}

	if v := strings.TrimSpace(os.Getenv("BIFROST_USERGATE_JWT_SECRET")); v != "" {
		cfg.Auth.JWTSecret = schemas.NewSecretVar(v)
	}
	if v := strings.TrimSpace(os.Getenv("BIFROST_USERGATE_JWT_PUBLIC_KEY_PEM")); v != "" {
		cfg.Auth.JWTPublicKeyPEM = schemas.NewSecretVar(v)
	}
	if v := strings.TrimSpace(os.Getenv("BIFROST_USERGATE_JWT_ISSUER")); v != "" {
		cfg.Auth.JWTIssuer = v
	}
	if issuers := splitCSVEnv("BIFROST_USERGATE_JWT_ISSUERS"); len(issuers) > 0 {
		cfg.Auth.JWTIssuers = issuers
	}
	if jwksURLs := splitCSVEnv("BIFROST_USERGATE_JWT_JWKS_URLS"); len(jwksURLs) > 0 {
		cfg.Auth.JWTJWKSURLs = jwksURLs
	}
	if v := os.Getenv("BIFROST_USERGATE_JWT_JWKS_REFRESH_SECONDS"); v != "" {
		if n, err := strconv.Atoi(strings.TrimSpace(v)); err == nil && n > 0 {
			cfg.Auth.JWTJWKSRefreshSeconds = n
		}
	}
	if v := strings.TrimSpace(os.Getenv("BIFROST_USERGATE_JWT_AUDIENCE")); v != "" {
		cfg.Auth.JWTAudience = v
	}
	if v := strings.TrimSpace(os.Getenv("BIFROST_USERGATE_API_KEY_PREFIX")); v != "" {
		cfg.Auth.APIKeyPrefix = v
	}
	if v := os.Getenv("BIFROST_USERGATE_API_KEY_CACHE_MAX_ENTRIES"); v != "" {
		if n, err := strconv.Atoi(strings.TrimSpace(v)); err == nil && n > 0 {
			cfg.Auth.APIKeyCacheMaxEntries = n
		}
	}

	if addrs := splitCSVEnv("BIFROST_USERGATE_REDIS_ADDRS"); len(addrs) > 0 {
		cfg.Redis.Addrs = addrs
	}
	if v := strings.TrimSpace(os.Getenv("BIFROST_USERGATE_REDIS_USERNAME")); v != "" {
		cfg.Redis.Username = schemas.NewSecretVar(v)
	}
	if v := os.Getenv("BIFROST_USERGATE_REDIS_PASSWORD"); v != "" {
		cfg.Redis.Password = schemas.NewSecretVar(v)
	}

	if v := strings.TrimSpace(os.Getenv("BIFROST_USERGATE_DEFAULT_RPM")); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil && n >= 0 {
			cfg.Quota.DefaultRPM = schemas.Ptr(n)
		}
	}
	if v := strings.TrimSpace(os.Getenv("BIFROST_USERGATE_DEFAULT_TPM")); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil && n >= 0 {
			cfg.Quota.DefaultTPM = schemas.Ptr(n)
		}
	}
	if v := strings.TrimSpace(os.Getenv("BIFROST_USERGATE_DEFAULT_RESERVE_MICROS")); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil && n >= 0 {
			cfg.Quota.DefaultReserveMicros = schemas.Ptr(n)
		}
	}
	if v, ok := os.LookupEnv("BIFROST_USERGATE_ENFORCE_BALANCE"); ok && strings.TrimSpace(v) != "" {
		b := parseEnvBool("BIFROST_USERGATE_ENFORCE_BALANCE")
		cfg.Quota.EnforceBalance = &b
	}

	if addrs := splitCSVEnv("BIFROST_USERGATE_CLICKHOUSE_ADDRS"); len(addrs) > 0 {
		cfg.ClickHouse.Addrs = addrs
		cfg.ClickHouse.Enabled = true
	}
	if v := strings.TrimSpace(os.Getenv("BIFROST_USERGATE_CLICKHOUSE_USERNAME")); v != "" {
		cfg.ClickHouse.Username = schemas.NewSecretVar(v)
	}
	if v := os.Getenv("BIFROST_USERGATE_CLICKHOUSE_PASSWORD"); v != "" {
		cfg.ClickHouse.Password = schemas.NewSecretVar(v)
	}

	return cfg
}

func (c *Config) applyDefaults() {
	if c.Auth.Mode == "" {
		c.Auth.Mode = AuthModeBoth
	} else {
		c.Auth.Mode = strings.ToLower(strings.TrimSpace(c.Auth.Mode))
	}
	if len(c.Auth.Headers) == 0 {
		c.Auth.Headers = append([]string(nil), defaultAuthHeaders...)
	}
	if c.Auth.ClaimUserID == "" {
		c.Auth.ClaimUserID = defaultClaimUserID
	}
	if c.Auth.ClaimTier == "" {
		c.Auth.ClaimTier = defaultClaimTier
	}
	if c.Auth.ClaimRPM == "" {
		c.Auth.ClaimRPM = defaultClaimRPM
	}
	if c.Auth.ClaimTPM == "" {
		c.Auth.ClaimTPM = defaultClaimTPM
	}
	if c.Auth.ClaimAllowedModels == "" {
		c.Auth.ClaimAllowedModels = defaultClaimAllowedModels
	}
	if c.Auth.APIKeyCacheMaxEntries <= 0 {
		c.Auth.APIKeyCacheMaxEntries = defaultAPIKeyCacheMaxEntries
	}
	if c.Auth.APIKeyCacheTTLSeconds <= 0 {
		c.Auth.APIKeyCacheTTLSeconds = defaultAPIKeyCacheTTLSeconds
	}
	if c.Auth.APIKeyNegativeCacheTTLSeconds <= 0 {
		c.Auth.APIKeyNegativeCacheTTLSeconds = defaultAPIKeyNegativeCacheTTLSec
	}
	if len(c.Auth.JWTJWKSURLs) > 0 && c.Auth.JWTJWKSRefreshSeconds <= 0 {
		c.Auth.JWTJWKSRefreshSeconds = defaultJWKSRefreshSeconds
	}

	if c.Redis.KeyPrefix == "" {
		c.Redis.KeyPrefix = defaultRedisKeyPrefix
	}
	if c.Redis.PoolSize <= 0 {
		c.Redis.PoolSize = defaultRedisPoolSize
	}
	if c.Redis.DialTimeoutMs <= 0 {
		c.Redis.DialTimeoutMs = defaultRedisDialTimeoutMs
	}
	if c.Redis.ReadTimeoutMs <= 0 {
		c.Redis.ReadTimeoutMs = defaultRedisReadTimeoutMs
	}
	if c.Redis.WriteTimeoutMs <= 0 {
		c.Redis.WriteTimeoutMs = defaultRedisWriteTimeoutMs
	}

	if c.Quota.DefaultRPM == nil && len(c.Redis.Addrs) > 0 {
		c.Quota.DefaultRPM = schemas.Ptr(defaultRPM)
	} else if c.Quota.DefaultRPM != nil && *c.Quota.DefaultRPM < 0 {
		c.Quota.DefaultRPM = schemas.Ptr(int64(0))
	}
	if c.Quota.DefaultTPM == nil && len(c.Redis.Addrs) > 0 {
		c.Quota.DefaultTPM = schemas.Ptr(defaultTPM)
	} else if c.Quota.DefaultTPM != nil && *c.Quota.DefaultTPM < 0 {
		c.Quota.DefaultTPM = schemas.Ptr(int64(0))
	}
	if c.Quota.DefaultReserveMicros == nil {
		c.Quota.DefaultReserveMicros = schemas.Ptr(defaultReserveMicros)
	} else if *c.Quota.DefaultReserveMicros < 0 {
		c.Quota.DefaultReserveMicros = schemas.Ptr(int64(0))
	}
	if c.Quota.ReservationTTLSeconds <= 0 {
		c.Quota.ReservationTTLSeconds = defaultReservationTTLSeconds
	}
	if c.Quota.RateLimitWindowSeconds <= 0 {
		c.Quota.RateLimitWindowSeconds = defaultRateLimitWindowSeconds
	}
	if c.Quota.SettleQueueCapacity <= 0 {
		c.Quota.SettleQueueCapacity = defaultSettleQueueCapacity
	}
	if c.Quota.SettleWorkers <= 0 {
		c.Quota.SettleWorkers = defaultSettleWorkers
	}
	if c.Quota.ShutdownTimeoutMs <= 0 {
		c.Quota.ShutdownTimeoutMs = defaultShutdownTimeoutMs
	}

	if c.ClickHouse.Database == "" {
		c.ClickHouse.Database = defaultClickHouseDatabase
	}
	if c.ClickHouse.Table == "" {
		c.ClickHouse.Table = defaultClickHouseTable
	}
	if c.ClickHouse.DialTimeoutMs <= 0 {
		c.ClickHouse.DialTimeoutMs = defaultClickHouseDialTimeoutMs
	}
	if c.ClickHouse.WriteTimeoutMs <= 0 {
		c.ClickHouse.WriteTimeoutMs = defaultClickHouseWriteTimeoutMs
	}
	if c.ClickHouse.QueueCapacity <= 0 {
		c.ClickHouse.QueueCapacity = defaultClickHouseQueueCap
	}
	if c.ClickHouse.BatchSize <= 0 {
		c.ClickHouse.BatchSize = defaultClickHouseBatchSize
	}
	if c.ClickHouse.FlushIntervalMs <= 0 {
		c.ClickHouse.FlushIntervalMs = defaultClickHouseFlushIntMs
	}
	if c.ClickHouse.RetentionDays <= 0 {
		c.ClickHouse.RetentionDays = defaultClickHouseRetentionDay
	}

	if len(c.BypassPaths) == 0 {
		c.BypassPaths = append([]string(nil), defaultBypassPaths...)
	}
}

// Validate checks configuration invariants after defaults have been applied.
func (c *Config) Validate() error {
	switch c.Auth.Mode {
	case AuthModeJWT, AuthModeAPIKey, AuthModeBoth:
	default:
		return fmt.Errorf("usergate: unsupported auth mode %q (use %q, %q, or %q)", c.Auth.Mode, AuthModeJWT, AuthModeAPIKey, AuthModeBoth)
	}
	if c.Auth.allowsJWT() && secretVal(c.Auth.JWTSecret) == "" && secretVal(c.Auth.JWTPublicKeyPEM) == "" && len(c.Auth.JWTJWKSURLs) == 0 {
		return errors.New("usergate: jwt auth enabled without jwt_secret, jwt_public_key_pem, or jwt_jwks_urls")
	}
	for _, rawURL := range c.Auth.JWTJWKSURLs {
		parsed, err := url.ParseRequestURI(rawURL)
		if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
			return fmt.Errorf("usergate: invalid jwt_jwks_url %q", rawURL)
		}
	}
	if strings.ContainsAny(c.Redis.KeyPrefix, "{}") {
		return fmt.Errorf("usergate: redis key_prefix %q must not contain '{' or '}'", c.Redis.KeyPrefix)
	}
	if c.ClickHouse.Enabled {
		if len(c.ClickHouse.Addrs) == 0 {
			return errors.New("usergate: clickhouse enabled without addrs")
		}
		if !clickHouseIdentRe.MatchString(c.ClickHouse.Database) {
			return fmt.Errorf("usergate: invalid clickhouse database identifier %q", c.ClickHouse.Database)
		}
		if !clickHouseIdentRe.MatchString(c.ClickHouse.Table) {
			return fmt.Errorf("usergate: invalid clickhouse table identifier %q", c.ClickHouse.Table)
		}
	}
	return nil
}

// MarshalForStorage serializes Config with *schemas.SecretVar fields flattened to
// plain strings ("env.VAR_NAME" or literal value) for config-store persistence.
func (c *Config) MarshalForStorage() ([]byte, error) {
	type authStorage struct {
		Mode                          string   `json:"mode,omitempty"`
		Headers                       []string `json:"headers,omitempty"`
		JWTSecret                     string   `json:"jwt_secret,omitempty"`
		JWTPublicKeyPEM               string   `json:"jwt_public_key_pem,omitempty"`
		JWTIssuer                     string   `json:"jwt_issuer,omitempty"`
		JWTIssuers                    []string `json:"jwt_issuers,omitempty"`
		JWTJWKSURLs                   []string `json:"jwt_jwks_urls,omitempty"`
		JWTJWKSRefreshSeconds         int      `json:"jwt_jwks_refresh_seconds,omitempty"`
		JWTAudience                   string   `json:"jwt_audience,omitempty"`
		ClaimUserID                   string   `json:"claim_user_id,omitempty"`
		ClaimTier                     string   `json:"claim_tier,omitempty"`
		ClaimRPM                      string   `json:"claim_rpm,omitempty"`
		ClaimTPM                      string   `json:"claim_tpm,omitempty"`
		ClaimAllowedModels            string   `json:"claim_allowed_models,omitempty"`
		APIKeyCacheMaxEntries         int      `json:"api_key_cache_max_entries,omitempty"`
		APIKeyCacheTTLSeconds         int      `json:"api_key_cache_ttl_seconds,omitempty"`
		APIKeyNegativeCacheTTLSeconds int      `json:"api_key_negative_cache_ttl_seconds,omitempty"`
		APIKeyPrefix                  string   `json:"api_key_prefix,omitempty"`
		PassthroughVirtualKeys        bool     `json:"passthrough_virtual_keys,omitempty"`
	}
	type redisStorage struct {
		Addrs                 []string `json:"addrs,omitempty"`
		ForceCluster          bool     `json:"force_cluster,omitempty"`
		Username              string   `json:"username,omitempty"`
		Password              string   `json:"password,omitempty"`
		DB                    int      `json:"db,omitempty"`
		KeyPrefix             string   `json:"key_prefix,omitempty"`
		UseTLS                bool     `json:"use_tls,omitempty"`
		TLSInsecureSkipVerify bool     `json:"tls_insecure_skip_verify,omitempty"`
		PoolSize              int      `json:"pool_size,omitempty"`
		DialTimeoutMs         int      `json:"dial_timeout_ms,omitempty"`
		ReadTimeoutMs         int      `json:"read_timeout_ms,omitempty"`
		WriteTimeoutMs        int      `json:"write_timeout_ms,omitempty"`
		FailOpen              bool     `json:"fail_open,omitempty"`
	}
	type clickHouseStorage struct {
		Enabled               bool     `json:"enabled,omitempty"`
		Addrs                 []string `json:"addrs,omitempty"`
		Database              string   `json:"database,omitempty"`
		Table                 string   `json:"table,omitempty"`
		Username              string   `json:"username,omitempty"`
		Password              string   `json:"password,omitempty"`
		Secure                bool     `json:"secure,omitempty"`
		TLSInsecureSkipVerify bool     `json:"tls_insecure_skip_verify,omitempty"`
		DialTimeoutMs         int      `json:"dial_timeout_ms,omitempty"`
		WriteTimeoutMs        int      `json:"write_timeout_ms,omitempty"`
		QueueCapacity         int      `json:"queue_capacity,omitempty"`
		BatchSize             int      `json:"batch_size,omitempty"`
		FlushIntervalMs       int      `json:"flush_interval_ms,omitempty"`
		RetentionDays         int      `json:"retention_days,omitempty"`
		AutoCreateTable       *bool    `json:"auto_create_table,omitempty"`
	}
	type storageConfig struct {
		Enabled     bool              `json:"enabled,omitempty"`
		Auth        authStorage       `json:"auth,omitempty"`
		Redis       redisStorage      `json:"redis,omitempty"`
		Quota       QuotaConfig       `json:"quota,omitempty"`
		ClickHouse  clickHouseStorage `json:"clickhouse,omitempty"`
		BypassPaths []string          `json:"bypass_paths,omitempty"`
	}
	out := storageConfig{
		Enabled: c.Enabled,
		Auth: authStorage{
			Mode:                          c.Auth.Mode,
			Headers:                       c.Auth.Headers,
			JWTSecret:                     schemas.SecretVarAsString(c.Auth.JWTSecret),
			JWTPublicKeyPEM:               schemas.SecretVarAsString(c.Auth.JWTPublicKeyPEM),
			JWTIssuer:                     c.Auth.JWTIssuer,
			JWTIssuers:                    c.Auth.JWTIssuers,
			JWTJWKSURLs:                   c.Auth.JWTJWKSURLs,
			JWTJWKSRefreshSeconds:         c.Auth.JWTJWKSRefreshSeconds,
			JWTAudience:                   c.Auth.JWTAudience,
			ClaimUserID:                   c.Auth.ClaimUserID,
			ClaimTier:                     c.Auth.ClaimTier,
			ClaimRPM:                      c.Auth.ClaimRPM,
			ClaimTPM:                      c.Auth.ClaimTPM,
			ClaimAllowedModels:            c.Auth.ClaimAllowedModels,
			APIKeyCacheMaxEntries:         c.Auth.APIKeyCacheMaxEntries,
			APIKeyCacheTTLSeconds:         c.Auth.APIKeyCacheTTLSeconds,
			APIKeyNegativeCacheTTLSeconds: c.Auth.APIKeyNegativeCacheTTLSeconds,
			APIKeyPrefix:                  c.Auth.APIKeyPrefix,
			PassthroughVirtualKeys:        c.Auth.PassthroughVirtualKeys,
		},
		Redis: redisStorage{
			Addrs:                 c.Redis.Addrs,
			ForceCluster:          c.Redis.ForceCluster,
			Username:              schemas.SecretVarAsString(c.Redis.Username),
			Password:              schemas.SecretVarAsString(c.Redis.Password),
			DB:                    c.Redis.DB,
			KeyPrefix:             c.Redis.KeyPrefix,
			UseTLS:                c.Redis.UseTLS,
			TLSInsecureSkipVerify: c.Redis.TLSInsecureSkipVerify,
			PoolSize:              c.Redis.PoolSize,
			DialTimeoutMs:         c.Redis.DialTimeoutMs,
			ReadTimeoutMs:         c.Redis.ReadTimeoutMs,
			WriteTimeoutMs:        c.Redis.WriteTimeoutMs,
			FailOpen:              c.Redis.FailOpen,
		},
		Quota: c.Quota,
		ClickHouse: clickHouseStorage{
			Enabled:               c.ClickHouse.Enabled,
			Addrs:                 c.ClickHouse.Addrs,
			Database:              c.ClickHouse.Database,
			Table:                 c.ClickHouse.Table,
			Username:              schemas.SecretVarAsString(c.ClickHouse.Username),
			Password:              schemas.SecretVarAsString(c.ClickHouse.Password),
			Secure:                c.ClickHouse.Secure,
			TLSInsecureSkipVerify: c.ClickHouse.TLSInsecureSkipVerify,
			DialTimeoutMs:         c.ClickHouse.DialTimeoutMs,
			WriteTimeoutMs:        c.ClickHouse.WriteTimeoutMs,
			QueueCapacity:         c.ClickHouse.QueueCapacity,
			BatchSize:             c.ClickHouse.BatchSize,
			FlushIntervalMs:       c.ClickHouse.FlushIntervalMs,
			RetentionDays:         c.ClickHouse.RetentionDays,
			AutoCreateTable:       c.ClickHouse.AutoCreateTable,
		},
		BypassPaths: c.BypassPaths,
	}
	return sonic.Marshal(out)
}

// Redacted returns a shallow copy of Config with sensitive SecretVar fields masked.
func (c *Config) Redacted() *Config {
	if c == nil {
		return nil
	}
	cp := *c
	cp.Auth.JWTSecret = c.Auth.JWTSecret.FullyRedacted()
	cp.Auth.JWTPublicKeyPEM = c.Auth.JWTPublicKeyPEM.FullyRedacted()
	cp.Redis.Username = c.Redis.Username.Redacted()
	cp.Redis.Password = c.Redis.Password.FullyRedacted()
	cp.ClickHouse.Username = c.ClickHouse.Username.Redacted()
	cp.ClickHouse.Password = c.ClickHouse.Password.FullyRedacted()
	return &cp
}

func secretVal(v *schemas.SecretVar) string {
	if v == nil {
		return ""
	}
	return v.GetValue()
}

func parseEnvBool(name string) bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(name))) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

func splitCSVEnv(name string) []string {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}
