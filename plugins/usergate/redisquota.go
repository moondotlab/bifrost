package usergate

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/bytedance/sonic"
	"github.com/redis/go-redis/v9"
)

const (
	DenyReasonRPMExceeded         = "rpm_exceeded"
	DenyReasonTPMExceeded         = "tpm_exceeded"
	DenyReasonInsufficientBalance = "insufficient_balance"
)

// ReserveRequest asks QuotaStore to atomically admit one request and pre-reserve balance.
type ReserveRequest struct {
	UserID         string
	RequestID      string
	RPMLimit       int64
	TPMLimit       int64
	ReserveMicros  int64
	EnforceBalance bool
	Now            time.Time
}

// ReserveResult describes the atomic admission decision.
type ReserveResult struct {
	Allowed                bool
	DenyReason             string
	RetryAfterSeconds      int
	RemainingBalanceMicros int64
	CurrentRPM             int64
}

// SettleRequest reconciles a reservation against actual cost and token consumption.
type SettleRequest struct {
	UserID         string
	RequestID      string
	ActualMicros   int64
	TotalTokens    int64
	EnforceBalance bool
	Now            time.Time
}

// SettleResult describes the outcome of a settlement attempt.
type SettleResult struct {
	Settled          bool
	NewBalanceMicros int64
}

// QuotaStore abstracts atomic user quota enforcement and API key lookup.
type QuotaStore interface {
	APIKeyLookup
	Reserve(ctx context.Context, req ReserveRequest) (ReserveResult, error)
	Settle(ctx context.Context, req SettleRequest) (SettleResult, error)
	Close() error
}

// UserState holds a user's current spendable balance and monotonic cumulative spend.
type UserState struct {
	UserID        string `json:"user_id"`
	BalanceMicros int64  `json:"balance_micros"`
	SpentMicros   int64  `json:"spent_micros"`
}

// AdminStore is an optional extension of QuotaStore for HTTP admin management APIs.
type AdminStore interface {
	GetUserState(ctx context.Context, userID string) (UserState, error)
	SetUserBalance(ctx context.Context, userID string, balanceMicros int64, asOfSpentMicros *int64) (UserState, error)
	AdjustUserBalance(ctx context.Context, userID string, deltaMicros int64) (UserState, error)
	PutAPIKey(ctx context.Context, keyHashHex string, identity *UserIdentity) error
	DeleteAPIKey(ctx context.Context, keyHashHex string) (bool, error)
	ListUserAPIKeyHashes(ctx context.Context, userID string) ([]string, error)
	RevokeUserAPIKeys(ctx context.Context, userID string) ([]string, error)
}

// APIKeyInvalidationBus broadcasts API key hash revocations/updates across pods
// so every instance evicts stale entries from its local L1 cache immediately.
type APIKeyInvalidationBus interface {
	PublishAPIKeyInvalidations(ctx context.Context, keyHashes []string) error
	SubscribeAPIKeyInvalidations(ctx context.Context, onHash func(keyHashHex string)) error
}

var _ AdminStore = (*RedisQuotaStore)(nil)
var _ APIKeyInvalidationBus = (*RedisQuotaStore)(nil)

// All per-user keys share the {<userID>} Redis Cluster hash tag so multi-key
// Lua scripts execute atomically on a single hash slot.
func userRPMKey(prefix, userID string, bucket int64) string {
	return prefix + ":{" + userID + "}:rpm:" + strconv.FormatInt(bucket, 10)
}

func userTPMKey(prefix, userID string, bucket int64) string {
	return prefix + ":{" + userID + "}:tpm:" + strconv.FormatInt(bucket, 10)
}

func userBalKey(prefix, userID string) string {
	return prefix + ":{" + userID + "}:bal"
}

func userSpentKey(prefix, userID string) string {
	return prefix + ":{" + userID + "}:spent"
}

func userKeysKey(prefix, userID string) string {
	return prefix + ":{" + userID + "}:keys"
}

func userResKey(prefix, userID, reqID string) string {
	return prefix + ":{" + userID + "}:res:" + reqID
}

func apiKeyLookupKey(prefix, keyHashHex string) string {
	return prefix + ":apikey:" + keyHashHex
}

func apiKeyInvalidationChannel(prefix string) string {
	return prefix + ":apikey:inv"
}

// reserveLuaScript atomically checks RPM, TPM, idempotency, and balance before mutating state.
//
// KEYS[1] = rpmKey
// KEYS[2] = tpmKey
// KEYS[3] = balKey
// KEYS[4] = resKey
// ARGV[1] = rpmLimit (0 = unlimited)
// ARGV[2] = tpmLimit (0 = unlimited)
// ARGV[3] = reserveMicros
// ARGV[4] = enforceBalance (1 or 0)
// ARGV[5] = windowTTLSeconds
// ARGV[6] = resTTLSeconds
//
// Returns: {allowed(1/0), reasonCode(0=ok,1=rpm,2=tpm,3=balance), balanceMicros, currentRPM}
var reserveLuaScript = redis.NewScript(`
local rpmKey = KEYS[1]
local tpmKey = KEYS[2]
local balKey = KEYS[3]
local resKey = KEYS[4]

local rpmLimit = tonumber(ARGV[1])
local tpmLimit = tonumber(ARGV[2])
local reserveMicros = tonumber(ARGV[3])
local enforceBalance = tonumber(ARGV[4])
local windowTTL = tonumber(ARGV[5])
local resTTL = tonumber(ARGV[6])

-- Idempotency: if this unforgeable lease nonce already reserved funds, do not double-charge.
if redis.call('EXISTS', resKey) == 1 then
	local curBal = tonumber(redis.call('GET', balKey) or '0')
	local curRPM = tonumber(redis.call('GET', rpmKey) or '0')
	return {1, 0, curBal, curRPM}
end

local curRPM = tonumber(redis.call('GET', rpmKey) or '0')
if rpmLimit > 0 and curRPM >= rpmLimit then
	return {0, 1, 0, curRPM}
end

local curTPM = tonumber(redis.call('GET', tpmKey) or '0')
if tpmLimit > 0 and curTPM >= tpmLimit then
	return {0, 2, 0, curRPM}
end

local curBal = 0
if enforceBalance == 1 then
	curBal = tonumber(redis.call('GET', balKey) or '0')
	if curBal < reserveMicros then
		return {0, 3, curBal, curRPM}
	end
end

local newRPM = redis.call('INCR', rpmKey)
if newRPM == 1 or redis.call('TTL', rpmKey) < 0 then
	redis.call('EXPIRE', rpmKey, windowTTL)
end

local newBal = curBal
if enforceBalance == 1 then
	newBal = redis.call('DECRBY', balKey, reserveMicros)
	redis.call('SET', resKey, tostring(reserveMicros), 'EX', resTTL)
end

return {1, 0, newBal, newRPM}
`)

// settleLuaScript atomically records actual TPM usage and idempotently settles
// the pre-reserved balance lease (refunding unused micros or deducting overages),
// while maintaining the monotonic spent counter on the same hash slot.
//
// KEYS[1] = tpmKey
// KEYS[2] = balKey
// KEYS[3] = resKey
// KEYS[4] = spentKey
// ARGV[1] = actualMicros
// ARGV[2] = totalTokens
// ARGV[3] = enforceBalance (1 or 0)
// ARGV[4] = windowTTLSeconds
//
// Returns: {settled(1/0), newBalanceMicros}
var settleLuaScript = redis.NewScript(`
local tpmKey = KEYS[1]
local balKey = KEYS[2]
local resKey = KEYS[3]
local spentKey = KEYS[4]

local actualMicros = tonumber(ARGV[1])
local totalTokens = tonumber(ARGV[2])
local enforceBalance = tonumber(ARGV[3])
local windowTTL = tonumber(ARGV[4])

if totalTokens > 0 then
	local newTPM = redis.call('INCRBY', tpmKey, totalTokens)
	if newTPM == totalTokens or redis.call('TTL', tpmKey) < 0 then
		redis.call('EXPIRE', tpmKey, windowTTL)
	end
end

if enforceBalance ~= 1 then
	if actualMicros > 0 then
		redis.call('INCRBY', spentKey, actualMicros)
	end
	return {1, 0}
end

local reservedStr = redis.call('GET', resKey)
if not reservedStr then
	return {0, 0}
end
redis.call('DEL', resKey)

local reserved = tonumber(reservedStr) or 0
local delta = reserved - actualMicros
local newBal = redis.call('INCRBY', balKey, delta)
if actualMicros > 0 then
	redis.call('INCRBY', spentKey, actualMicros)
end
return {1, newBal}
`)

// setUserBalanceLuaScript atomically sets balanceMicros, optionally deducting any spend
// recorded after asOfSpentMicros so concurrent settlements are not overwritten.
//
// KEYS[1] = balKey
// KEYS[2] = spentKey
// ARGV[1] = balanceMicros
// ARGV[2] = hasAsOf (1 or 0)
// ARGV[3] = asOfSpentMicros
//
// Returns: {newBalanceMicros, currentSpentMicros}
var setUserBalanceLuaScript = redis.NewScript(`
local balKey = KEYS[1]
local spentKey = KEYS[2]

local target = tonumber(ARGV[1])
local hasAsOf = tonumber(ARGV[2])
local asOfSpent = tonumber(ARGV[3])

local curSpent = tonumber(redis.call('GET', spentKey) or '0')
if hasAsOf == 1 and curSpent > asOfSpent then
	target = target - (curSpent - asOfSpent)
end
redis.call('SET', balKey, tostring(target))
return {target, curSpent}
`)

// adjustUserBalanceLuaScript atomically increments balanceMicros and reads spentMicros.
//
// KEYS[1] = balKey
// KEYS[2] = spentKey
// ARGV[1] = deltaMicros
//
// Returns: {newBalanceMicros, currentSpentMicros}
var adjustUserBalanceLuaScript = redis.NewScript(`
local balKey = KEYS[1]
local spentKey = KEYS[2]
local delta = tonumber(ARGV[1])

local newBal = redis.call('INCRBY', balKey, delta)
local curSpent = tonumber(redis.call('GET', spentKey) or '0')
return {newBal, curSpent}
`)

// RedisQuotaStore executes atomic per-user rate limiting and reserve/settle billing
// against standalone Redis or Redis Cluster.
type RedisQuotaStore struct {
	client       redis.UniversalClient
	prefix       string
	windowSec    int
	resTTLSec    int
	readTimeout  time.Duration
	writeTimeout time.Duration
}

// NewRedisQuotaStore connects to Redis / Redis Cluster and verifies connectivity with Ping.
func NewRedisQuotaStore(ctx context.Context, rcfg RedisConfig, qcfg QuotaConfig) (*RedisQuotaStore, error) {
	addrs := make([]string, 0, len(rcfg.Addrs))
	for _, a := range rcfg.Addrs {
		if trimmed := strings.TrimSpace(a); trimmed != "" {
			addrs = append(addrs, trimmed)
		}
	}
	if len(addrs) == 0 {
		return nil, errors.New("usergate: redis addrs is empty")
	}

	opts := &redis.UniversalOptions{
		Addrs:         addrs,
		IsClusterMode: rcfg.ForceCluster || len(addrs) > 1,
		Username:      secretVal(rcfg.Username),
		Password:      secretVal(rcfg.Password),
		DB:            rcfg.DB,
		PoolSize:      rcfg.PoolSize,
		DialTimeout:   time.Duration(rcfg.DialTimeoutMs) * time.Millisecond,
		ReadTimeout:   time.Duration(rcfg.ReadTimeoutMs) * time.Millisecond,
		WriteTimeout:  time.Duration(rcfg.WriteTimeoutMs) * time.Millisecond,
	}
	if rcfg.UseTLS {
		opts.TLSConfig = &tls.Config{
			MinVersion:         tls.VersionTLS12,
			InsecureSkipVerify: rcfg.TLSInsecureSkipVerify,
		}
	}

	client := redis.NewUniversalClient(opts)
	pingCtx, cancel := context.WithTimeout(ctx, opts.DialTimeout)
	defer cancel()
	if err := client.Ping(pingCtx).Err(); err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("usergate: redis ping failed: %w", err)
	}

	return &RedisQuotaStore{
		client:       client,
		prefix:       rcfg.KeyPrefix,
		windowSec:    qcfg.RateLimitWindowSeconds,
		resTTLSec:    qcfg.ReservationTTLSeconds,
		readTimeout:  opts.ReadTimeout,
		writeTimeout: opts.WriteTimeout,
	}, nil
}

func (s *RedisQuotaStore) windowBucket(now time.Time) (bucket int64, retryAfter int) {
	w := int64(s.windowSec)
	if w <= 0 {
		w = defaultRateLimitWindowSeconds
	}
	unix := now.Unix()
	bucket = unix / w
	remaining := w - (unix % w)
	if remaining < 1 {
		remaining = 1
	}
	return bucket, int(remaining)
}

// Reserve atomically checks RPM/TPM and pre-reserves balance for one request.
func (s *RedisQuotaStore) Reserve(ctx context.Context, req ReserveRequest) (ReserveResult, error) {
	opCtx, cancel := context.WithTimeout(ctx, s.writeTimeout)
	defer cancel()

	bucket, retryAfter := s.windowBucket(req.Now)
	windowTTL := s.windowSec + 10
	if windowTTL < 10 {
		windowTTL = defaultRateLimitWindowSeconds + 10
	}
	enforce := 0
	if req.EnforceBalance && req.ReserveMicros > 0 {
		enforce = 1
	}

	keys := []string{
		userRPMKey(s.prefix, req.UserID, bucket),
		userTPMKey(s.prefix, req.UserID, bucket),
		userBalKey(s.prefix, req.UserID),
		userResKey(s.prefix, req.UserID, req.RequestID),
	}
	vals, err := reserveLuaScript.Run(opCtx, s.client, keys,
		req.RPMLimit,
		req.TPMLimit,
		req.ReserveMicros,
		enforce,
		windowTTL,
		s.resTTLSec,
	).Slice()
	if err != nil {
		return ReserveResult{}, err
	}
	if len(vals) < 4 {
		return ReserveResult{}, fmt.Errorf("usergate: unexpected reserve lua response length %d", len(vals))
	}

	allowed := toInt64(vals[0]) == 1
	reasonCode := toInt64(vals[1])
	bal := toInt64(vals[2])
	curRPM := toInt64(vals[3])

	res := ReserveResult{
		Allowed:                allowed,
		RemainingBalanceMicros: bal,
		CurrentRPM:             curRPM,
	}
	if !allowed {
		switch reasonCode {
		case 1:
			res.DenyReason = DenyReasonRPMExceeded
			res.RetryAfterSeconds = retryAfter
		case 2:
			res.DenyReason = DenyReasonTPMExceeded
			res.RetryAfterSeconds = retryAfter
		case 3:
			res.DenyReason = DenyReasonInsufficientBalance
		default:
			res.DenyReason = DenyReasonRPMExceeded
			res.RetryAfterSeconds = retryAfter
		}
	}
	return res, nil
}

// Settle atomically reconciles a reservation lease and increments actual TPM usage.
func (s *RedisQuotaStore) Settle(ctx context.Context, req SettleRequest) (SettleResult, error) {
	opCtx, cancel := context.WithTimeout(ctx, s.writeTimeout)
	defer cancel()

	bucket, _ := s.windowBucket(req.Now)
	windowTTL := s.windowSec + 10
	if windowTTL < 10 {
		windowTTL = defaultRateLimitWindowSeconds + 10
	}
	enforce := 0
	if req.EnforceBalance {
		enforce = 1
	}

	keys := []string{
		userTPMKey(s.prefix, req.UserID, bucket),
		userBalKey(s.prefix, req.UserID),
		userResKey(s.prefix, req.UserID, req.RequestID),
		userSpentKey(s.prefix, req.UserID),
	}
	vals, err := settleLuaScript.Run(opCtx, s.client, keys,
		req.ActualMicros,
		req.TotalTokens,
		enforce,
		windowTTL,
	).Slice()
	if err != nil {
		return SettleResult{}, err
	}
	if len(vals) < 2 {
		return SettleResult{}, fmt.Errorf("usergate: unexpected settle lua response length %d", len(vals))
	}
	return SettleResult{
		Settled:          toInt64(vals[0]) == 1,
		NewBalanceMicros: toInt64(vals[1]),
	}, nil
}

// LookupAPIKey loads an API key identity JSON record from Redis by SHA-256 hex digest.
func (s *RedisQuotaStore) LookupAPIKey(ctx context.Context, keyHashHex string) (*UserIdentity, bool, error) {
	opCtx, cancel := context.WithTimeout(ctx, s.readTimeout)
	defer cancel()

	raw, err := s.client.Get(opCtx, apiKeyLookupKey(s.prefix, keyHashHex)).Bytes()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return nil, false, nil
		}
		return nil, false, err
	}
	var id UserIdentity
	if err := sonic.Unmarshal(raw, &id); err != nil {
		return nil, false, fmt.Errorf("usergate: invalid api key record json: %w", err)
	}
	return &id, true, nil
}

// GetUserState reads a user's current balance and monotonic cumulative spend in one RTT.
func (s *RedisQuotaStore) GetUserState(ctx context.Context, userID string) (UserState, error) {
	if err := ValidateUserID(userID); err != nil {
		return UserState{}, err
	}
	opCtx, cancel := context.WithTimeout(ctx, s.readTimeout)
	defer cancel()

	vals, err := s.client.MGet(opCtx, userBalKey(s.prefix, userID), userSpentKey(s.prefix, userID)).Result()
	if err != nil {
		return UserState{}, err
	}
	var bal, spent int64
	if len(vals) > 0 {
		bal = toInt64(vals[0])
	}
	if len(vals) > 1 {
		spent = toInt64(vals[1])
	}
	return UserState{
		UserID:        userID,
		BalanceMicros: bal,
		SpentMicros:   spent,
	}, nil
}

// SetUserBalance sets a user's spendable balance. When asOfSpentMicros is non-nil,
// any spend settled after that snapshot is deducted atomically so concurrent charges are preserved.
func (s *RedisQuotaStore) SetUserBalance(ctx context.Context, userID string, balanceMicros int64, asOfSpentMicros *int64) (UserState, error) {
	if err := ValidateUserID(userID); err != nil {
		return UserState{}, err
	}
	opCtx, cancel := context.WithTimeout(ctx, s.writeTimeout)
	defer cancel()

	hasAsOf := 0
	var asOf int64
	if asOfSpentMicros != nil {
		hasAsOf = 1
		asOf = *asOfSpentMicros
	}
	keys := []string{userBalKey(s.prefix, userID), userSpentKey(s.prefix, userID)}
	vals, err := setUserBalanceLuaScript.Run(opCtx, s.client, keys, balanceMicros, hasAsOf, asOf).Slice()
	if err != nil {
		return UserState{}, err
	}
	if len(vals) < 2 {
		return UserState{}, fmt.Errorf("usergate: unexpected set balance lua response length %d", len(vals))
	}
	return UserState{
		UserID:        userID,
		BalanceMicros: toInt64(vals[0]),
		SpentMicros:   toInt64(vals[1]),
	}, nil
}

// AdjustUserBalance atomically adds deltaMicros (positive or negative) to a user's balance.
func (s *RedisQuotaStore) AdjustUserBalance(ctx context.Context, userID string, deltaMicros int64) (UserState, error) {
	if err := ValidateUserID(userID); err != nil {
		return UserState{}, err
	}
	opCtx, cancel := context.WithTimeout(ctx, s.writeTimeout)
	defer cancel()

	keys := []string{userBalKey(s.prefix, userID), userSpentKey(s.prefix, userID)}
	vals, err := adjustUserBalanceLuaScript.Run(opCtx, s.client, keys, deltaMicros).Slice()
	if err != nil {
		return UserState{}, err
	}
	if len(vals) < 2 {
		return UserState{}, fmt.Errorf("usergate: unexpected adjust balance lua response length %d", len(vals))
	}
	return UserState{
		UserID:        userID,
		BalanceMicros: toInt64(vals[0]),
		SpentMicros:   toInt64(vals[1]),
	}, nil
}

// PutAPIKey stores or replaces an API key identity record and updates per-user key indexes.
func (s *RedisQuotaStore) PutAPIKey(ctx context.Context, keyHashHex string, identity *UserIdentity) error {
	if err := ValidateAPIKeyHash(keyHashHex); err != nil {
		return err
	}
	if identity == nil {
		return ErrInvalidUserID
	}
	if err := ValidateUserID(identity.UserID); err != nil {
		return err
	}
	raw, err := sonic.Marshal(identity)
	if err != nil {
		return fmt.Errorf("usergate: marshal api key identity: %w", err)
	}

	opCtx, cancel := context.WithTimeout(ctx, s.writeTimeout)
	defer cancel()

	lookupKey := apiKeyLookupKey(s.prefix, keyHashHex)
	existing, found, err := s.LookupAPIKey(opCtx, keyHashHex)
	if err != nil {
		return err
	}
	if found && existing != nil && existing.UserID != "" && existing.UserID != identity.UserID {
		if err := s.client.SRem(opCtx, userKeysKey(s.prefix, existing.UserID), keyHashHex).Err(); err != nil {
			return err
		}
	}
	if err := s.client.Set(opCtx, lookupKey, raw, 0).Err(); err != nil {
		return err
	}
	return s.client.SAdd(opCtx, userKeysKey(s.prefix, identity.UserID), keyHashHex).Err()
}

// DeleteAPIKey removes an API key record and detaches it from its owning user's index.
func (s *RedisQuotaStore) DeleteAPIKey(ctx context.Context, keyHashHex string) (bool, error) {
	if err := ValidateAPIKeyHash(keyHashHex); err != nil {
		return false, err
	}
	opCtx, cancel := context.WithTimeout(ctx, s.writeTimeout)
	defer cancel()

	existing, found, err := s.LookupAPIKey(opCtx, keyHashHex)
	if err != nil && !errors.Is(err, redis.Nil) {
		// Still attempt deletion even if the stored JSON is corrupted.
		if _, delErr := s.client.Del(opCtx, apiKeyLookupKey(s.prefix, keyHashHex)).Result(); delErr != nil {
			return false, delErr
		}
		return true, nil
	}
	deleted, err := s.client.Del(opCtx, apiKeyLookupKey(s.prefix, keyHashHex)).Result()
	if err != nil {
		return false, err
	}
	if found && existing != nil && existing.UserID != "" {
		if err := s.client.SRem(opCtx, userKeysKey(s.prefix, existing.UserID), keyHashHex).Err(); err != nil {
			return deleted > 0, err
		}
	}
	return deleted > 0, nil
}

// ListUserAPIKeyHashes returns the sorted SHA-256 hex hashes indexed under userID.
func (s *RedisQuotaStore) ListUserAPIKeyHashes(ctx context.Context, userID string) ([]string, error) {
	if err := ValidateUserID(userID); err != nil {
		return nil, err
	}
	opCtx, cancel := context.WithTimeout(ctx, s.readTimeout)
	defer cancel()

	hashes, err := s.client.SMembers(opCtx, userKeysKey(s.prefix, userID)).Result()
	if err != nil {
		return nil, err
	}
	sort.Strings(hashes)
	return hashes, nil
}

// RevokeUserAPIKeys deletes every API key indexed under userID one key at a time
// (cluster-safe across distinct hash slots) and clears the user's key index set.
func (s *RedisQuotaStore) RevokeUserAPIKeys(ctx context.Context, userID string) ([]string, error) {
	if err := ValidateUserID(userID); err != nil {
		return nil, err
	}
	opCtx, cancel := context.WithTimeout(ctx, s.writeTimeout)
	defer cancel()

	hashes, err := s.client.SMembers(opCtx, userKeysKey(s.prefix, userID)).Result()
	if err != nil {
		return nil, err
	}
	sort.Strings(hashes)
	for _, h := range hashes {
		if err := s.client.Del(opCtx, apiKeyLookupKey(s.prefix, h)).Err(); err != nil {
			return nil, err
		}
	}
	if err := s.client.Del(opCtx, userKeysKey(s.prefix, userID)).Err(); err != nil {
		return nil, err
	}
	return hashes, nil
}

// PublishAPIKeyInvalidations broadcasts valid SHA-256 hex key hashes over Redis Pub/Sub
// so peer instances evict them from their local L1 API key caches immediately.
func (s *RedisQuotaStore) PublishAPIKeyInvalidations(ctx context.Context, keyHashes []string) error {
	if len(keyHashes) == 0 {
		return nil
	}
	valid := make([]string, 0, len(keyHashes))
	for _, h := range keyHashes {
		if ValidateAPIKeyHash(h) == nil {
			valid = append(valid, h)
		}
	}
	if len(valid) == 0 {
		return nil
	}
	opCtx, cancel := context.WithTimeout(ctx, s.writeTimeout)
	defer cancel()
	return s.client.Publish(opCtx, apiKeyInvalidationChannel(s.prefix), strings.Join(valid, ",")).Err()
}

// SubscribeAPIKeyInvalidations listens on the Redis Pub/Sub invalidation channel until ctx
// is cancelled, reconnecting with bounded backoff on transient disconnects.
func (s *RedisQuotaStore) SubscribeAPIKeyInvalidations(ctx context.Context, onHash func(keyHashHex string)) error {
	if onHash == nil {
		return nil
	}
	channel := apiKeyInvalidationChannel(s.prefix)
	backoff := 200 * time.Millisecond
	const maxBackoff = 2 * time.Second

	for {
		if ctx.Err() != nil {
			return nil
		}
		ps := s.client.Subscribe(ctx, channel)
		if _, err := ps.Receive(ctx); err != nil {
			_ = ps.Close()
			if ctx.Err() != nil {
				return nil
			}
			timer := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil
			case <-timer.C:
			}
			if backoff < maxBackoff {
				backoff = min(backoff*2, maxBackoff)
			}
			continue
		}

		backoff = 200 * time.Millisecond
		ch := ps.Channel()
		disconnected := false
		for !disconnected {
			select {
			case <-ctx.Done():
				_ = ps.Close()
				return nil
			case msg, ok := <-ch:
				if !ok {
					_ = ps.Close()
					disconnected = true
					break
				}
				for _, part := range strings.Split(msg.Payload, ",") {
					if ValidateAPIKeyHash(part) == nil {
						onHash(part)
					}
				}
			}
		}
	}
}

// Close closes the underlying Redis client.
func (s *RedisQuotaStore) Close() error {
	if s == nil || s.client == nil {
		return nil
	}
	return s.client.Close()
}

func toInt64(v any) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case int:
		return int64(x)
	case uint64:
		return int64(x)
	case string:
		n, _ := strconv.ParseInt(x, 10, 64)
		return n
	default:
		return 0
	}
}
