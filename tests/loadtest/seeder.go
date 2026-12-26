package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	defaultRedisPrefix              = "ug"
	defaultSeedBalanceMicros  int64 = 100_000_000 // $100
	defaultSeedWorkers              = 16
	defaultSeedPipelineBatch        = 200
)

// SeedConfig controls bulk seeding of synthetic user balances and API keys into Redis / Redis Cluster.
type SeedConfig struct {
	Addrs         []string
	ForceCluster  bool
	Username      string
	Password      string
	KeyPrefix     string
	Users         int
	UserPrefix    string
	APIKeyPrefix  string
	BalanceMicros int64
	RPM           int64
	TPM           int64
	Workers       int
}

type seedAPIKeyRecord struct {
	UserID string `json:"user_id"`
	Tier   string `json:"tier,omitempty"`
	RPM    int64  `json:"rpm,omitempty"`
	TPM    int64  `json:"tpm,omitempty"`
}

// SeedRedis populates deterministic per-user balance and hashed API key records using
// bounded worker concurrency (O(Workers) memory regardless of user count).
func SeedRedis(ctx context.Context, cfg SeedConfig) (int, error) {
	if len(cfg.Addrs) == 0 {
		return 0, errors.New("seeder: redis addrs is empty")
	}
	if cfg.Users <= 0 {
		return 0, errors.New("seeder: users must be > 0")
	}
	if cfg.KeyPrefix == "" {
		cfg.KeyPrefix = defaultRedisPrefix
	}
	if strings.ContainsAny(cfg.KeyPrefix, "{}") {
		return 0, fmt.Errorf("seeder: key prefix %q must not contain '{' or '}'", cfg.KeyPrefix)
	}
	if cfg.UserPrefix == "" {
		cfg.UserPrefix = defaultUserPrefix
	}
	if cfg.APIKeyPrefix == "" {
		cfg.APIKeyPrefix = defaultAPIKeyPrefix
	}
	if cfg.BalanceMicros <= 0 {
		cfg.BalanceMicros = defaultSeedBalanceMicros
	}
	if cfg.Workers <= 0 {
		cfg.Workers = defaultSeedWorkers
	}

	client := redis.NewUniversalClient(&redis.UniversalOptions{
		Addrs:         cfg.Addrs,
		IsClusterMode: cfg.ForceCluster || len(cfg.Addrs) > 1,
		Username:      cfg.Username,
		Password:      cfg.Password,
		PoolSize:      cfg.Workers * 2,
		DialTimeout:   5 * time.Second,
		ReadTimeout:   5 * time.Second,
		WriteTimeout:  5 * time.Second,
	})
	defer func() { _ = client.Close() }()

	if err := client.Ping(ctx).Err(); err != nil {
		return 0, fmt.Errorf("seeder: redis ping failed: %w", err)
	}

	var next atomic.Int64
	var seeded atomic.Int64
	errCh := make(chan error, cfg.Workers)
	var wg sync.WaitGroup
	seedCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	for range cfg.Workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			pipe := client.Pipeline()
			pending := 0
			flush := func() error {
				if pending == 0 {
					return nil
				}
				if _, err := pipe.Exec(seedCtx); err != nil {
					return err
				}
				// Count only after Redis acknowledges the pipelined writes.
				seeded.Add(int64(pending))
				pending = 0
				return nil
			}
			for {
				idx := next.Add(1) - 1
				if idx >= int64(cfg.Users) || seedCtx.Err() != nil {
					break
				}
				idStr := strconv.FormatInt(idx, 10)
				userID := cfg.UserPrefix + idStr
				rawKey := cfg.APIKeyPrefix + idStr
				sum := sha256.Sum256([]byte(rawKey))
				keyHash := hex.EncodeToString(sum[:])
				recBytes, err := json.Marshal(seedAPIKeyRecord{
					UserID: userID,
					Tier:   "loadtest",
					RPM:    cfg.RPM,
					TPM:    cfg.TPM,
				})
				if err != nil {
					errCh <- err
					cancel()
					return
				}
				pipe.Set(seedCtx, cfg.KeyPrefix+":{"+userID+"}:bal", cfg.BalanceMicros, 0)
				pipe.Set(seedCtx, cfg.KeyPrefix+":apikey:"+keyHash, recBytes, 0)
				pending++
				if pending >= defaultSeedPipelineBatch {
					if err := flush(); err != nil {
						errCh <- err
						cancel()
						return
					}
				}
			}
			if err := flush(); err != nil {
				errCh <- err
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			return int(seeded.Load()), err
		}
	}
	return int(seeded.Load()), nil
}
