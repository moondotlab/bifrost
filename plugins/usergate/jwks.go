package usergate

import (
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultJWKSRefreshSeconds = 900
	jwksHTTPTimeout           = 5 * time.Second
	maxJWKSBodyBytes          = 1 << 20 // 1 MiB safety bound
)

type jwksDocument struct {
	Keys []jwkEntry `json:"keys"`
}

type jwkEntry struct {
	Kty string `json:"kty"`
	Use string `json:"use"`
	Kid string `json:"kid"`
	Alg string `json:"alg"`
	Crv string `json:"crv"`
	X   string `json:"x"`
	Y   string `json:"y"`
	N   string `json:"n"`
	E   string `json:"e"`
}

type jwksSnapshot struct {
	byKID   map[string]any
	keys    []any
	methods []string
}

type jwksCache struct {
	urls     []string
	client   *http.Client
	interval time.Duration
	seedKeys []any

	snapshot  atomic.Pointer[jwksSnapshot]
	stopCh    chan struct{}
	wg        sync.WaitGroup
	closeOnce sync.Once
}

func newJWKSCache(urls []string, refreshInterval time.Duration, seedKeys []any) (*jwksCache, error) {
	if refreshInterval <= 0 {
		refreshInterval = defaultJWKSRefreshSeconds * time.Second
	}
	c := &jwksCache{
		urls:     append([]string(nil), urls...),
		client:   &http.Client{Timeout: jwksHTTPTimeout},
		interval: refreshInterval,
		seedKeys: append([]any(nil), seedKeys...),
		stopCh:   make(chan struct{}),
	}

	if err := c.refresh(context.Background()); err != nil {
		// Allow offline startup when valid static PEM seed keys are provided.
		if len(c.seedKeys) == 0 {
			return nil, err
		}
		c.storeSnapshot(nil)
	}

	c.wg.Add(1)
	go c.run()
	return c, nil
}

func (c *jwksCache) run() {
	defer c.wg.Done()
	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()
	for {
		select {
		case <-c.stopCh:
			return
		case <-ticker.C:
			ctx, cancel := context.WithTimeout(context.Background(), jwksHTTPTimeout)
			_ = c.refresh(ctx)
			cancel()
		}
	}
}

func (c *jwksCache) Close() {
	if c == nil {
		return
	}
	c.closeOnce.Do(func() {
		close(c.stopCh)
		c.wg.Wait()
	})
}

func (c *jwksCache) refresh(ctx context.Context) error {
	byKID := make(map[string]any)
	var fetched []any
	var firstErr error
	anyFetched := false

	for _, u := range c.urls {
		entries, err := c.fetchURL(ctx, u)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		anyFetched = true
		for _, entry := range entries {
			if entry.Use != "" && entry.Use != "sig" {
				continue
			}
			pub, err := parseJWKPublicKey(entry)
			if err != nil {
				continue
			}
			fetched = append(fetched, pub)
			if entry.Kid != "" {
				byKID[entry.Kid] = pub
			}
		}
	}

	if len(fetched) == 0 {
		if !anyFetched && firstErr != nil {
			return fmt.Errorf("usergate: jwks fetch failed: %w", firstErr)
		}
		return errors.New("usergate: jwks returned no usable signing keys")
	}

	c.storeSnapshotWithKeys(byKID, fetched)
	return nil
}

func (c *jwksCache) storeSnapshot(byKID map[string]any) {
	c.storeSnapshotWithKeys(byKID, nil)
}

func (c *jwksCache) storeSnapshotWithKeys(byKID map[string]any, fetched []any) {
	total := len(fetched) + len(c.seedKeys)
	keys := make([]any, 0, total)
	keys = append(keys, fetched...)
	keys = append(keys, c.seedKeys...)

	seenMethod := make(map[string]struct{}, 8)
	var methods []string
	for _, k := range keys {
		for _, m := range methodsForPublicKey(k) {
			if _, ok := seenMethod[m]; !ok {
				seenMethod[m] = struct{}{}
				methods = append(methods, m)
			}
		}
	}

	c.snapshot.Store(&jwksSnapshot{
		byKID:   byKID,
		keys:    keys,
		methods: methods,
	})
}

func (c *jwksCache) fetchURL(ctx context.Context, rawURL string) ([]jwkEntry, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("unexpected status %d from %s", resp.StatusCode, rawURL)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxJWKSBodyBytes+1))
	if err != nil {
		return nil, err
	}
	if len(body) > maxJWKSBodyBytes {
		return nil, fmt.Errorf("jwks response exceeds %d bytes from %s", maxJWKSBodyBytes, rawURL)
	}
	var doc jwksDocument
	if err := json.Unmarshal(body, &doc); err != nil {
		return nil, err
	}
	return doc.Keys, nil
}

func parseJWKPublicKey(entry jwkEntry) (any, error) {
	switch entry.Kty {
	case "EC":
		var curve elliptic.Curve
		switch entry.Crv {
		case "P-256":
			curve = elliptic.P256()
		case "P-384":
			curve = elliptic.P384()
		case "P-521":
			curve = elliptic.P521()
		default:
			return nil, fmt.Errorf("unsupported EC curve %q", entry.Crv)
		}
		xBytes, err := base64.RawURLEncoding.DecodeString(entry.X)
		if err != nil || len(xBytes) == 0 {
			return nil, errors.New("invalid EC x coordinate")
		}
		yBytes, err := base64.RawURLEncoding.DecodeString(entry.Y)
		if err != nil || len(yBytes) == 0 {
			return nil, errors.New("invalid EC y coordinate")
		}
		x := new(big.Int).SetBytes(xBytes)
		y := new(big.Int).SetBytes(yBytes)
		if !curve.IsOnCurve(x, y) {
			return nil, errors.New("EC point is not on curve")
		}
		return &ecdsa.PublicKey{Curve: curve, X: x, Y: y}, nil

	case "RSA":
		nBytes, err := base64.RawURLEncoding.DecodeString(entry.N)
		if err != nil || len(nBytes) == 0 {
			return nil, errors.New("invalid RSA modulus")
		}
		eBytes, err := base64.RawURLEncoding.DecodeString(entry.E)
		if err != nil || len(eBytes) == 0 {
			return nil, errors.New("invalid RSA exponent")
		}
		e := 0
		for _, b := range eBytes {
			e = (e << 8) | int(b)
		}
		if e < 3 || e%2 == 0 {
			return nil, errors.New("invalid RSA exponent value")
		}
		return &rsa.PublicKey{N: new(big.Int).SetBytes(nBytes), E: e}, nil

	case "OKP":
		if entry.Crv != "Ed25519" {
			return nil, fmt.Errorf("unsupported OKP curve %q", entry.Crv)
		}
		xBytes, err := base64.RawURLEncoding.DecodeString(entry.X)
		if err != nil || len(xBytes) != ed25519.PublicKeySize {
			return nil, errors.New("invalid Ed25519 public key")
		}
		return ed25519.PublicKey(xBytes), nil

	default:
		return nil, fmt.Errorf("unsupported JWK key type %q", entry.Kty)
	}
}
