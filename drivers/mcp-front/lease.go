package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"sync"
	"time"
)

const (
	introspectPath = "/v1/leases/introspect"
	exchangePath   = "/v1/leases/exchange"
	// The longest a lease decision or a credential is reused: the
	// revocation lag (shared/connectors/leases.py MAX_CACHE_SECONDS).
	maxCache = 30 * time.Second
	// How long a refusal is remembered, so a caller retrying a dead lease
	// does not reach the exchange on every request.
	negativeCache = 5 * time.Second
	maxCacheItems = 4096
)

var (
	// errUnavailable: the exchange did not answer; nothing is cached.
	errUnavailable = errors.New("the lease exchange is unavailable")
	// errFrontRevoked: the exchange refused this pod's own identity (the
	// pod is being stopped).
	errFrontRevoked = errors.New("this server's identity was revoked")
)

// lease is what introspection says about a lease token. It never carries
// the token itself.
type lease struct {
	active      bool
	id          string
	connectorID string
	access      string
	expires     time.Time
	revision    int64
	selected    map[string]bool // nil means All, empty means zero
	deadline    time.Time
}

// grant is an exchanged credential, or why the exchange refused it.
type grant struct {
	credential string
	status     int    // 200, or the HTTP status to answer the caller with
	reason     string // the exchange's refusal, for the log
	cache      time.Duration
}

// authority is the lease exchange as the front calls it.
type authority interface {
	introspect(ctx context.Context, token string) (lease, error)
	exchange(ctx context.Context, token, operation string) (grant, error)
}

type httpAuthority struct {
	base     string
	identity string
	client   *http.Client
}

func newHTTPAuthority(base, identity string) *httpAuthority {
	return &httpAuthority{
		base:     base,
		identity: identity,
		client: &http.Client{
			Timeout: 10 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}
}

func (a *httpAuthority) post(ctx context.Context, path string, body map[string]string) (int, map[string]any, error) {
	payload, _ := json.Marshal(body)
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, a.base+path, bytes.NewReader(payload))
	if err != nil {
		return 0, nil, errUnavailable
	}
	request.Header.Set("Authorization", "Bearer "+a.identity)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-SRW-MCP-Selection", "1")
	response, err := a.client.Do(request)
	if err != nil {
		return 0, nil, errUnavailable
	}
	defer response.Body.Close()
	var answer map[string]any
	if err := json.NewDecoder(io.LimitReader(response.Body, 64*1024)).Decode(&answer); err != nil {
		answer = map[string]any{}
	}
	return response.StatusCode, answer, nil
}

var originalName = regexp.MustCompile("^[a-zA-Z0-9_.-]{1,128}$")

func (l *lease) setSelection(value any) bool {
	fields, ok := value.(map[string]any)
	if !ok || len(fields) != 3 {
		return false
	}
	revision, ok := fields["revision"].(float64)
	if !ok || revision < 1 || revision >= 1<<53 || float64(int64(revision)) != revision {
		return false
	}
	l.revision = int64(revision)
	names, ok := fields["names"].([]any)
	if !ok || len(names) > 4096 {
		return false
	}
	switch fields["mode"] {
	case "all":
		l.selected = nil
		return len(names) == 0
	case "selected":
		l.selected = make(map[string]bool, len(names))
		for _, raw := range names {
			name, ok := raw.(string)
			if !ok || !originalName.MatchString(name) || l.selected[name] {
				return false
			}
			l.selected[name] = true
		}
		return true
	}
	return false
}

func (l lease) permits(cfg *config, name string) bool {
	return l.access != "Catalog" && (l.selected == nil || l.selected[name]) && cfg.allowed(name, l.access)
}

func (a *httpAuthority) introspect(ctx context.Context, token string) (lease, error) {
	status, answer, err := a.post(ctx, introspectPath, map[string]string{"lease_token": token})
	if err != nil {
		return lease{}, err
	}
	switch {
	case status == http.StatusUnauthorized:
		return lease{}, errFrontRevoked
	case status == http.StatusForbidden:
		// A lease of another connector: never this pod's.
		return lease{}, nil
	case status != http.StatusOK:
		return lease{}, errUnavailable
	}
	active, _ := answer["active"].(bool)
	if !active {
		return lease{}, nil
	}
	found := lease{active: true}
	found.id, _ = answer["lease_id"].(string)
	found.connectorID, _ = answer["connector_id"].(string)
	found.access, _ = answer["access"].(string)
	if text, ok := answer["expires_at"].(string); ok {
		found.expires, _ = time.Parse(time.RFC3339Nano, text)
	}
	if found.id == "" || found.connectorID == "" || found.expires.IsZero() || !found.setSelection(answer["tool_selection"]) {
		return lease{}, errUnavailable
	}
	return found, nil
}

func (a *httpAuthority) exchange(ctx context.Context, token, operation string) (grant, error) {
	status, answer, err := a.post(ctx, exchangePath, map[string]string{"lease_token": token, "operation": operation})
	if err != nil {
		return grant{}, err
	}
	reason, _ := answer["error"].(string)
	switch status {
	case http.StatusOK:
		credential, _ := answer["credential"].(string)
		seconds, _ := answer["max_cache_seconds"].(float64)
		return grant{credential: credential, status: http.StatusOK, cache: time.Duration(seconds) * time.Second}, nil
	case http.StatusUnauthorized:
		return grant{}, errFrontRevoked
	case http.StatusForbidden:
		if reason == "operation_not_allowed" {
			return grant{status: http.StatusForbidden, reason: reason}, nil
		}
		// Revoked, expired or another connector's: the caller's lease is dead.
		return grant{status: http.StatusUnauthorized, reason: reason}, nil
	}
	return grant{}, errUnavailable
}

// authCache keeps lease decisions and credentials for the revocation lag at
// most, keyed by a digest of the lease token (never the token).
type authCache struct {
	authority authority
	now       func() time.Time
	mu        sync.Mutex
	leases    map[[32]byte]cachedLease
	grants    map[string]cachedGrant
	latest    int64 // one connector per front
}

type cachedLease struct {
	lease lease
	until time.Time
}

type cachedGrant struct {
	grant grant
	until time.Time
}

func newAuthCache(a authority, now func() time.Time) *authCache {
	return &authCache{authority: a, now: now, leases: map[[32]byte]cachedLease{}, grants: map[string]cachedGrant{}}
}

func tokenKey(token string) [32]byte {
	return sha256.Sum256([]byte(token))
}

// lease returns what the exchange says about the token, from the cache when
// the decision is fresh: a live lease for at most maxCache (and never past
// its expiry), a refusal for negativeCache.
func (c *authCache) lease(ctx context.Context, token string) (lease, error) {
	key := tokenKey(token)
	now := c.now()
	c.mu.Lock()
	cached, ok := c.leases[key]
	c.mu.Unlock()
	if ok && now.Before(cached.until) {
		c.mu.Lock()
		stale := cached.lease.active && cached.lease.revision < c.latest
		c.mu.Unlock()
		if !stale {
			return cached.lease, nil
		}
	}
	return c.introspect(ctx, token)
}

// leaseFresh asks the exchange, past the cache (a stream's re-check: its
// lag is then the re-check interval at most), and caches the answer.
func (c *authCache) leaseFresh(ctx context.Context, token string) (lease, error) {
	return c.introspect(ctx, token)
}

func (c *authCache) introspect(ctx context.Context, token string) (lease, error) {
	key := tokenKey(token)
	now := c.now()
	found, err := c.authority.introspect(ctx, token)
	if err != nil {
		return lease{}, err
	}
	until := now.Add(negativeCache)
	if found.active {
		until = now.Add(maxCache)
		if !found.expires.IsZero() && found.expires.Before(until) {
			until = found.expires
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now = c.now()
	if found.active {
		if !now.Before(until) || found.revision < c.latest {
			return lease{}, errUnavailable
		}
		found.deadline = until
		c.latest = found.revision
	}
	c.prune(now)
	c.leases[key] = cachedLease{lease: found, until: until}
	return found, nil
}

// credential exchanges the token for the upstream credential of one
// operation, reusing it for the exchange's max_cache_seconds (at most
// maxCache).
func (c *authCache) credential(ctx context.Context, token, operation string) (grant, error) {
	digest := tokenKey(token)
	key := fmt.Sprintf("%x:%s", digest[:], operation)
	now := c.now()
	c.mu.Lock()
	cached, ok := c.grants[key]
	c.mu.Unlock()
	if ok && now.Before(cached.until) {
		return cached.grant, nil
	}
	found, err := c.authority.exchange(ctx, token, operation)
	if err != nil {
		return grant{}, err
	}
	keep := negativeCache
	if found.status == http.StatusOK {
		keep = found.cache
		if keep > maxCache {
			keep = maxCache
		}
	}
	if keep > 0 {
		c.mu.Lock()
		c.prune(now)
		c.grants[key] = cachedGrant{grant: found, until: now.Add(keep)}
		c.mu.Unlock()
	}
	return found, nil
}

// prune drops expired entries, and every entry when the cache is still
// full; the caller holds the lock.
func (c *authCache) prune(now time.Time) {
	if len(c.leases)+len(c.grants) < maxCacheItems {
		return
	}
	for key, item := range c.leases {
		if !now.Before(item.until) {
			delete(c.leases, key)
		}
	}
	for key, item := range c.grants {
		if !now.Before(item.until) {
			delete(c.grants, key)
		}
	}
	if len(c.leases)+len(c.grants) >= maxCacheItems {
		c.leases = map[[32]byte]cachedLease{}
		c.grants = map[string]cachedGrant{}
	}
}
