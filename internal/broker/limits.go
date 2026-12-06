package broker

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"

	"golang.org/x/time/rate"
)

// PodLimiter is a token bucket per Pod UID. It stops one namespace from
// exhausting the broker or the cloud STS quota that all tenants share.
type PodLimiter struct {
	Rate  rate.Limit
	Burst int

	mu      sync.Mutex
	buckets map[string]*bucket
	swept   time.Time
}

type bucket struct {
	l    *rate.Limiter
	seen time.Time
}

// Allow reports whether the Pod may make another request now.
func (p *PodLimiter) Allow(podUID string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	if p.buckets == nil {
		p.buckets = map[string]*bucket{}
	}
	// Drop idle buckets so deleted Pods do not leak memory.
	if now.Sub(p.swept) > 10*time.Minute {
		for k, b := range p.buckets {
			if now.Sub(b.seen) > 10*time.Minute {
				delete(p.buckets, k)
			}
		}
		p.swept = now
	}
	b, ok := p.buckets[podUID]
	if !ok {
		b = &bucket{l: rate.NewLimiter(p.Rate, p.Burst)}
		p.buckets[podUID] = b
	}
	b.seen = now
	return b.l.Allow()
}

// newReviewLimiter bounds TokenReviews per client IP. Only tokens the
// broker has not validated recently count: a known valid token is never
// limited, so a workload that floods the broker with bad tokens cannot lock
// out its sidecar's current token, and slows down at most its own Pod's
// next token renewal (agents retry 429). One review per second is far more
// than an agent needs: its token changes every few minutes.
func newReviewLimiter() *PodLimiter {
	return &PodLimiter{Rate: 1, Burst: 10}
}

// clientIP is the remote address without its port.
func clientIP(r *http.Request) string {
	if host, _, err := net.SplitHostPort(r.RemoteAddr); err == nil {
		return host
	}
	return r.RemoteAddr
}

// CachingAuthenticator remembers successful token reviews for a short
// time. Each sidecar request would otherwise cost one TokenReview call to
// the API server. The broker still reads the Pod live and checks its UID,
// so a deleted Pod's token stops working immediately.
type CachingAuthenticator struct {
	Next Authenticator
	TTL  time.Duration
	// Reviews bounds TokenReview calls (cache misses) for all callers, so
	// no flood of new tokens can overload the API server. Nil: no bound.
	Reviews *rate.Limiter

	mu    sync.Mutex
	cache map[[32]byte]cachedIdentity
}

type cachedIdentity struct {
	id      Identity
	err     error
	expires time.Time
}

// failureTTL is how long a rejected token stays rejected without another
// TokenReview.
const failureTTL = 10 * time.Second

// Known returns the cached result for token, if there is one.
func (c *CachingAuthenticator) Known(token string) (Identity, error, bool) {
	key := sha256.Sum256([]byte(token))
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.cache[key]; ok && time.Now().Before(e.expires) {
		return e.id, e.err, true
	}
	return Identity{}, nil, false
}

func (c *CachingAuthenticator) Authenticate(ctx context.Context, token string) (Identity, error) {
	key := sha256.Sum256([]byte(token))
	now := time.Now()
	c.mu.Lock()
	if e, ok := c.cache[key]; ok && now.Before(e.expires) {
		c.mu.Unlock()
		return e.id, e.err
	}
	c.mu.Unlock()
	if c.Reviews != nil && !c.Reviews.Allow() {
		return Identity{}, fmt.Errorf("%w: too many token reviews; try again", ErrAuthUnavailable)
	}
	id, err := c.Next.Authenticate(ctx, token)
	if errors.Is(err, ErrAuthUnavailable) {
		return id, err // an outage, not a verdict on the token
	}
	if err != nil {
		c.remember(key, id, err, failureTTL)
		return id, err
	}
	c.remember(key, id, nil, c.TTL)
	return id, nil
}

// remember evicts expired successes and rejections before inserting a new
// result. A stream of unique rejected tokens must not grow the cache forever.
func (c *CachingAuthenticator) remember(key [32]byte, id Identity, err error, ttl time.Duration) {
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cache == nil {
		c.cache = map[[32]byte]cachedIdentity{}
	}
	for k, e := range c.cache {
		if !now.Before(e.expires) {
			delete(c.cache, k)
		}
	}
	c.cache[key] = cachedIdentity{id: id, err: err, expires: now.Add(ttl)}
}
