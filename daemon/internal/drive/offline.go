package drive

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/oauth2"

	"github.com/devmarkpro/omagrive/daemon/internal/auth"
)

const (
	defaultOfflineBase = 5 * time.Second
	defaultOfflineMax  = 30 * time.Second
)

// NewDriveTransport returns an HTTP transport tuned with bounded 5s connect/TLS
// timeouts and 30s response header timeout so offline reads never hang (INV-FUSE-03).
func NewDriveTransport() *http.Transport {
	dialer := &net.Dialer{
		Timeout:   5 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	return &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           dialer.DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          32,
		MaxIdleConnsPerHost:   16,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
}

// NewHTTPClient wraps ts and base (defaulting to NewDriveTransport) in an
// *http.Client that refuses https->http redirect downgrades and, when ts is
// non-nil, prevents forwarding Bearer tokens to untrusted external hosts.
func NewHTTPClient(ts oauth2.TokenSource, base http.RoundTripper) *http.Client {
	if base == nil {
		base = NewDriveTransport()
	}
	rt := base
	if ts != nil {
		rt = &oauth2.Transport{
			Source: ts,
			Base:   base,
		}
	}
	return &http.Client{
		Transport:     rt,
		CheckRedirect: makeRedirectChecker(ts != nil),
	}
}

func makeRedirectChecker(restrictBearerHosts bool) func(*http.Request, []*http.Request) error {
	return func(req *http.Request, via []*http.Request) error {
		if len(via) >= 10 {
			return errors.New("stopped after 10 redirects")
		}
		for _, prev := range via {
			if prev.URL.Scheme == "https" && req.URL.Scheme != "https" {
				return fmt.Errorf("refusing insecure redirect downgrade from https to %q", req.URL.Scheme)
			}
		}
		if restrictBearerHosts && len(via) > 0 {
			origHost := via[0].URL.Hostname()
			targetHost := req.URL.Hostname()
			if !isLoopbackHost(origHost) && !isAllowedBearerRedirectHost(origHost, targetHost) {
				return fmt.Errorf("refusing Bearer redirect to untrusted host %q", targetHost)
			}
		}
		return nil
	}
}

func isAllowedBearerRedirectHost(origHost, targetHost string) bool {
	if targetHost == "" {
		return false
	}
	if strings.EqualFold(origHost, targetHost) {
		return true
	}
	lower := strings.ToLower(strings.TrimSuffix(targetHost, "."))
	for _, domain := range []string{"googleapis.com", "googleusercontent.com", "google.com"} {
		if lower == domain || strings.HasSuffix(lower, "."+domain) {
			return true
		}
	}
	return false
}

// OfflineOptions configures OfflineTracker sticky backoff bounds and clock.
type OfflineOptions struct {
	Base time.Duration
	Max  time.Duration
	Now  func() time.Time
}

// OfflineTracker implements sticky exponential offline backoff (5s -> 10s -> 20s -> 30s).
// While inside the backoff window, consecutive reads fail fast without dialing;
// once the window expires, AcquireProbe permits a single concurrent probe (INV-FUSE-03).
type OfflineTracker struct {
	base time.Duration
	max  time.Duration
	now  func() time.Time

	mu            sync.Mutex
	failures      int
	backoffUntil  time.Time
	probeInFlight bool
	probeGen      uint64
}

// NewOfflineTracker constructs an OfflineTracker.
func NewOfflineTracker(opts OfflineOptions) *OfflineTracker {
	base := opts.Base
	if base <= 0 {
		base = defaultOfflineBase
	}
	maxB := opts.Max
	if maxB <= 0 {
		maxB = defaultOfflineMax
	}
	if maxB < base {
		maxB = base
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &OfflineTracker{
		base: base,
		max:  maxB,
		now:  nowFn,
	}
}

// Allow performs a side-effect-free check reporting whether a network request
// would be permitted right now.
func (o *OfflineTracker) Allow() (bool, time.Duration) {
	o.mu.Lock()
	defer o.mu.Unlock()

	if o.failures == 0 {
		return true, 0
	}
	now := o.now()
	if now.Before(o.backoffUntil) {
		return false, o.backoffUntil.Sub(now)
	}
	if o.probeInFlight {
		return false, o.base
	}
	return true, 0
}

// AcquireProbe checks backoff state and, when a probe is needed after expiry,
// atomically reserves the single in-flight probe slot and returns a release
// callback that safely frees that specific probe slot if aborted/canceled.
func (o *OfflineTracker) AcquireProbe() (allowed bool, retryIn time.Duration, release func()) {
	o.mu.Lock()
	defer o.mu.Unlock()

	if o.failures == 0 {
		return true, 0, func() {}
	}
	now := o.now()
	if now.Before(o.backoffUntil) {
		return false, o.backoffUntil.Sub(now), func() {}
	}
	if o.probeInFlight {
		return false, o.base, func() {}
	}
	o.probeInFlight = true
	o.probeGen++
	gen := o.probeGen
	var once sync.Once
	return true, 0, func() {
		once.Do(func() {
			o.releaseProbeGen(gen)
		})
	}
}

// RecordSuccess clears any sticky offline backoff and releases any probe slot.
func (o *OfflineTracker) RecordSuccess() {
	o.mu.Lock()
	defer o.mu.Unlock()

	o.failures = 0
	o.backoffUntil = time.Time{}
	o.probeInFlight = false
	o.probeGen++
}

// RecordNetworkFailure advances the sticky backoff window and returns its duration.
func (o *OfflineTracker) RecordNetworkFailure() time.Duration {
	o.mu.Lock()
	defer o.mu.Unlock()

	o.failures++
	delay := o.backoffForFailures(o.failures)
	o.backoffUntil = o.now().Add(delay)
	o.probeInFlight = false
	o.probeGen++
	return delay
}

func (o *OfflineTracker) releaseProbeGen(gen uint64) {
	o.mu.Lock()
	defer o.mu.Unlock()

	if o.probeGen == gen {
		o.probeInFlight = false
	}
}

func (o *OfflineTracker) backoffForFailures(failures int) time.Duration {
	if failures <= 1 {
		return o.base
	}
	d := o.base
	for i := 1; i < failures; i++ {
		if d >= o.max/2 {
			return o.max
		}
		d *= 2
	}
	if d > o.max {
		return o.max
	}
	return d
}

// IsNetworkError reports whether err represents a transport/dial/DNS/timeout
// failure indicating Drive reachability loss, excluding caller cancellation
// and OAuth invalid_grant authentication failures.
func IsNetworkError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, auth.ErrAuthRequired) || auth.IsInvalidGrant(err) {
		return false
	}

	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		if errors.Is(urlErr.Err, context.Canceled) || errors.Is(urlErr.Err, auth.ErrAuthRequired) || auth.IsInvalidGrant(urlErr.Err) {
			return false
		}
		if urlErr.Timeout() {
			return true
		}
		return IsNetworkError(urlErr.Err)
	}

	var opErr *net.OpError
	if errors.As(err, &opErr) {
		return true
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	for _, errno := range []syscall.Errno{
		syscall.ECONNREFUSED,
		syscall.ECONNRESET,
		syscall.ECONNABORTED,
		syscall.ENETUNREACH,
		syscall.EHOSTUNREACH,
		syscall.ETIMEDOUT,
		syscall.EPIPE,
	} {
		if errors.Is(err, errno) {
			return true
		}
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	return false
}
