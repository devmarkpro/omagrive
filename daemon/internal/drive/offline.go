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
	// DefaultConnectTimeout bounds TCP dial + TLS handshake waiting during Drive operations (INV-FUSE-03).
	DefaultConnectTimeout        = 5 * time.Second
	defaultTLSHandshakeTimeout   = 5 * time.Second
	defaultResponseHeaderTimeout = 30 * time.Second

	defaultOfflineBase = 5 * time.Second
	defaultOfflineMax  = 30 * time.Second
)

// NewDriveTransport returns an HTTP transport tuned with bounded 5s connect/TLS
// timeouts and 30s response header timeout so offline reads never hang (INV-FUSE-03).
func NewDriveTransport() *http.Transport {
	return newDriveTransport(DefaultConnectTimeout, defaultTLSHandshakeTimeout, defaultResponseHeaderTimeout)
}

func newDriveTransport(connectTimeout, tlsHandshakeTimeout, responseHeaderTimeout time.Duration) *http.Transport {
	return newDriveTransportWithDial(connectTimeout, tlsHandshakeTimeout, responseHeaderTimeout, nil)
}

func newDriveTransportWithDial(
	connectTimeout, tlsHandshakeTimeout, responseHeaderTimeout time.Duration,
	dialFn func(context.Context, string, string) (net.Conn, error),
) *http.Transport {
	if connectTimeout <= 0 {
		connectTimeout = DefaultConnectTimeout
	}
	if tlsHandshakeTimeout <= 0 {
		tlsHandshakeTimeout = defaultTLSHandshakeTimeout
	}
	if responseHeaderTimeout <= 0 {
		responseHeaderTimeout = defaultResponseHeaderTimeout
	}
	if dialFn == nil {
		dialer := &net.Dialer{
			Timeout:   connectTimeout,
			KeepAlive: 30 * time.Second,
		}
		dialFn = dialer.DialContext
	}
	return &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			dialCtx, cancel := context.WithTimeout(ctx, connectTimeout)
			defer cancel()
			return dialFn(dialCtx, network, addr)
		},
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          32,
		MaxIdleConnsPerHost:   16,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   tlsHandshakeTimeout,
		ResponseHeaderTimeout: responseHeaderTimeout,
		ExpectContinueTimeout: 1 * time.Second,
	}
}

// ContextTokenSource extends oauth2.TokenSource for token sources that honor
// per-request context deadlines and cancellation during token refresh (INV-FUSE-03).
type ContextTokenSource interface {
	TokenWithContext(ctx context.Context) (*oauth2.Token, error)
}

type contextBearerTransport struct {
	ts   oauth2.TokenSource
	base http.RoundTripper
}

func (t *contextBearerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	var (
		tok *oauth2.Token
		err error
	)
	if cts, ok := t.ts.(ContextTokenSource); ok {
		tok, err = cts.TokenWithContext(req.Context())
	} else {
		tok, err = t.ts.Token()
	}
	if err != nil {
		return nil, err
	}
	if tok == nil || strings.TrimSpace(tok.AccessToken) == "" {
		return nil, fmt.Errorf("%w: token source returned empty access token", auth.ErrAuthRequired)
	}
	clone := req.Clone(req.Context())
	tok.SetAuthHeader(clone)
	return t.base.RoundTrip(clone)
}

// NewHTTPClient wraps ts and base (defaulting to NewDriveTransport) in an
// *http.Client that refuses https->http redirect downgrades and, when ts is
// non-nil, injects Bearer tokens via ContextTokenSource when supported while
// preventing forwarding Bearer tokens to untrusted external hosts.
func NewHTTPClient(ts oauth2.TokenSource, base http.RoundTripper) *http.Client {
	if base == nil {
		base = NewDriveTransport()
	}
	rt := base
	if ts != nil {
		rt = &contextBearerTransport{
			ts:   ts,
			base: base,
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
			if isLoopbackHost(origHost) {
				if !isLoopbackHost(targetHost) {
					return fmt.Errorf("refusing Bearer redirect from loopback to non-loopback host %q", targetHost)
				}
			} else if !isAllowedBearerRedirectHost(origHost, targetHost) {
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
	stateGen      uint64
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
// atomically reserves the single in-flight probe slot and returns the current
// attempt generation, probe token, and a release callback that safely frees that slot.
func (o *OfflineTracker) AcquireProbe() (allowed bool, retryIn time.Duration, attemptGen uint64, probeToken uint64, release func()) {
	o.mu.Lock()
	defer o.mu.Unlock()

	if o.failures == 0 {
		return true, 0, o.stateGen, 0, func() {}
	}
	now := o.now()
	if now.Before(o.backoffUntil) {
		return false, o.backoffUntil.Sub(now), o.stateGen, 0, func() {}
	}
	if o.probeInFlight {
		return false, o.base, o.stateGen, 0, func() {}
	}
	o.probeInFlight = true
	o.probeGen++
	gen := o.probeGen
	attemptGen = o.stateGen
	var once sync.Once
	return true, 0, attemptGen, gen, func() {
		once.Do(func() {
			o.releaseProbeGen(gen)
		})
	}
}

// CheckAdmitted verifies immediately before dialing/sending that an attempt
// admitted before rate-limit pacing is still allowed under current offline
// backoff and single-probe rules.
func (o *OfflineTracker) CheckAdmitted(probeToken uint64) (bool, time.Duration) {
	o.mu.Lock()
	defer o.mu.Unlock()

	if o.failures == 0 {
		return true, 0
	}
	now := o.now()
	if now.Before(o.backoffUntil) {
		return false, o.backoffUntil.Sub(now)
	}
	if o.probeInFlight && (probeToken == 0 || probeToken != o.probeGen) {
		return false, o.base
	}
	return true, 0
}

// RecordSuccess clears sticky offline backoff only if no newer network failure
// invalidated attemptGen while this attempt was in flight.
func (o *OfflineTracker) RecordSuccess(attemptGen uint64) {
	o.mu.Lock()
	defer o.mu.Unlock()

	if attemptGen != o.stateGen {
		return
	}
	o.failures = 0
	o.backoffUntil = time.Time{}
	o.probeInFlight = false
	o.probeGen++
	o.stateGen++
}

// Reset unconditionally clears any sticky offline backoff and probe state.
func (o *OfflineTracker) Reset() {
	o.mu.Lock()
	defer o.mu.Unlock()

	o.failures = 0
	o.backoffUntil = time.Time{}
	o.probeInFlight = false
	o.probeGen++
	o.stateGen++
}

// RecordNetworkFailure advances the sticky backoff window and returns its duration.
// In-flight probe slot ownership remains intact until the probe caller invokes release or RecordSuccess.
func (o *OfflineTracker) RecordNetworkFailure() time.Duration {
	o.mu.Lock()
	defer o.mu.Unlock()

	o.failures++
	delay := o.backoffForFailures(o.failures)
	o.backoffUntil = o.now().Add(delay)
	o.stateGen++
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
