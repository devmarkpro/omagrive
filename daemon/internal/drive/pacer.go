package drive

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"golang.org/x/time/rate"
	"google.golang.org/api/googleapi"

	"github.com/devmarkpro/omagrive/daemon/internal/auth"
	"github.com/devmarkpro/omagrive/daemon/internal/config"
)

var (
	// ErrInsufficientPermissions indicates HTTP 403 insufficientFilePermissions (terminal, no retry).
	ErrInsufficientPermissions = errors.New("google drive: insufficient file permissions")
	// ErrAbusiveFile indicates HTTP 403 cannotDownloadAbusiveFile (terminal, no retry).
	ErrAbusiveFile = errors.New("google drive: cannot download abusive file")
	// ErrDownloadQuotaExceeded indicates HTTP 403 downloadQuotaExceeded (terminal, no retry).
	ErrDownloadQuotaExceeded = errors.New("google drive: download quota exceeded")
	// ErrStorageQuotaExceeded indicates HTTP 403 storageQuotaExceeded (terminal, no retry).
	ErrStorageQuotaExceeded = errors.New("google drive: storage quota exceeded")
	// ErrConflict indicates HTTP 409 conflict (e.g. duplicate pre-generated file/folder ID).
	ErrConflict = errors.New("google drive: conflict")
	// ErrNotFound indicates HTTP 404 not found.
	ErrNotFound = errors.New("google drive: not found")
	// ErrOffline indicates Drive is currently unreachable or inside sticky offline backoff.
	ErrOffline = errors.New("google drive: offline")
)

const (
	defaultRequestsPerSecond = 10.0
	defaultBurst             = 20
	defaultBaseBackoff       = 500 * time.Millisecond
	defaultMaxBackoff        = 30 * time.Second
	defaultMaxRetries        = 5
	maxRetryAfterCap         = 2 * time.Minute
	maxRetryAfterSeconds     = math.MaxInt64 / int64(time.Second)
)

// PacerOptions configures token-bucket rate limiting and Drive backoff retries.
type PacerOptions struct {
	RequestsPerSecond float64
	Burst             int
	BaseBackoff       time.Duration
	MaxBackoff        time.Duration
	MaxRetries        int
	Now               func() time.Time
	Sleep             func(ctx context.Context, d time.Duration) error
	Jitter            func(d time.Duration) time.Duration
}

// Pacer enforces Drive API rate limits with a token bucket and classifies
// 403/401/429/5xx responses for jittered exponential backoff + Retry-After.
type Pacer struct {
	limiter     *rate.Limiter
	baseBackoff time.Duration
	maxBackoff  time.Duration
	maxRetries  int
	now         func() time.Time
	sleep       func(ctx context.Context, d time.Duration) error
	jitter      func(d time.Duration) time.Duration
	waitForTest func(ctx context.Context) error
}

// NewPacer constructs a Pacer with sensible defaults for Drive v3 requests.
func NewPacer(opts PacerOptions) *Pacer {
	rps := opts.RequestsPerSecond
	if rps <= 0 {
		rps = defaultRequestsPerSecond
	}
	burst := opts.Burst
	if burst <= 0 {
		burst = defaultBurst
	}
	base := opts.BaseBackoff
	if base <= 0 {
		base = defaultBaseBackoff
	}
	maxB := opts.MaxBackoff
	if maxB <= 0 {
		maxB = defaultMaxBackoff
	}
	if maxB < base {
		maxB = base
	}
	maxRetries := opts.MaxRetries
	if maxRetries <= 0 {
		maxRetries = defaultMaxRetries
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	sleepFn := opts.Sleep
	if sleepFn == nil {
		sleepFn = defaultContextSleep
	}
	jitterFn := opts.Jitter
	if jitterFn == nil {
		jitterFn = cryptoBackoffJitter
	}

	return &Pacer{
		limiter:     rate.NewLimiter(rate.Limit(rps), burst),
		baseBackoff: base,
		maxBackoff:  maxB,
		maxRetries:  maxRetries,
		now:         nowFn,
		sleep:       sleepFn,
		jitter:      jitterFn,
	}
}

// Wait blocks until the token bucket allows one request or ctx is canceled.
func (p *Pacer) Wait(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if p.waitForTest != nil {
		if err := p.waitForTest(ctx); err != nil {
			return err
		}
	}
	return p.limiter.Wait(ctx)
}

// ClassifyError maps a Drive/OAuth/HTTP error into whether it should be retried,
// any server Retry-After hint, and a sanitized sentinel or error.
func (p *Pacer) ClassifyError(err error) (retryable bool, retryAfter time.Duration, mapped error) {
	if err == nil {
		return false, 0, nil
	}
	if errors.Is(err, auth.ErrAuthRequired) {
		return false, 0, fmt.Errorf("%w", auth.ErrAuthRequired)
	}

	var gErr *googleapi.Error
	if errors.As(err, &gErr) {
		reasons := make([]string, 0, len(gErr.Errors))
		for _, item := range gErr.Errors {
			if item.Reason != "" {
				reasons = append(reasons, item.Reason)
			}
		}
		msg := gErr.Message
		if len(reasons) == 0 && gErr.Body != "" {
			bodyReasons, bodyMsg := ParseDriveErrorBody([]byte(gErr.Body))
			reasons = append(reasons, bodyReasons...)
			if msg == "" {
				msg = bodyMsg
			}
		}
		var ra string
		if gErr.Header != nil {
			ra = gErr.Header.Get("Retry-After")
		}
		return classifyHTTPStatus(gErr.Code, reasons, ra, msg, p.now())
	}

	if auth.IsInvalidGrant(err) {
		return false, 0, fmt.Errorf("%w", auth.ErrAuthRequired)
	}

	return false, 0, fmt.Errorf("google drive request failed: %s", config.RedactString(err.Error()))
}

func (p *Pacer) nextDelay(attempt int, retryAfter time.Duration) time.Duration {
	delay := p.baseBackoff
	for i := 0; i < attempt; i++ {
		if delay >= p.maxBackoff/2 {
			delay = p.maxBackoff
			break
		}
		delay *= 2
	}
	if delay > p.maxBackoff {
		delay = p.maxBackoff
	}
	delay = p.jitter(delay)
	if delay < 0 {
		delay = 0
	}
	if delay > p.maxBackoff {
		delay = p.maxBackoff
	}
	if retryAfter > 0 {
		if retryAfter > maxRetryAfterCap {
			retryAfter = maxRetryAfterCap
		}
		if retryAfter > delay {
			delay = retryAfter
		}
	}
	return delay
}

func classifyHTTPStatus(code int, reasons []string, retryAfterHeader, msg string, now time.Time) (retryable bool, retryAfter time.Duration, mapped error) {
	safeMsg := config.RedactString(strings.TrimSpace(msg))

	if code == http.StatusUnauthorized {
		return false, 0, fmt.Errorf("%w: HTTP 401", auth.ErrAuthRequired)
	}

	if code == http.StatusForbidden {
		for _, reason := range reasons {
			switch {
			case strings.EqualFold(reason, "insufficientFilePermissions"):
				return false, 0, fmt.Errorf("%w: %s", ErrInsufficientPermissions, safeMsg)
			case strings.EqualFold(reason, "cannotDownloadAbusiveFile"):
				return false, 0, fmt.Errorf("%w: %s", ErrAbusiveFile, safeMsg)
			case strings.EqualFold(reason, "downloadQuotaExceeded"):
				return false, 0, fmt.Errorf("%w: %s", ErrDownloadQuotaExceeded, safeMsg)
			case strings.EqualFold(reason, "storageQuotaExceeded"):
				return false, 0, fmt.Errorf("%w: %s", ErrStorageQuotaExceeded, safeMsg)
			}
		}
		for _, reason := range reasons {
			switch {
			case strings.EqualFold(reason, "rateLimitExceeded"),
				strings.EqualFold(reason, "userRateLimitExceeded"),
				strings.EqualFold(reason, "backendError"),
				strings.EqualFold(reason, "internalError"):
				ra, _ := ParseRetryAfter(retryAfterHeader, now)
				return true, ra, fmt.Errorf("google drive HTTP 403 (%s): %s", config.RedactString(reason), safeMsg)
			}
		}
		if len(reasons) > 0 {
			return false, 0, fmt.Errorf("google drive HTTP 403 (%s): %s", config.RedactString(reasons[0]), safeMsg)
		}
		return false, 0, fmt.Errorf("google drive HTTP 403: %s", safeMsg)
	}

	if code == http.StatusTooManyRequests {
		ra, _ := ParseRetryAfter(retryAfterHeader, now)
		return true, ra, fmt.Errorf("google drive HTTP 429: %s", safeMsg)
	}

	if code == http.StatusNotFound {
		return false, 0, fmt.Errorf("%w: google drive HTTP 404: %s", ErrNotFound, safeMsg)
	}

	if code == http.StatusConflict {
		return false, 0, fmt.Errorf("%w: google drive HTTP 409: %s", ErrConflict, safeMsg)
	}

	if code >= 500 && code <= 599 {
		ra, _ := ParseRetryAfter(retryAfterHeader, now)
		return true, ra, fmt.Errorf("google drive HTTP %d: %s", code, safeMsg)
	}

	return false, 0, fmt.Errorf("google drive HTTP %d: %s", code, safeMsg)
}

// ParseRetryAfter parses an HTTP Retry-After header containing either integer
// seconds or an HTTP-date relative to now, guarding against int64 overflow.
func ParseRetryAfter(val string, now time.Time) (time.Duration, bool) {
	trimmed := strings.TrimSpace(val)
	if trimmed == "" {
		return 0, false
	}
	if secs, err := strconv.ParseInt(trimmed, 10, 64); err == nil {
		if secs <= 0 {
			return 0, true
		}
		if secs >= maxRetryAfterSeconds {
			return time.Duration(math.MaxInt64), true
		}
		return time.Duration(secs) * time.Second, true
	}
	if t, err := http.ParseTime(trimmed); err == nil {
		d := t.Sub(now)
		if d < 0 {
			d = 0
		}
		return d, true
	}
	return 0, false
}

// ParseDriveErrorBody extracts Drive error reasons and message from a JSON error body.
func ParseDriveErrorBody(body []byte) (reasons []string, message string) {
	if len(body) == 0 {
		return nil, ""
	}
	var payload struct {
		Error struct {
			Message string `json:"message"`
			Errors  []struct {
				Reason  string `json:"reason"`
				Message string `json:"message"`
			} `json:"errors"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, ""
	}
	message = payload.Error.Message
	for _, item := range payload.Error.Errors {
		if item.Reason != "" {
			reasons = append(reasons, item.Reason)
		}
		if message == "" && item.Message != "" {
			message = item.Message
		}
	}
	return reasons, message
}

func defaultContextSleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func cryptoBackoffJitter(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return d
	}
	// Uniform multiplier in [0.5, 1.5).
	v := binary.LittleEndian.Uint64(b[:]) >> 11
	frac := float64(v) / float64(uint64(1)<<53)
	factor := 0.5 + frac
	return time.Duration(float64(d) * factor)
}
