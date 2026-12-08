package auth

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"

	"github.com/devmarkpro/omagrive/daemon/internal/config"
)

const (
	// DefaultTimeout bounds how long a single interactive OAuth sign-in flow waits
	// for the browser callback (INV-SEC-03).
	DefaultTimeout = 5 * time.Minute

	// ScopeDrive is the full Google Drive v3 API OAuth2 scope required by OmaGDrive.
	ScopeDrive = "https://www.googleapis.com/auth/drive"

	// DefaultRevokeURL is Google's OAuth2 token revocation endpoint.
	DefaultRevokeURL = "https://oauth2.googleapis.com/revoke"

	callbackPath = "/oauth2/callback"
	stateBytes   = 32
)

var (
	// ErrFlowInProgress indicates another OAuth sign-in flow is already active (INV-SEC-03).
	ErrFlowInProgress = errors.New("oauth sign-in flow already in progress")
	// ErrStateMismatch indicates a callback request carried a missing or mismatched state token.
	ErrStateMismatch = errors.New("oauth callback state mismatch")
	// ErrFlowCanceled indicates the active OAuth sign-in flow was canceled.
	ErrFlowCanceled = errors.New("oauth sign-in flow canceled")
	// ErrFlowTimedOut indicates the OAuth sign-in flow exceeded its timeout.
	ErrFlowTimedOut = errors.New("oauth sign-in flow timed out")
	// ErrAccessDenied indicates the user denied consent on the OAuth authorization screen.
	ErrAccessDenied = errors.New("oauth access denied")
	// ErrAuthRequired indicates stored OAuth credentials/tokens are missing or revoked (invalid_grant).
	ErrAuthRequired = errors.New("google drive authentication required")
)

// AccountInfo identifies the authenticated Google Drive account resolved via About.Get.
type AccountInfo struct {
	AccountID string
	Email     string
}

// AccountResolver resolves the signed-in Google account identity from a valid TokenSource.
// Using a callback decouples internal/auth from internal/drive to avoid package cycles.
type AccountResolver func(ctx context.Context, ts oauth2.TokenSource) (AccountInfo, error)

// BrowserOpener launches the user's browser for the given validated OAuth consent URL.
type BrowserOpener func(ctx context.Context, authURL string) error

// FlowOptions configures a FlowManager instance.
type FlowOptions struct {
	ConfigManager   *config.Manager
	Endpoint        oauth2.Endpoint
	RevokeURL       string
	HTTPClient      *http.Client
	Timeout         time.Duration
	BrowserOpener   BrowserOpener
	AccountResolver AccountResolver
	Logger          *slog.Logger
	OnAuthURL       func(authURL string)
	// Credentials supplies optional pending OAuth client credentials to use during
	// sign-in and persist atomically after authorization succeeds (with rollback on error).
	Credentials *config.Credentials
}

type activeFlow struct {
	cancel   context.CancelFunc
	listener net.Listener
	canceled atomic.Bool
}

// FlowManager orchestrates OAuth2 PKCE loopback sign-in flows strictly bound to
// 127.0.0.1:0 with single in-flight enforcement (INV-SEC-01, INV-SEC-02, INV-SEC-03).
type FlowManager struct {
	cfgMgr          *config.Manager
	endpoint        oauth2.Endpoint
	revokeURL       string
	httpClient      *http.Client
	timeout         time.Duration
	browserOpener   BrowserOpener
	accountResolver AccountResolver
	logger          *slog.Logger
	onAuthURL       func(authURL string)
	pendingCreds    *config.Credentials

	mu         sync.Mutex
	active     bool
	activeFlow *activeFlow

	beforeSaveConfigHookForTest     func() error
	afterSaveCredentialsHookForTest func() error
	afterSaveTokenHookForTest       func() error
	afterSaveConfigHookForTest      func() error
}

// NewFlowManager constructs a FlowManager after validating required dependencies.
func NewFlowManager(opts FlowOptions) (*FlowManager, error) {
	if opts.ConfigManager == nil {
		return nil, errors.New("FlowManager requires non-nil ConfigManager")
	}
	if opts.AccountResolver == nil {
		return nil, errors.New("FlowManager requires non-nil AccountResolver")
	}

	endpoint := opts.Endpoint
	if endpoint.AuthURL == "" && endpoint.TokenURL == "" {
		endpoint = google.Endpoint
	}
	if endpoint.AuthURL == "" || endpoint.TokenURL == "" {
		return nil, errors.New("FlowManager Endpoint requires both AuthURL and TokenURL")
	}
	if _, err := validateEndpointURL(endpoint.AuthURL); err != nil {
		return nil, fmt.Errorf("invalid Endpoint.AuthURL: %w", err)
	}
	if _, err := validateEndpointURL(endpoint.TokenURL); err != nil {
		return nil, fmt.Errorf("invalid Endpoint.TokenURL: %w", err)
	}

	revokeURL := strings.TrimSpace(opts.RevokeURL)
	if revokeURL == "" {
		revokeURL = DefaultRevokeURL
	}
	if _, err := validateEndpointURL(revokeURL); err != nil {
		return nil, fmt.Errorf("invalid RevokeURL: %w", err)
	}

	httpClient := opts.HTTPClient
	if httpClient == nil {
		httpClient = defaultAuthHTTPClient()
	}

	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}

	opener := opts.BrowserOpener
	if opener == nil {
		opener = OpenBrowser
	}

	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, config.NewLoggerOptions(slog.LevelInfo)))
	}

	var pendingCreds *config.Credentials
	if opts.Credentials != nil {
		c := *opts.Credentials
		pendingCreds = &c
	}

	return &FlowManager{
		cfgMgr:          opts.ConfigManager,
		endpoint:        endpoint,
		revokeURL:       revokeURL,
		httpClient:      httpClient,
		timeout:         timeout,
		browserOpener:   opener,
		accountResolver: opts.AccountResolver,
		logger:          logger,
		onAuthURL:       opts.OnAuthURL,
		pendingCreds:    pendingCreds,
	}, nil
}

var defaultBrowserOpeners = []string{
	"/usr/bin/xdg-open",
	"/usr/local/bin/xdg-open",
	"/bin/xdg-open",
}

// OpenBrowser validates authURL strictly as an https:// URL without control or
// whitespace characters and opens it via an absolute xdg-open binary from fixed
// standard directories without shell interpolation or PATH lookups.
func OpenBrowser(ctx context.Context, authURL string) error {
	return openBrowserWithCandidates(ctx, authURL, defaultBrowserOpeners)
}

func openBrowserWithCandidates(ctx context.Context, authURL string, candidates []string) error {
	if ctx == nil {
		return errors.New("open browser: context must not be nil")
	}
	u, err := validateHTTPSURL(authURL)
	if err != nil {
		return fmt.Errorf("open browser: %w", err)
	}
	openerPath, err := resolveBrowserOpener(candidates)
	if err != nil {
		return err
	}
	// #nosec G204 -- INV-SEC-03/05: openerPath is resolved strictly from fixed system candidate paths and u is a validated https URL passed as a single argv item.
	cmd := exec.CommandContext(ctx, openerPath, u.String())
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("xdg-open: %w", err)
	}
	return nil
}

func resolveBrowserOpener(candidates []string) (string, error) {
	for _, candidate := range candidates {
		if !filepath.IsAbs(candidate) {
			continue
		}
		info, err := os.Stat(candidate)
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		perm := info.Mode().Perm()
		if perm&0o111 == 0 || perm&0o002 != 0 {
			continue
		}
		return candidate, nil
	}
	return "", errors.New("open browser: no non-world-writable executable xdg-open found in standard system directories")
}

func (m *FlowManager) loadFlowCredentials() (config.Credentials, bool, error) {
	if m.pendingCreds != nil {
		creds := *m.pendingCreds
		if strings.TrimSpace(creds.ClientID) == "" || strings.TrimSpace(creds.ClientSecret) == "" {
			return config.Credentials{}, false, errors.New("oauth client_id and client_secret must be configured")
		}
		return creds, true, nil
	}
	creds, err := m.cfgMgr.LoadCredentials()
	if err != nil {
		return config.Credentials{}, false, fmt.Errorf("load oauth credentials: %s", scrubSecrets(err.Error()))
	}
	if strings.TrimSpace(creds.ClientID) == "" || strings.TrimSpace(creds.ClientSecret) == "" {
		return config.Credentials{}, false, errors.New("oauth client_id and client_secret must be configured")
	}
	return creds, false, nil
}

// Start runs a single OAuth2 Desktop PKCE loopback sign-in flow (INV-SEC-03),
// persists 0600 credentials (when supplied) and token.json (INV-SEC-01), updates
// config.json with non-secret account metadata, and returns the resolved AccountInfo.
func (m *FlowManager) Start(ctx context.Context) (AccountInfo, error) {
	if ctx == nil {
		return AccountInfo{}, errors.New("auth: context must not be nil")
	}

	m.mu.Lock()
	if m.active {
		m.mu.Unlock()
		return AccountInfo{}, ErrFlowInProgress
	}
	m.mu.Unlock()

	if err := ctx.Err(); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return AccountInfo{}, ErrFlowTimedOut
		}
		return AccountInfo{}, ErrFlowCanceled
	}

	if _, err := m.cfgMgr.LoadConfig(); err != nil {
		return AccountInfo{}, fmt.Errorf("load config before oauth: %w", err)
	}

	creds, saveCreds, err := m.loadFlowCredentials()
	if err != nil {
		return AccountInfo{}, err
	}

	m.mu.Lock()
	if m.active {
		m.mu.Unlock()
		return AccountInfo{}, ErrFlowInProgress
	}
	if err := ctx.Err(); err != nil {
		m.mu.Unlock()
		if errors.Is(err, context.DeadlineExceeded) {
			return AccountInfo{}, ErrFlowTimedOut
		}
		return AccountInfo{}, ErrFlowCanceled
	}

	flowCtx, cancel := context.WithTimeout(ctx, m.timeout)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		cancel()
		m.mu.Unlock()
		return AccountInfo{}, fmt.Errorf("bind loopback oauth listener: %w", err)
	}
	tcpAddr, ok := ln.Addr().(*net.TCPAddr)
	if !ok || !tcpAddr.IP.IsLoopback() || tcpAddr.Port <= 0 {
		_ = ln.Close()
		cancel()
		m.mu.Unlock()
		return AccountInfo{}, errors.New("oauth listener did not bind to loopback TCP port")
	}

	flow := &activeFlow{
		cancel:   cancel,
		listener: ln,
	}
	m.active = true
	m.activeFlow = flow
	m.mu.Unlock()

	var wg sync.WaitGroup
	var srv *http.Server
	var shutdownOnce sync.Once
	shutdownServer := func() {
		shutdownOnce.Do(func() {
			if srv != nil {
				shutCtx, shutCancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer shutCancel()
				_ = srv.Shutdown(shutCtx)
			}
			_ = ln.Close()
		})
	}

	defer func() {
		m.mu.Lock()
		m.active = false
		m.activeFlow = nil
		m.mu.Unlock()
	}()
	defer wg.Wait()
	defer cancel()
	defer shutdownServer()

	state, err := generateRandomState()
	if err != nil {
		return AccountInfo{}, err
	}
	verifier := oauth2.GenerateVerifier()

	redirectURL := fmt.Sprintf("http://127.0.0.1:%d%s", tcpAddr.Port, callbackPath)
	oauthCfg := &oauth2.Config{
		ClientID:     creds.ClientID,
		ClientSecret: creds.ClientSecret,
		Endpoint:     m.endpoint,
		RedirectURL:  redirectURL,
		Scopes:       []string{ScopeDrive},
	}

	authURL := oauthCfg.AuthCodeURL(
		state,
		oauth2.AccessTypeOffline,
		oauth2.SetAuthURLParam("prompt", "consent"),
		oauth2.S256ChallengeOption(verifier),
	)

	type callbackResult struct {
		code string
		err  error
	}
	resultCh := make(chan callbackResult, 1)
	var deliverOnce sync.Once

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != callbackPath {
			http.NotFound(w, r)
			return
		}
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		q := r.URL.Query()
		if err := validateCallbackState(state, q.Get("state")); err != nil {
			// INV-SEC-03: Reject stray/CSRF hits with 400 WITHOUT aborting the active flow.
			m.logger.Warn("oauth loopback callback rejected due to state mismatch")
			http.Error(w, "invalid oauth state", http.StatusBadRequest)
			return
		}

		if oauthErr := q.Get("error"); oauthErr != "" {
			writeStaticHTML(w, http.StatusBadRequest, callbackErrorHTML)
			mapped := mapCallbackError(oauthErr)
			deliverOnce.Do(func() {
				resultCh <- callbackResult{err: mapped}
			})
			return
		}

		code := q.Get("code")
		if strings.TrimSpace(code) == "" {
			http.Error(w, "missing authorization code", http.StatusBadRequest)
			return
		}

		writeStaticHTML(w, http.StatusOK, callbackSuccessHTML)
		deliverOnce.Do(func() {
			resultCh <- callbackResult{code: code}
		})
	})

	srv = &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       30 * time.Second,
		MaxHeaderBytes:    1 << 16,
	}

	serverErrCh := make(chan error, 1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		if serveErr := srv.Serve(ln); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			select {
			case serverErrCh <- serveErr:
			default:
			}
		}
	}()

	if m.onAuthURL != nil {
		m.onAuthURL(authURL)
	}

	openerErrCh := make(chan error, 1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		if openErr := m.browserOpener(flowCtx, authURL); openErr != nil {
			select {
			case openerErrCh <- openErr:
			default:
			}
		}
	}()

	var authCode string
	select {
	case res := <-resultCh:
		shutdownServer()
		if res.err != nil {
			return AccountInfo{}, res.err
		}
		authCode = res.code
	case opErr := <-openerErrCh:
		shutdownServer()
		if flow.canceled.Load() || errors.Is(ctx.Err(), context.Canceled) {
			return AccountInfo{}, ErrFlowCanceled
		}
		if errors.Is(flowCtx.Err(), context.DeadlineExceeded) {
			return AccountInfo{}, ErrFlowTimedOut
		}
		return AccountInfo{}, fmt.Errorf("open browser: %s", scrubSecrets(opErr.Error(), creds.ClientSecret, verifier, state))
	case srvErr := <-serverErrCh:
		shutdownServer()
		if flow.canceled.Load() || errors.Is(ctx.Err(), context.Canceled) {
			return AccountInfo{}, ErrFlowCanceled
		}
		if errors.Is(flowCtx.Err(), context.DeadlineExceeded) {
			return AccountInfo{}, ErrFlowTimedOut
		}
		return AccountInfo{}, fmt.Errorf("oauth loopback server: %s", scrubSecrets(srvErr.Error(), creds.ClientSecret, verifier, state))
	case <-flowCtx.Done():
		shutdownServer()
		if flow.canceled.Load() || errors.Is(ctx.Err(), context.Canceled) {
			return AccountInfo{}, ErrFlowCanceled
		}
		if errors.Is(flowCtx.Err(), context.DeadlineExceeded) {
			return AccountInfo{}, ErrFlowTimedOut
		}
		return AccountInfo{}, ErrFlowCanceled
	}

	exchangeCtx := flowCtx
	if m.httpClient != nil {
		exchangeCtx = context.WithValue(exchangeCtx, oauth2.HTTPClient, m.httpClient)
	}

	oauthTok, err := oauthCfg.Exchange(exchangeCtx, authCode, oauth2.VerifierOption(verifier))
	if err != nil {
		if flow.canceled.Load() || errors.Is(ctx.Err(), context.Canceled) {
			return AccountInfo{}, ErrFlowCanceled
		}
		if errors.Is(flowCtx.Err(), context.DeadlineExceeded) {
			return AccountInfo{}, ErrFlowTimedOut
		}
		if IsInvalidGrant(err) {
			return AccountInfo{}, fmt.Errorf("%w: authorization exchange rejected (invalid_grant)", ErrAuthRequired)
		}
		return AccountInfo{}, fmt.Errorf("exchange authorization code: %s", scrubSecrets(err.Error(), creds.ClientSecret, authCode, verifier, state))
	}

	ts := oauthCfg.TokenSource(exchangeCtx, oauthTok)
	acct, err := m.accountResolver(flowCtx, ts)
	if err != nil {
		if flow.canceled.Load() || errors.Is(ctx.Err(), context.Canceled) {
			return AccountInfo{}, ErrFlowCanceled
		}
		if errors.Is(flowCtx.Err(), context.DeadlineExceeded) {
			return AccountInfo{}, ErrFlowTimedOut
		}
		return AccountInfo{}, fmt.Errorf(
			"resolve google account: %s",
			scrubSecrets(err.Error(), creds.ClientSecret, oauthTok.AccessToken, oauthTok.RefreshToken, authCode, verifier),
		)
	}
	if err := config.ValidateAccountID(acct.AccountID); err != nil {
		return AccountInfo{}, fmt.Errorf("invalid resolved account id: %w", err)
	}

	if flow.canceled.Load() || errors.Is(ctx.Err(), context.Canceled) {
		return AccountInfo{}, ErrFlowCanceled
	}
	if errors.Is(flowCtx.Err(), context.DeadlineExceeded) {
		return AccountInfo{}, ErrFlowTimedOut
	}

	if err := m.persistSignInResult(creds, saveCreds, oauthTok, acct); err != nil {
		return AccountInfo{}, err
	}

	m.logger.Info("oauth sign-in completed", "account_id", acct.AccountID, "account_email", acct.Email)
	return acct, nil
}

func (m *FlowManager) persistSignInResult(
	creds config.Credentials,
	saveCreds bool,
	oauthTok *oauth2.Token,
	acct AccountInfo,
) error {
	cfg, err := m.cfgMgr.LoadConfig()
	if err != nil {
		return fmt.Errorf("load config after sign-in: %w", err)
	}

	snap, err := m.cfgMgr.SnapshotAuthFiles()
	if err != nil {
		return fmt.Errorf(
			"snapshot prior auth files: %s",
			scrubSecrets(err.Error(), creds.ClientSecret, oauthTok.AccessToken, oauthTok.RefreshToken),
		)
	}

	var credTouched, tokTouched, cfgTouched bool
	rollback := func(cause error) error {
		var rbErrs []error
		if cfgTouched {
			if cfgRbErr := m.cfgMgr.RestoreConfig(snap); cfgRbErr != nil {
				rbErrs = append(rbErrs, cfgRbErr)
			}
		}
		if authRbErr := m.cfgMgr.RestoreAuthFiles(snap, credTouched, tokTouched); authRbErr != nil {
			rbErrs = append(rbErrs, authRbErr)
		}
		if len(rbErrs) > 0 {
			return fmt.Errorf(
				"%w (rollback failed: %s)",
				cause,
				scrubSecrets(errors.Join(rbErrs...).Error(), creds.ClientSecret, oauthTok.AccessToken, oauthTok.RefreshToken),
			)
		}
		return cause
	}

	if saveCreds {
		credTouched = true
		if err := m.cfgMgr.SaveCredentials(creds); err != nil {
			return rollback(fmt.Errorf("save oauth credentials: %s", scrubSecrets(err.Error(), creds.ClientSecret)))
		}
		if m.afterSaveCredentialsHookForTest != nil {
			if err := m.afterSaveCredentialsHookForTest(); err != nil {
				return rollback(fmt.Errorf("save oauth credentials: %w", err))
			}
		}
	}

	tokTouched = true
	if err := m.cfgMgr.SaveToken(config.Token{
		AccessToken:  oauthTok.AccessToken,
		TokenType:    oauthTok.TokenType,
		RefreshToken: oauthTok.RefreshToken,
		Expiry:       oauthTok.Expiry,
		AccountID:    acct.AccountID,
		AccountEmail: acct.Email,
	}); err != nil {
		return rollback(fmt.Errorf(
			"save oauth token: %s",
			scrubSecrets(err.Error(), creds.ClientSecret, oauthTok.AccessToken, oauthTok.RefreshToken),
		))
	}
	if m.afterSaveTokenHookForTest != nil {
		if err := m.afterSaveTokenHookForTest(); err != nil {
			return rollback(fmt.Errorf("save oauth token: %w", err))
		}
	}

	cfg.AccountID = acct.AccountID
	cfg.AccountEmail = acct.Email
	cfgTouched = true
	if m.beforeSaveConfigHookForTest != nil {
		if err := m.beforeSaveConfigHookForTest(); err != nil {
			return rollback(fmt.Errorf("save config after sign-in: %w", err))
		}
	}
	if err := m.cfgMgr.SaveConfig(cfg); err != nil {
		return rollback(fmt.Errorf("save config after sign-in: %w", err))
	}
	if m.afterSaveConfigHookForTest != nil {
		if err := m.afterSaveConfigHookForTest(); err != nil {
			return rollback(fmt.Errorf("save config after sign-in: %w", err))
		}
	}

	return nil
}

// Cancel stops the active OAuth sign-in flow (if any) and closes its loopback listener.
func (m *FlowManager) Cancel() error {
	m.mu.Lock()
	if !m.active || m.activeFlow == nil {
		m.mu.Unlock()
		return nil
	}
	flow := m.activeFlow
	flow.canceled.Store(true)
	cancel := flow.cancel
	ln := flow.listener
	m.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if ln != nil {
		_ = ln.Close()
	}
	return nil
}

// Revoke performs a best-effort remote revocation against the configured RevokeURL.
func (m *FlowManager) Revoke(ctx context.Context, token string) error {
	return RevokeToken(ctx, m.httpClient, m.revokeURL, token)
}

func generateRandomState() (string, error) {
	var raw [stateBytes]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("generate oauth state: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(raw[:]), nil
}

func validateCallbackState(expected, got string) error {
	if expected == "" || got == "" {
		return ErrStateMismatch
	}
	if subtle.ConstantTimeCompare([]byte(got), []byte(expected)) != 1 {
		return ErrStateMismatch
	}
	return nil
}

func mapCallbackError(oauthErr string) error {
	if oauthErr == "access_denied" {
		return ErrAccessDenied
	}
	var clean strings.Builder
	for i := 0; i < len(oauthErr) && clean.Len() < 64; i++ {
		c := oauthErr[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-' || c == '.' {
			clean.WriteByte(c)
		}
	}
	if clean.Len() == 0 {
		return errors.New("oauth authorization failed")
	}
	return fmt.Errorf("oauth authorization error: %s", clean.String())
}

const (
	callbackSuccessHTML = "<!doctype html><html><head><meta charset=\"utf-8\"><title>OmaGDrive</title></head><body><h1>Authorization complete</h1><p>You may close this tab and return to OmaGDrive.</p></body></html>\n"
	callbackErrorHTML   = "<!doctype html><html><head><meta charset=\"utf-8\"><title>OmaGDrive</title></head><body><h1>Authorization failed</h1><p>Authorization did not succeed. You may close this tab and return to OmaGDrive.</p></body></html>\n"
)

func writeStaticHTML(w http.ResponseWriter, status int, html string) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, html)
	if fl, ok := w.(http.Flusher); ok {
		fl.Flush()
	}
}

func validateHTTPSURL(raw string) (*url.URL, error) {
	u, err := parseStrictURL(raw)
	if err != nil {
		return nil, err
	}
	if u.Scheme != "https" {
		return nil, fmt.Errorf("unsupported URL scheme %q: must be https", u.Scheme)
	}
	return u, nil
}

func validateEndpointURL(raw string) (*url.URL, error) {
	u, err := parseStrictURL(raw)
	if err != nil {
		return nil, err
	}
	if u.Scheme == "https" {
		return u, nil
	}
	if u.Scheme == "http" && isLoopbackHost(u.Hostname()) {
		return u, nil
	}
	return nil, fmt.Errorf("unsupported endpoint URL scheme %q", u.Scheme)
}

func parseStrictURL(raw string) (*url.URL, error) {
	if raw == "" {
		return nil, errors.New("URL must not be empty")
	}
	for _, r := range raw {
		if r <= 0x20 || r == 0x7f || unicode.IsSpace(r) || unicode.IsControl(r) {
			return nil, errors.New("URL contains whitespace or control characters")
		}
	}
	u, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("parse URL: %w", err)
	}
	if u.Host == "" || u.Hostname() == "" {
		return nil, errors.New("URL host must not be empty")
	}
	if u.User != nil {
		return nil, errors.New("URL userinfo is not permitted")
	}
	return u, nil
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func scrubSecrets(msg string, secrets ...string) string {
	out := msg
	for _, s := range secrets {
		if s != "" {
			out = strings.ReplaceAll(out, s, config.RedactedValue)
		}
	}
	return config.RedactString(out)
}

func defaultAuthHTTPClient() *http.Client {
	dialer := &net.Dialer{
		Timeout:   5 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	return &http.Client{
		Timeout: 30 * time.Second,
		Transport: &http.Transport{
			Proxy:                 http.ProxyFromEnvironment,
			DialContext:           dialer.DialContext,
			ForceAttemptHTTP2:     true,
			MaxIdleConns:          8,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   5 * time.Second,
			ResponseHeaderTimeout: 15 * time.Second,
			ExpectContinueTimeout: 1 * time.Second,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}
