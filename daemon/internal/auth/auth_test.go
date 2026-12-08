package auth

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"golang.org/x/oauth2"

	"github.com/devmarkpro/omagrive/daemon/internal/config"
)

func newTestConfigManager(t *testing.T) (*config.Manager, config.Paths) {
	t.Helper()
	base := t.TempDir()
	paths := config.Paths{
		ConfigDir:  filepath.Join(base, "config"),
		StateDir:   filepath.Join(base, "state"),
		DataDir:    filepath.Join(base, "data"),
		RuntimeDir: filepath.Join(base, "runtime"),
		MountDir:   filepath.Join(base, "mount"),
	}
	return config.NewManager(paths), paths
}

func TestINV_SEC_03_LoopbackBindHostAndPKCE(t *testing.T) {
	oldMask := syscall.Umask(0)
	defer syscall.Umask(oldMask)

	mgr, paths := newTestConfigManager(t)
	creds := config.Credentials{
		ClientID:     "synthetic-desktop-client-id.apps.googleusercontent.com",
		ClientSecret: "GOCSPX-synthetic-desktop-secret",
	}
	if err := mgr.SaveCredentials(creds); err != nil {
		t.Fatalf("SaveCredentials: %v", err)
	}

	const (
		authCode     = "4/0A-synthetic-auth-code-pkce"
		accessToken  = "ya29.synthetic-access-token-pkce"
		refreshToken = "1//synthetic-refresh-token-pkce"
		accountID    = "perm-acct-1001"
		accountEmail = "mark@example.com"
	)

	var (
		mu                sync.Mutex
		capturedChallenge string
		capturedVerifier  string
		capturedRedirect  string
		capturedClientID  string
		capturedSecret    string
	)

	tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/token" {
			http.NotFound(w, r)
			return
		}
		if err := r.ParseForm(); err != nil {
			http.Error(w, "bad form", http.StatusBadRequest)
			return
		}
		cid, csec, ok := r.BasicAuth()
		if !ok {
			cid = r.Form.Get("client_id")
			csec = r.Form.Get("client_secret")
		}
		mu.Lock()
		capturedVerifier = r.Form.Get("code_verifier")
		capturedRedirect = r.Form.Get("redirect_uri")
		capturedClientID = cid
		capturedSecret = csec
		gotCode := r.Form.Get("code")
		mu.Unlock()

		if gotCode != authCode {
			http.Error(w, "unexpected code", http.StatusBadRequest)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token":  accessToken,
			"token_type":    "Bearer",
			"refresh_token": refreshToken,
			"expires_in":    3600,
		})
	}))
	defer tokenSrv.Close()

	var logBuf bytes.Buffer
	logger := config.NewTextLogger(&logBuf, slog.LevelDebug)

	var seenAuthURL string
	fm, err := NewFlowManager(FlowOptions{
		ConfigManager: mgr,
		Endpoint: oauth2.Endpoint{
			AuthURL:  "https://accounts.google.com/o/oauth2/v2/auth",
			TokenURL: tokenSrv.URL + "/token",
		},
		HTTPClient: tokenSrv.Client(),
		Logger:     logger,
		BrowserOpener: func(ctx context.Context, rawAuthURL string) error {
			seenAuthURL = rawAuthURL
			parsed, parseErr := url.Parse(rawAuthURL)
			if parseErr != nil {
				return parseErr
			}
			q := parsed.Query()
			if q.Get("access_type") != "offline" {
				t.Errorf("access_type = %q, want offline", q.Get("access_type"))
			}
			if q.Get("prompt") != "consent" {
				t.Errorf("prompt = %q, want consent", q.Get("prompt"))
			}
			if q.Get("code_challenge_method") != "S256" {
				t.Errorf("code_challenge_method = %q, want S256", q.Get("code_challenge_method"))
			}
			if !strings.Contains(q.Get("scope"), ScopeDrive) {
				t.Errorf("scope = %q, missing %q", q.Get("scope"), ScopeDrive)
			}

			redir, redirErr := url.Parse(q.Get("redirect_uri"))
			if redirErr != nil {
				return redirErr
			}
			host, port, splitErr := net.SplitHostPort(redir.Host)
			if splitErr != nil {
				return splitErr
			}
			if host != "127.0.0.1" || port == "" || port == "0" {
				t.Errorf("redirect_uri host:port = %q:%q, want 127.0.0.1:<ephemeral>", host, port)
			}
			if redir.Path != "/oauth2/callback" {
				t.Errorf("redirect_uri path = %q, want /oauth2/callback", redir.Path)
			}

			mu.Lock()
			capturedChallenge = q.Get("code_challenge")
			mu.Unlock()

			cb := *redir
			cbq := cb.Query()
			cbq.Set("state", q.Get("state"))
			cbq.Set("code", authCode)
			cb.RawQuery = cbq.Encode()

			req, reqErr := http.NewRequestWithContext(ctx, http.MethodGet, cb.String(), nil)
			if reqErr != nil {
				return reqErr
			}
			resp, respErr := (&http.Client{Timeout: 5 * time.Second}).Do(req)
			if respErr != nil {
				return respErr
			}
			defer func() { _ = resp.Body.Close() }()
			body, _ := io.ReadAll(resp.Body)
			if resp.StatusCode != http.StatusOK {
				t.Errorf("callback status = %d, want 200; body=%q", resp.StatusCode, string(body))
			}
			if !strings.Contains(string(body), "Authorization complete") {
				t.Errorf("unexpected callback HTML: %q", string(body))
			}
			return nil
		},
		AccountResolver: func(ctx context.Context, ts oauth2.TokenSource) (AccountInfo, error) {
			tok, tokErr := ts.Token()
			if tokErr != nil {
				return AccountInfo{}, tokErr
			}
			if tok.AccessToken != accessToken {
				return AccountInfo{}, errors.New("unexpected token passed to AccountResolver")
			}
			return AccountInfo{AccountID: accountID, Email: accountEmail}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewFlowManager: %v", err)
	}

	acct, err := fm.Start(context.Background())
	if err != nil {
		t.Fatalf("FlowManager.Start: %v", err)
	}
	if acct.AccountID != accountID || acct.Email != accountEmail {
		t.Fatalf("AccountInfo = %+v, want {%s %s}", acct, accountID, accountEmail)
	}
	if seenAuthURL == "" {
		t.Fatal("BrowserOpener was not invoked")
	}

	mu.Lock()
	verifier := capturedVerifier
	challenge := capturedChallenge
	redir := capturedRedirect
	gotCID := capturedClientID
	gotCSec := capturedSecret
	mu.Unlock()

	if verifier == "" || challenge == "" {
		t.Fatalf("missing PKCE challenge (%q) or verifier (%q)", challenge, verifier)
	}
	sum := sha256.Sum256([]byte(verifier))
	wantChallenge := base64.RawURLEncoding.EncodeToString(sum[:])
	if challenge != wantChallenge {
		t.Fatalf("PKCE S256 mismatch: authURL challenge=%q, sha256(verifier)=%q", challenge, wantChallenge)
	}
	if gotCID != creds.ClientID || gotCSec != creds.ClientSecret {
		t.Fatalf("token endpoint received wrong client credentials")
	}
	if !strings.HasPrefix(redir, "http://127.0.0.1:") {
		t.Fatalf("token endpoint redirect_uri = %q", redir)
	}

	// INV-SEC-01: Verify token.json is 0600 in StateDir and config.json holds non-secret metadata only.
	tokInfo, err := os.Lstat(paths.TokenFilePath())
	if err != nil {
		t.Fatalf("Lstat token.json: %v", err)
	}
	if mode := tokInfo.Mode().Perm(); mode != 0o600 {
		t.Fatalf("token.json mode = %04o, want 0600", mode)
	}
	tok, err := mgr.LoadToken()
	if err != nil {
		t.Fatalf("LoadToken: %v", err)
	}
	if tok.AccessToken != accessToken || tok.RefreshToken != refreshToken || tok.AccountID != accountID || tok.AccountEmail != accountEmail {
		t.Fatalf("persisted token mismatch: access=%v refresh=%v acct=%s email=%s", tok.AccessToken == accessToken, tok.RefreshToken == refreshToken, tok.AccountID, tok.AccountEmail)
	}
	cfg, err := mgr.LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.AccountID != accountID || cfg.AccountEmail != accountEmail {
		t.Fatalf("config metadata mismatch: %+v", cfg)
	}
	rawCfg, err := os.ReadFile(paths.ConfigFilePath())
	if err != nil {
		t.Fatalf("ReadFile config.json: %v", err)
	}

	// INV-SEC-02: Neither config.json nor logs may contain secrets.
	for _, secret := range []string{creds.ClientSecret, accessToken, refreshToken, authCode, verifier} {
		if strings.Contains(string(rawCfg), secret) {
			t.Fatalf("config.json leaked secret %q", secret)
		}
		if strings.Contains(logBuf.String(), secret) {
			t.Fatalf("logs leaked secret %q:\n%s", secret, logBuf.String())
		}
	}
}

func TestINV_SEC_03_RejectsInvalidState(t *testing.T) {
	mgr, _ := newTestConfigManager(t)
	if err := mgr.SaveCredentials(config.Credentials{
		ClientID:     "cid",
		ClientSecret: "csec",
	}); err != nil {
		t.Fatalf("SaveCredentials: %v", err)
	}

	tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token":  "ya29.valid-after-bad-state",
			"token_type":    "Bearer",
			"refresh_token": "1//valid-after-bad-state",
			"expires_in":    3600,
		})
	}))
	defer tokenSrv.Close()

	fm, err := NewFlowManager(FlowOptions{
		ConfigManager: mgr,
		Endpoint: oauth2.Endpoint{
			AuthURL:  "https://accounts.google.com/o/oauth2/v2/auth",
			TokenURL: tokenSrv.URL + "/token",
		},
		HTTPClient: tokenSrv.Client(),
		BrowserOpener: func(ctx context.Context, rawAuthURL string) error {
			parsed, _ := url.Parse(rawAuthURL)
			q := parsed.Query()
			redir, _ := url.Parse(q.Get("redirect_uri"))
			client := &http.Client{Timeout: 5 * time.Second}

			// 1. Missing state -> 400 (flow stays alive).
			uNoState := *redir
			uNoState.RawQuery = "code=evil-code"
			resp1, err1 := client.Get(uNoState.String())
			if err1 != nil {
				return err1
			}
			_ = resp1.Body.Close()
			if resp1.StatusCode != http.StatusBadRequest {
				t.Errorf("missing state status = %d, want 400", resp1.StatusCode)
			}

			// 2. Wrong state (even with error=access_denied CSRF) -> 400 (flow stays alive).
			uBadState := *redir
			uBadState.RawQuery = "state=wrong-state&error=access_denied"
			resp2, err2 := client.Get(uBadState.String())
			if err2 != nil {
				return err2
			}
			_ = resp2.Body.Close()
			if resp2.StatusCode != http.StatusBadRequest {
				t.Errorf("wrong state status = %d, want 400", resp2.StatusCode)
			}

			// 3. Wrong method (POST) -> 405 (flow stays alive).
			respPost, errPost := client.Post(redir.String()+"?state="+url.QueryEscape(q.Get("state"))+"&code=ok", "text/plain", nil)
			if errPost != nil {
				return errPost
			}
			_ = respPost.Body.Close()
			if respPost.StatusCode != http.StatusMethodNotAllowed {
				t.Errorf("POST callback status = %d, want 405", respPost.StatusCode)
			}

			// 4. Unknown path -> 404 (flow stays alive).
			u404 := *redir
			u404.Path = "/favicon.ico"
			resp404, err404 := client.Get(u404.String())
			if err404 != nil {
				return err404
			}
			_ = resp404.Body.Close()
			if resp404.StatusCode != http.StatusNotFound {
				t.Errorf("unknown path status = %d, want 404", resp404.StatusCode)
			}

			// 5. Legitimate callback with matching state succeeds.
			uGood := *redir
			gq := uGood.Query()
			gq.Set("state", q.Get("state"))
			gq.Set("code", "4/0A-legit-code")
			uGood.RawQuery = gq.Encode()
			respGood, errGood := client.Get(uGood.String())
			if errGood != nil {
				return errGood
			}
			_ = respGood.Body.Close()
			if respGood.StatusCode != http.StatusOK {
				t.Errorf("valid callback status = %d, want 200", respGood.StatusCode)
			}
			return nil
		},
		AccountResolver: func(context.Context, oauth2.TokenSource) (AccountInfo, error) {
			return AccountInfo{AccountID: "acct-state-ok", Email: "ok@example.com"}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewFlowManager: %v", err)
	}

	acct, err := fm.Start(context.Background())
	if err != nil {
		t.Fatalf("Start after invalid-state probes failed: %v", err)
	}
	if acct.AccountID != "acct-state-ok" {
		t.Fatalf("AccountID = %q, want acct-state-ok", acct.AccountID)
	}
	if err := validateCallbackState("abc", "def"); !errors.Is(err, ErrStateMismatch) {
		t.Fatalf("validateCallbackState err = %v, want ErrStateMismatch", err)
	}
}

func TestINV_SEC_03_RejectsConcurrentFlow(t *testing.T) {
	mgr, _ := newTestConfigManager(t)
	if err := mgr.SaveCredentials(config.Credentials{
		ClientID:     "cid",
		ClientSecret: "csec",
	}); err != nil {
		t.Fatalf("SaveCredentials: %v", err)
	}

	started := make(chan struct{})
	fm, err := NewFlowManager(FlowOptions{
		ConfigManager: mgr,
		Timeout:       5 * time.Second,
		BrowserOpener: func(ctx context.Context, _ string) error {
			close(started)
			<-ctx.Done()
			return nil
		},
		AccountResolver: func(context.Context, oauth2.TokenSource) (AccountInfo, error) {
			return AccountInfo{AccountID: "unused", Email: "unused@example.com"}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewFlowManager: %v", err)
	}

	errCh := make(chan error, 1)
	go func() {
		_, startErr := fm.Start(context.Background())
		errCh <- startErr
	}()

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for first flow to start")
	}

	if _, concErr := fm.Start(context.Background()); !errors.Is(concErr, ErrFlowInProgress) {
		t.Fatalf("concurrent Start err = %v, want ErrFlowInProgress", concErr)
	}

	if err := fm.Cancel(); err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	select {
	case firstErr := <-errCh:
		if !errors.Is(firstErr, ErrFlowCanceled) {
			t.Fatalf("first flow err after Cancel = %v, want ErrFlowCanceled", firstErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for canceled flow to exit")
	}
}

func TestINV_SEC_03_TimeoutAndCancel(t *testing.T) {
	t.Run("timeout", func(t *testing.T) {
		mgr, _ := newTestConfigManager(t)
		if err := mgr.SaveCredentials(config.Credentials{ClientID: "cid", ClientSecret: "csec"}); err != nil {
			t.Fatalf("SaveCredentials: %v", err)
		}

		fm, err := NewFlowManager(FlowOptions{
			ConfigManager: mgr,
			Timeout:       40 * time.Millisecond,
			BrowserOpener: func(ctx context.Context, _ string) error {
				<-ctx.Done()
				return ctx.Err()
			},
			AccountResolver: func(context.Context, oauth2.TokenSource) (AccountInfo, error) {
				return AccountInfo{}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewFlowManager: %v", err)
		}
		if _, err := fm.Start(context.Background()); !errors.Is(err, ErrFlowTimedOut) {
			t.Fatalf("timeout Start err = %v, want ErrFlowTimedOut", err)
		}
	})

	t.Run("caller_cancel", func(t *testing.T) {
		mgr, _ := newTestConfigManager(t)
		if err := mgr.SaveCredentials(config.Credentials{ClientID: "cid", ClientSecret: "csec"}); err != nil {
			t.Fatalf("SaveCredentials: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		fm, err := NewFlowManager(FlowOptions{
			ConfigManager: mgr,
			Timeout:       5 * time.Second,
			BrowserOpener: func(flowCtx context.Context, _ string) error {
				cancel()
				<-flowCtx.Done()
				return nil
			},
			AccountResolver: func(context.Context, oauth2.TokenSource) (AccountInfo, error) {
				return AccountInfo{}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewFlowManager: %v", err)
		}
		if _, err := fm.Start(ctx); !errors.Is(err, ErrFlowCanceled) {
			t.Fatalf("canceled Start err = %v, want ErrFlowCanceled", err)
		}
	})

	t.Run("access_denied", func(t *testing.T) {
		mgr, _ := newTestConfigManager(t)
		if err := mgr.SaveCredentials(config.Credentials{ClientID: "cid", ClientSecret: "csec"}); err != nil {
			t.Fatalf("SaveCredentials: %v", err)
		}

		fm, err := NewFlowManager(FlowOptions{
			ConfigManager: mgr,
			BrowserOpener: func(ctx context.Context, rawAuthURL string) error {
				parsed, _ := url.Parse(rawAuthURL)
				q := parsed.Query()
				cb, _ := url.Parse(q.Get("redirect_uri"))
				cbq := cb.Query()
				cbq.Set("state", q.Get("state"))
				cbq.Set("error", "access_denied")
				cb.RawQuery = cbq.Encode()
				resp, reqErr := (&http.Client{Timeout: 5 * time.Second}).Get(cb.String())
				if reqErr != nil {
					return reqErr
				}
				_ = resp.Body.Close()
				if resp.StatusCode != http.StatusBadRequest {
					t.Errorf("access_denied callback status = %d, want 400", resp.StatusCode)
				}
				return nil
			},
			AccountResolver: func(context.Context, oauth2.TokenSource) (AccountInfo, error) {
				return AccountInfo{}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewFlowManager: %v", err)
		}
		if _, err := fm.Start(context.Background()); !errors.Is(err, ErrAccessDenied) {
			t.Fatalf("access_denied Start err = %v, want ErrAccessDenied", err)
		}
	})

	t.Run("open_browser_validation", func(t *testing.T) {
		for _, bad := range []string{
			"",
			"http://accounts.google.com/auth",
			"file:///etc/passwd",
			"javascript:alert(1)",
			"https:///no-host",
			"https://user:pass@accounts.google.com/auth",
			"https://accounts.google.com/auth?a=1\n--bad",
			"https://accounts.google.com/auth with spaces",
		} {
			if err := OpenBrowser(context.Background(), bad); err == nil {
				t.Fatalf("OpenBrowser(%q) unexpectedly succeeded", bad)
			}
		}

		binDir := t.TempDir()
		outFile := filepath.Join(binDir, "opened-url.txt")
		xdgScript := filepath.Join(binDir, "xdg-open")
		scriptBody := "#!/bin/sh\nprintf '%s' \"$1\" > '" + outFile + "'\n"
		if err := os.WriteFile(xdgScript, []byte(scriptBody), 0o755); err != nil {
			t.Fatalf("write fake xdg-open: %v", err)
		}
		t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))

		wantURL := "https://accounts.google.com/o/oauth2/v2/auth?client_id=abc&state=xyz"
		if err := OpenBrowser(context.Background(), wantURL); err != nil {
			t.Fatalf("OpenBrowser valid URL: %v", err)
		}
		got, err := os.ReadFile(outFile)
		if err != nil {
			t.Fatalf("read fake xdg-open output: %v", err)
		}
		if string(got) != wantURL {
			t.Fatalf("xdg-open received %q, want %q", string(got), wantURL)
		}
	})
}

func TestPersistentTokenSource_AutoRefreshAndInvalidGrant(t *testing.T) {
	oldMask := syscall.Umask(0)
	defer syscall.Umask(oldMask)

	mgr, paths := newTestConfigManager(t)
	creds := config.Credentials{
		ClientID:     "cid-refresh",
		ClientSecret: "GOCSPX-synthetic-refresh-secret",
	}
	if err := mgr.SaveCredentials(creds); err != nil {
		t.Fatalf("SaveCredentials: %v", err)
	}

	const (
		oldAccess   = "ya29.synthetic-expired-access"
		newAccess   = "ya29.synthetic-refreshed-access"
		origRefresh = "1//synthetic-preserved-refresh"
	)
	if err := mgr.SaveToken(config.Token{
		AccessToken:  oldAccess,
		TokenType:    "Bearer",
		RefreshToken: origRefresh,
		Expiry:       time.Now().Add(-10 * time.Minute),
		AccountID:    "acct-refresh-1",
		AccountEmail: "refresh@example.com",
	}); err != nil {
		t.Fatalf("SaveToken: %v", err)
	}

	var mode atomic.Int32 // 0 = succeed without refresh_token, 1 = invalid_grant
	tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			http.Error(w, "bad form", http.StatusBadRequest)
			return
		}
		if mode.Load() == 1 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			// Include sensitive-looking fields in server error payload to assert zero leaks.
			_ = json.NewEncoder(w).Encode(map[string]any{
				"error":             "invalid_grant",
				"error_description": "Token has been expired or revoked; refresh_token=1//synthetic-preserved-refresh client_secret=GOCSPX-synthetic-refresh-secret",
			})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		// Omit refresh_token on refresh (just like Google OAuth2 refresh responses).
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": newAccess,
			"token_type":   "Bearer",
			"expires_in":   3600,
		})
	}))
	defer tokenSrv.Close()

	var logBuf bytes.Buffer
	logger := config.NewTextLogger(&logBuf, slog.LevelDebug)

	var hookCalls atomic.Int32
	var hookErr error
	pts, err := NewPersistentTokenSource(TokenSourceOptions{
		ConfigManager: mgr,
		Endpoint: oauth2.Endpoint{
			AuthURL:  "https://accounts.google.com/o/oauth2/v2/auth",
			TokenURL: tokenSrv.URL + "/token",
		},
		HTTPClient: tokenSrv.Client(),
		Logger:     logger,
		OnAuthError: func(e error) {
			hookCalls.Add(1)
			hookErr = e
		},
	})
	if err != nil {
		t.Fatalf("NewPersistentTokenSource: %v", err)
	}

	tok, err := pts.Token()
	if err != nil {
		t.Fatalf("PersistentTokenSource.Token refresh: %v", err)
	}
	if tok.AccessToken != newAccess {
		t.Fatalf("AccessToken = %q, want %q", tok.AccessToken, newAccess)
	}
	if tok.RefreshToken != origRefresh {
		t.Fatalf("RefreshToken = %q, want preserved %q", tok.RefreshToken, origRefresh)
	}

	// Verify 0600 atomic save preserved RefreshToken, AccountID, and AccountEmail.
	info, err := os.Lstat(paths.TokenFilePath())
	if err != nil {
		t.Fatalf("Lstat token.json: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("token.json mode = %04o, want 0600", info.Mode().Perm())
	}
	saved, err := mgr.LoadToken()
	if err != nil {
		t.Fatalf("LoadToken: %v", err)
	}
	if saved.AccessToken != newAccess || saved.RefreshToken != origRefresh || saved.AccountID != "acct-refresh-1" || saved.AccountEmail != "refresh@example.com" {
		t.Fatalf("saved token mismatch: access=%v refresh=%v acct=%s email=%s",
			saved.AccessToken == newAccess, saved.RefreshToken == origRefresh, saved.AccountID, saved.AccountEmail)
	}

	// Expire saved token again and simulate Google returning invalid_grant.
	saved.Expiry = time.Now().Add(-10 * time.Minute)
	if err := mgr.SaveToken(saved); err != nil {
		t.Fatalf("SaveToken expired: %v", err)
	}
	mode.Store(1)

	_, err = pts.TokenWithContext(context.Background())
	if !errors.Is(err, ErrAuthRequired) {
		t.Fatalf("invalid_grant err = %v, want ErrAuthRequired", err)
	}
	if hookCalls.Load() != 1 || !errors.Is(hookErr, ErrAuthRequired) {
		t.Fatalf("OnAuthError calls=%d err=%v, want 1 ErrAuthRequired", hookCalls.Load(), hookErr)
	}

	for _, secret := range []string{creds.ClientSecret, oldAccess, newAccess, origRefresh} {
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("returned error leaked secret %q: %v", secret, err)
		}
		if strings.Contains(logBuf.String(), secret) {
			t.Fatalf("logs leaked secret %q:\n%s", secret, logBuf.String())
		}
	}
}

func TestRevokeToken_BestEffort(t *testing.T) {
	const secretToken = "1//synthetic-revoke-secret-token"

	var gotContentType string
	var gotToken string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		gotContentType = r.Header.Get("Content-Type")
		_ = r.ParseForm()
		gotToken = r.Form.Get("token")
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	if err := RevokeToken(context.Background(), srv.Client(), srv.URL, secretToken); err != nil {
		t.Fatalf("RevokeToken valid: %v", err)
	}
	if !strings.HasPrefix(gotContentType, "application/x-www-form-urlencoded") {
		t.Fatalf("Content-Type = %q", gotContentType)
	}
	if gotToken != secretToken {
		t.Fatalf("revoked token form value mismatch")
	}

	// Empty token must be rejected.
	if err := RevokeToken(context.Background(), srv.Client(), srv.URL, "   "); err == nil {
		t.Fatal("RevokeToken allowed empty token")
	}

	// Server error echoing token must NOT leak token or echo body in returned error.
	errSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, "invalid_token: "+secretToken)
	}))
	defer errSrv.Close()

	err := RevokeToken(context.Background(), errSrv.Client(), errSrv.URL, secretToken)
	if err == nil {
		t.Fatal("expected error from HTTP 400 revoke server")
	}
	if strings.Contains(err.Error(), secretToken) || strings.Contains(err.Error(), "invalid_token") {
		t.Fatalf("RevokeToken error leaked token or response body: %v", err)
	}

	// Closed/offline endpoint returns error cleanly without leaking token.
	closedURL := errSrv.URL
	errSrv.Close()
	offlineErr := RevokeToken(context.Background(), errSrv.Client(), closedURL, secretToken)
	if offlineErr == nil {
		t.Fatal("expected error from closed revoke server")
	}
	if strings.Contains(offlineErr.Error(), secretToken) {
		t.Fatalf("offline RevokeToken error leaked token: %v", offlineErr)
	}

	// Redirecting revoke server (307) must NOT follow redirect or replay token.
	var redirectTargetHit atomic.Int32
	targetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		redirectTargetHit.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer targetSrv.Close()
	redirSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, targetSrv.URL+"/steal", http.StatusTemporaryRedirect)
	}))
	defer redirSrv.Close()
	if err := RevokeToken(context.Background(), redirSrv.Client(), redirSrv.URL, secretToken); err == nil {
		t.Fatal("expected error when revoke endpoint returned 307 redirect")
	}
	if redirectTargetHit.Load() != 0 {
		t.Fatalf("RevokeToken followed redirect %d times, want 0", redirectTargetHit.Load())
	}

	// Verify FlowManager.Revoke delegates using configured RevokeURL and HTTPClient.
	mgr, _ := newTestConfigManager(t)
	fm, err := NewFlowManager(FlowOptions{
		ConfigManager: mgr,
		RevokeURL:     srv.URL,
		HTTPClient:    srv.Client(),
		AccountResolver: func(context.Context, oauth2.TokenSource) (AccountInfo, error) {
			return AccountInfo{}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewFlowManager for Revoke: %v", err)
	}
	gotToken = ""
	if err := fm.Revoke(context.Background(), secretToken); err != nil {
		t.Fatalf("FlowManager.Revoke: %v", err)
	}
	if gotToken != secretToken {
		t.Fatalf("FlowManager.Revoke sent unexpected token")
	}
}

func TestIsInvalidGrant_NegativeNonOAuthError(t *testing.T) {
	if IsInvalidGrant(errors.New("proxy said invalid_grant")) {
		t.Fatal("IsInvalidGrant must return false for plain non-OAuth error text")
	}
	if !IsInvalidGrant(ErrAuthRequired) {
		t.Fatal("IsInvalidGrant must return true for ErrAuthRequired")
	}
	if !IsInvalidGrant(&oauth2.RetrieveError{ErrorCode: "invalid_grant"}) {
		t.Fatal("IsInvalidGrant must return true for RetrieveError with invalid_grant ErrorCode")
	}
	if !IsInvalidGrant(&oauth2.RetrieveError{Body: []byte(`{"error":"invalid_grant"}`)}) {
		t.Fatal("IsInvalidGrant must return true for RetrieveError with JSON invalid_grant body")
	}
}
