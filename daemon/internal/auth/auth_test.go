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

func newTestConfigManagerWithCreds(t *testing.T, creds config.Credentials) (*config.Manager, config.Paths) {
	t.Helper()
	mgr, paths := newTestConfigManager(t)
	if err := mgr.SaveCredentials(creds); err != nil {
		t.Fatalf("SaveCredentials: %v", err)
	}
	return mgr, paths
}

func withPermissiveUmask(t *testing.T) {
	t.Helper()
	oldMask := syscall.Umask(0)
	t.Cleanup(func() { syscall.Umask(oldMask) })
}

func mustNewFlowManager(t *testing.T, opts FlowOptions) *FlowManager {
	t.Helper()
	fm, err := NewFlowManager(opts)
	if err != nil {
		t.Fatalf("NewFlowManager: %v", err)
	}
	return fm
}

func newStaticTokenServer(t *testing.T, accessToken, refreshToken string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token":  accessToken,
			"token_type":    "Bearer",
			"refresh_token": refreshToken,
			"expires_in":    3600,
		})
	}))
	t.Cleanup(srv.Close)
	return srv
}

func completeOAuthCallback(ctx context.Context, rawAuthURL, code string) error {
	parsed, err := url.Parse(rawAuthURL)
	if err != nil {
		return err
	}
	q := parsed.Query()
	redir, err := url.Parse(q.Get("redirect_uri"))
	if err != nil {
		return err
	}
	cbq := redir.Query()
	cbq.Set("state", q.Get("state"))
	cbq.Set("code", code)
	redir.RawQuery = cbq.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, redir.String(), nil)
	if err != nil {
		return err
	}
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	return nil
}

func newMockCallbackFlowManager(
	t *testing.T,
	mgr *config.Manager,
	creds *config.Credentials,
	tokenSrv *httptest.Server,
	authCode string,
	acct AccountInfo,
) *FlowManager {
	t.Helper()
	return mustNewFlowManager(t, FlowOptions{
		ConfigManager: mgr,
		Credentials:   creds,
		Endpoint: oauth2.Endpoint{
			AuthURL:  "https://accounts.google.com/o/oauth2/v2/auth",
			TokenURL: tokenSrv.URL + "/token",
		},
		HTTPClient: tokenSrv.Client(),
		BrowserOpener: func(ctx context.Context, rawAuthURL string) error {
			return completeOAuthCallback(ctx, rawAuthURL, authCode)
		},
		AccountResolver: func(context.Context, oauth2.TokenSource) (AccountInfo, error) {
			return acct, nil
		},
	})
}

func waitSignal(t *testing.T, ch <-chan struct{}, msg string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatal(msg)
	}
}

func TestINV_SEC_03_LoopbackBindHostAndPKCE(t *testing.T) {
	withPermissiveUmask(t)

	const (
		clientID     = "synthetic-desktop-client-id.apps.googleusercontent.com"
		clientSecret = "GOCSPX-synthetic-desktop-secret"
		authCode     = "4/0A-synthetic-auth-code-pkce"
		accessToken  = "ya29.synthetic-access-token-pkce"
		refreshToken = "1//synthetic-refresh-token-pkce"
		accountID    = "perm-acct-1001"
		accountEmail = "mark@example.com"
	)
	creds := config.Credentials{ClientID: clientID, ClientSecret: clientSecret}
	mgr, paths := newTestConfigManagerWithCreds(t, creds)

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
	mgr, _ := newTestConfigManagerWithCreds(t, config.Credentials{
		ClientID:     "cid",
		ClientSecret: "csec",
	})
	tokenSrv := newStaticTokenServer(t, "ya29.valid-after-bad-state", "1//valid-after-bad-state")

	fm := mustNewFlowManager(t, FlowOptions{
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

			sendProbe := func(method, targetURL, label string, wantStatus int) error {
				req, reqErr := http.NewRequestWithContext(ctx, method, targetURL, nil)
				if reqErr != nil {
					return reqErr
				}
				resp, respErr := client.Do(req)
				if respErr != nil {
					return respErr
				}
				_ = resp.Body.Close()
				if resp.StatusCode != wantStatus {
					t.Errorf("%s status = %d, want %d", label, resp.StatusCode, wantStatus)
				}
				return nil
			}

			// 1. Missing state -> 400; 2. Wrong state -> 400; 3. Wrong method (POST) -> 405; 4. Unknown path -> 404.
			uNoState := *redir
			uNoState.RawQuery = "code=evil-code"
			uBadState := *redir
			uBadState.RawQuery = "state=wrong-state&error=access_denied"
			u404 := *redir
			u404.Path = "/favicon.ico"
			uGood := *redir
			gq := uGood.Query()
			gq.Set("state", q.Get("state"))
			gq.Set("code", "4/0A-legit-code")
			uGood.RawQuery = gq.Encode()

			for _, probe := range []struct {
				method     string
				targetURL  string
				label      string
				wantStatus int
			}{
				{http.MethodGet, uNoState.String(), "missing state", http.StatusBadRequest},
				{http.MethodGet, uBadState.String(), "wrong state", http.StatusBadRequest},
				{http.MethodPost, redir.String() + "?state=" + url.QueryEscape(q.Get("state")) + "&code=ok", "POST callback", http.StatusMethodNotAllowed},
				{http.MethodGet, u404.String(), "unknown path", http.StatusNotFound},
				{http.MethodGet, uGood.String(), "valid callback", http.StatusOK},
			} {
				if pErr := sendProbe(probe.method, probe.targetURL, probe.label, probe.wantStatus); pErr != nil {
					return pErr
				}
			}
			return nil
		},
		AccountResolver: func(context.Context, oauth2.TokenSource) (AccountInfo, error) {
			return AccountInfo{AccountID: "acct-state-ok", Email: "ok@example.com"}, nil
		},
	})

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
	mgr, _ := newTestConfigManagerWithCreds(t, config.Credentials{ClientID: "cid", ClientSecret: "csec"})

	started := make(chan struct{})
	fm := mustNewFlowManager(t, FlowOptions{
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

	errCh := make(chan error, 1)
	go func() {
		_, startErr := fm.Start(context.Background())
		errCh <- startErr
	}()

	waitSignal(t, started, "timed out waiting for first flow to start")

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
	noopResolver := func(context.Context, oauth2.TokenSource) (AccountInfo, error) {
		return AccountInfo{}, nil
	}

	t.Run("timeout", func(t *testing.T) {
		mgr, _ := newTestConfigManagerWithCreds(t, config.Credentials{ClientID: "cid", ClientSecret: "csec"})
		fm := mustNewFlowManager(t, FlowOptions{
			ConfigManager:   mgr,
			Timeout:         40 * time.Millisecond,
			AccountResolver: noopResolver,
			BrowserOpener: func(ctx context.Context, _ string) error {
				<-ctx.Done()
				return ctx.Err()
			},
		})
		if _, err := fm.Start(context.Background()); !errors.Is(err, ErrFlowTimedOut) {
			t.Fatalf("timeout Start err = %v, want ErrFlowTimedOut", err)
		}
	})

	t.Run("caller_cancel", func(t *testing.T) {
		mgr, _ := newTestConfigManagerWithCreds(t, config.Credentials{ClientID: "cid", ClientSecret: "csec"})
		ctx, cancel := context.WithCancel(context.Background())
		fm := mustNewFlowManager(t, FlowOptions{
			ConfigManager:   mgr,
			Timeout:         5 * time.Second,
			AccountResolver: noopResolver,
			BrowserOpener: func(flowCtx context.Context, _ string) error {
				cancel()
				<-flowCtx.Done()
				return nil
			},
		})
		if _, err := fm.Start(ctx); !errors.Is(err, ErrFlowCanceled) {
			t.Fatalf("canceled Start err = %v, want ErrFlowCanceled", err)
		}
	})

	t.Run("access_denied", func(t *testing.T) {
		mgr, _ := newTestConfigManagerWithCreds(t, config.Credentials{ClientID: "cid", ClientSecret: "csec"})
		fm := mustNewFlowManager(t, FlowOptions{
			ConfigManager:   mgr,
			AccountResolver: noopResolver,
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
		})
		if _, err := fm.Start(context.Background()); !errors.Is(err, ErrAccessDenied) {
			t.Fatalf("access_denied Start err = %v, want ErrAccessDenied", err)
		}
	})

	t.Run("open_browser_validation", func(t *testing.T) {
		if err := OpenBrowser(context.Background(), ""); err == nil {
			t.Fatal("OpenBrowser empty unexpectedly succeeded")
		}
		var nilCtx context.Context
		if err := OpenBrowser(nilCtx, "https://accounts.google.com/o/oauth2/v2/auth"); err == nil {
			t.Fatal("OpenBrowser(nil, ...) unexpectedly succeeded")
		}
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
		nonExec := filepath.Join(binDir, "xdg-nonexec")
		if err := os.WriteFile(nonExec, []byte("#!/bin/sh\nexit 1\n"), 0o644); err != nil {
			t.Fatalf("write non-exec candidate: %v", err)
		}
		worldWritable := filepath.Join(binDir, "xdg-world")
		if err := os.WriteFile(worldWritable, []byte("#!/bin/sh\nexit 1\n"), 0o777); err != nil {
			t.Fatalf("write world-writable candidate: %v", err)
		}
		// Ensure explicit 0777 bit regardless of process umask.
		if err := os.Chmod(worldWritable, 0o777); err != nil {
			t.Fatalf("chmod world-writable candidate: %v", err)
		}
		validXdg := filepath.Join(binDir, "xdg-open")
		scriptBody := "#!/bin/sh\nprintf '%s' \"$1\" > '" + outFile + "'\n"
		if err := os.WriteFile(validXdg, []byte(scriptBody), 0o755); err != nil {
			t.Fatalf("write fake xdg-open: %v", err)
		}
		if err := os.Chmod(validXdg, 0o755); err != nil {
			t.Fatalf("chmod fake xdg-open: %v", err)
		}

		if err := openBrowserWithCandidates(context.Background(), "https://accounts.google.com/o/oauth2/v2/auth", []string{
			"xdg-open",
			binDir,
			nonExec,
			worldWritable,
			filepath.Join(binDir, "missing"),
		}); err == nil {
			t.Fatal("openBrowserWithCandidates unexpectedly accepted relative/dir/non-exec/world-writable candidates")
		}

		wantURL := "https://accounts.google.com/o/oauth2/v2/auth?client_id=abc&state=xyz"
		if err := openBrowserWithCandidates(context.Background(), wantURL, []string{
			nonExec,
			worldWritable,
			validXdg,
		}); err != nil {
			t.Fatalf("openBrowserWithCandidates valid URL: %v", err)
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

func TestFlowManager_PreflightConfigAndPersistenceRollback(t *testing.T) {
	t.Run("malformed_config_fails_before_starting_loopback_listener", func(t *testing.T) {
		mgr, paths := newTestConfigManager(t)
		priorCreds := config.Credentials{ClientID: "prior-cid", ClientSecret: "prior-csec"}
		priorTok := config.Token{
			AccessToken:  "ya29.prior-access",
			TokenType:    "Bearer",
			RefreshToken: "1//prior-refresh",
			Expiry:       time.Now().Add(time.Hour),
			AccountID:    "acct-prior",
			AccountEmail: "prior@example.com",
		}
		if err := mgr.SaveCredentials(priorCreds); err != nil {
			t.Fatalf("SaveCredentials: %v", err)
		}
		if err := mgr.SaveToken(priorTok); err != nil {
			t.Fatalf("SaveToken: %v", err)
		}
		if err := os.MkdirAll(paths.ConfigDir, 0o700); err != nil {
			t.Fatalf("MkdirAll ConfigDir: %v", err)
		}
		if err := os.WriteFile(paths.ConfigFilePath(), []byte("{malformed-json"), 0o600); err != nil {
			t.Fatalf("write malformed config.json: %v", err)
		}

		var browserCalled atomic.Bool
		pendingCreds := config.Credentials{ClientID: "pending-cid", ClientSecret: "pending-csec"}
		fm, err := NewFlowManager(FlowOptions{
			ConfigManager: mgr,
			Credentials:   &pendingCreds,
			BrowserOpener: func(context.Context, string) error {
				browserCalled.Store(true)
				return nil
			},
			AccountResolver: func(context.Context, oauth2.TokenSource) (AccountInfo, error) {
				t.Fatal("AccountResolver must not be called when config.json is malformed")
				return AccountInfo{}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewFlowManager: %v", err)
		}
		if _, err := fm.Start(context.Background()); err == nil {
			t.Fatal("Start unexpectedly succeeded with malformed config.json")
		}
		if browserCalled.Load() {
			t.Fatal("BrowserOpener was called despite malformed config.json")
		}
		gotCreds, err := mgr.LoadCredentials()
		if err != nil || gotCreds != priorCreds {
			t.Fatalf("prior credentials altered: (%+v, %v)", gotCreds, err)
		}
		gotTok, err := mgr.LoadToken()
		if err != nil || gotTok.RefreshToken != priorTok.RefreshToken {
			t.Fatalf("prior token altered: (%+v, %v)", gotTok, err)
		}
	})

	t.Run("save_config_failure_rolls_back_credentials_and_token", func(t *testing.T) {
		runRollbackCase := func(t *testing.T, withPrior bool, hookStage string) {
			t.Helper()
			mgr, paths := newTestConfigManager(t)

			priorCreds := config.Credentials{ClientID: "prior-cid", ClientSecret: "GOCSPX-prior-secret"}
			priorTok := config.Token{
				AccessToken:  "ya29.prior-access",
				TokenType:    "Bearer",
				RefreshToken: "1//prior-refresh",
				Expiry:       time.Now().Add(time.Hour).Round(time.Second),
				AccountID:    "acct-prior",
				AccountEmail: "prior@example.com",
			}
			priorCfg := config.DefaultConfig()
			priorCfg.AccountID = priorTok.AccountID
			priorCfg.AccountEmail = priorTok.AccountEmail

			if withPrior {
				if err := mgr.SaveConfig(priorCfg); err != nil {
					t.Fatalf("SaveConfig prior: %v", err)
				}
				if err := mgr.SaveCredentials(priorCreds); err != nil {
					t.Fatalf("SaveCredentials prior: %v", err)
				}
				if err := mgr.SaveToken(priorTok); err != nil {
					t.Fatalf("SaveToken prior: %v", err)
				}
			}

			newCreds := config.Credentials{ClientID: "new-cid", ClientSecret: "GOCSPX-new-secret"}
			const (
				newAccess  = "ya29.new-rollback-access"
				newRefresh = "1//new-rollback-refresh"
			)

			tokenSrv := newStaticTokenServer(t, newAccess, newRefresh)
			fm := newMockCallbackFlowManager(
				t,
				mgr,
				&newCreds,
				tokenSrv,
				"4/0A-rollback-code",
				AccountInfo{AccountID: "acct-new", Email: "new@example.com"},
			)

			wantSaveErr := errors.New("injected config save failure")
			installAfterRenameHook := func(targetFile string) {
				var fired atomic.Bool
				mgr.SetBeforeSyncDirAfterRenameHookForTest(func(targetName string) error {
					if targetName == targetFile && fired.CompareAndSwap(false, true) {
						return wantSaveErr
					}
					return nil
				})
				t.Cleanup(func() { mgr.SetBeforeSyncDirAfterRenameHookForTest(nil) })
			}
			switch hookStage {
			case "before_config":
				fm.beforeSaveConfigHookForTest = func() error { return wantSaveErr }
			case "after_creds":
				installAfterRenameHook("credentials.json")
			case "after_token":
				installAfterRenameHook("token.json")
			case "after_config":
				installAfterRenameHook("config.json")
			default:
				t.Fatalf("unknown hookStage %q", hookStage)
			}

			_, startErr := fm.Start(context.Background())
			if !errors.Is(startErr, wantSaveErr) {
				t.Fatalf("Start err = %v, want errors.Is(_, %v)", startErr, wantSaveErr)
			}
			for _, secret := range []string{newCreds.ClientSecret, newAccess, newRefresh, priorCreds.ClientSecret, priorTok.AccessToken, priorTok.RefreshToken} {
				if strings.Contains(startErr.Error(), secret) {
					t.Fatalf("rollback error leaked secret %q: %v", secret, startErr)
				}
			}

			if withPrior {
				gotCreds, cErr := mgr.LoadCredentials()
				if cErr != nil || gotCreds != priorCreds {
					t.Fatalf("rolled back credentials = (%+v, %v), want %+v", gotCreds, cErr, priorCreds)
				}
				gotTok, tErr := mgr.LoadToken()
				if tErr != nil || gotTok.RefreshToken != priorTok.RefreshToken || gotTok.AccessToken != priorTok.AccessToken {
					t.Fatalf("rolled back token = (%+v, %v), want %+v", gotTok, tErr, priorTok)
				}
				gotCfg, cfgErr := mgr.LoadConfig()
				if cfgErr != nil || gotCfg.AccountID != priorCfg.AccountID || gotCfg.AccountEmail != priorCfg.AccountEmail {
					t.Fatalf("rolled back config = (%+v, %v), want %+v", gotCfg, cfgErr, priorCfg)
				}
			} else {
				if _, cErr := os.Lstat(paths.CredentialsFilePath()); !errors.Is(cErr, os.ErrNotExist) {
					t.Fatalf("fresh install rollback left credentials.json: err=%v", cErr)
				}
				if _, tErr := os.Lstat(paths.TokenFilePath()); !errors.Is(tErr, os.ErrNotExist) {
					t.Fatalf("fresh install rollback left token.json: err=%v", tErr)
				}
				if _, cfgErr := os.Lstat(paths.ConfigFilePath()); !errors.Is(cfgErr, os.ErrNotExist) {
					t.Fatalf("fresh install rollback left config.json: err=%v", cfgErr)
				}
			}
		}

		for _, tc := range []struct {
			name      string
			withPrior bool
			hookStage string
		}{
			{"with_prior_credentials_and_token", true, "before_config"},
			{"fresh_install_without_prior_files", false, "before_config"},
			{"post_rename_credentials_failure_with_prior", true, "after_creds"},
			{"post_rename_credentials_failure_fresh", false, "after_creds"},
			{"post_rename_token_failure_with_prior", true, "after_token"},
			{"post_rename_token_failure_fresh", false, "after_token"},
			{"post_rename_config_failure_with_prior", true, "after_config"},
			{"post_rename_config_failure_fresh", false, "after_config"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				runRollbackCase(t, tc.withPrior, tc.hookStage)
			})
		}
	})

	t.Run("symlinked_config_preserved_on_failed_sign_in_rollback", func(t *testing.T) {
		mgr, paths := newTestConfigManager(t)
		if err := os.MkdirAll(paths.ConfigDir, 0o700); err != nil {
			t.Fatalf("MkdirAll ConfigDir: %v", err)
		}
		dotfilesDir := filepath.Join(t.TempDir(), "dotfiles")
		if err := os.MkdirAll(dotfilesDir, 0o700); err != nil {
			t.Fatalf("MkdirAll dotfilesDir: %v", err)
		}
		symTarget := filepath.Join(dotfilesDir, "config.json")
		if err := os.WriteFile(symTarget, []byte("{\n  \"account_id\": \"acct-sym-prior\",\n  \"account_email\": \"symprior@example.com\"\n}\n"), 0o600); err != nil {
			t.Fatalf("WriteFile symTarget: %v", err)
		}
		if err := os.Symlink(symTarget, paths.ConfigFilePath()); err != nil {
			t.Fatalf("Symlink config.json: %v", err)
		}

		priorCreds := config.Credentials{ClientID: "prior-sym-cid", ClientSecret: "GOCSPX-prior-sym"}
		priorTok := config.Token{
			AccessToken:  "ya29.prior-sym-access",
			TokenType:    "Bearer",
			RefreshToken: "1//prior-sym-refresh",
			Expiry:       time.Now().Add(time.Hour).Round(time.Second),
			AccountID:    "acct-sym-prior",
			AccountEmail: "symprior@example.com",
		}
		if err := mgr.SaveCredentials(priorCreds); err != nil {
			t.Fatalf("SaveCredentials prior: %v", err)
		}
		if err := mgr.SaveToken(priorTok); err != nil {
			t.Fatalf("SaveToken prior: %v", err)
		}

		tokenSrv := newStaticTokenServer(t, "ya29.new-sym-access", "1//new-sym-refresh")
		newCreds := config.Credentials{ClientID: "new-sym-cid", ClientSecret: "GOCSPX-new-sym"}
		fm := newMockCallbackFlowManager(
			t,
			mgr,
			&newCreds,
			tokenSrv,
			"4/0A-sym-rollback",
			AccountInfo{AccountID: "acct-sym-new", Email: "symnew@example.com"},
		)

		wantCfgErr := errors.New("injected config syncDir failure on symlink")
		var fired atomic.Bool
		mgr.SetBeforeSyncDirAfterRenameHookForTest(func(targetName string) error {
			if targetName == "config.json" && fired.CompareAndSwap(false, true) {
				return wantCfgErr
			}
			return nil
		})
		t.Cleanup(func() { mgr.SetBeforeSyncDirAfterRenameHookForTest(nil) })

		if _, startErr := fm.Start(context.Background()); !errors.Is(startErr, wantCfgErr) {
			t.Fatalf("Start err = %v, want %v", startErr, wantCfgErr)
		}

		info, lErr := os.Lstat(paths.ConfigFilePath())
		if lErr != nil || info.Mode()&os.ModeSymlink == 0 {
			t.Fatalf("expected config.json symlink restored after rollback, lstat=(%v, %v)", info, lErr)
		}
		gotTarget, rlErr := os.Readlink(paths.ConfigFilePath())
		if rlErr != nil || gotTarget != symTarget {
			t.Fatalf("Readlink config.json = (%q, %v), want %q", gotTarget, rlErr, symTarget)
		}
		if gotCfg, cfgErr := mgr.LoadConfig(); cfgErr != nil || gotCfg.AccountID != "acct-sym-prior" {
			t.Fatalf("LoadConfig after symlink rollback = (%+v, %v)", gotCfg, cfgErr)
		}
		if gotCreds, cErr := mgr.LoadCredentials(); cErr != nil || gotCreds != priorCreds {
			t.Fatalf("LoadCredentials after symlink rollback = (%+v, %v)", gotCreds, cErr)
		}
		if gotTok, tErr := mgr.LoadToken(); tErr != nil || gotTok.RefreshToken != priorTok.RefreshToken {
			t.Fatalf("LoadToken after symlink rollback = (%+v, %v)", gotTok, tErr)
		}
	})

	t.Run("corrupt_regular_auth_files_replaced_on_login_and_restored_on_rollback", func(t *testing.T) {
		mgr, paths := newTestConfigManager(t)
		if err := os.MkdirAll(paths.StateDir, 0o700); err != nil {
			t.Fatalf("MkdirAll StateDir: %v", err)
		}
		corruptCreds := []byte("{corrupt-creds")
		corruptTok := []byte("{truncated-token")
		if err := os.WriteFile(paths.CredentialsFilePath(), corruptCreds, 0o600); err != nil {
			t.Fatalf("WriteFile corrupt creds: %v", err)
		}
		if err := os.WriteFile(paths.TokenFilePath(), corruptTok, 0o600); err != nil {
			t.Fatalf("WriteFile corrupt token: %v", err)
		}

		newCreds := config.Credentials{ClientID: "valid-cid", ClientSecret: "GOCSPX-valid-secret"}
		tokenSrv := newStaticTokenServer(t, "ya29.replaced-access", "1//replaced-refresh")

		newFlow := func(beforeCfgErr error) *FlowManager {
			fm := newMockCallbackFlowManager(
				t,
				mgr,
				&newCreds,
				tokenSrv,
				"4/0A-replace-corrupt",
				AccountInfo{AccountID: "acct-repaired", Email: "repaired@example.com"},
			)
			if beforeCfgErr != nil {
				fm.beforeSaveConfigHookForTest = func() error { return beforeCfgErr }
			}
			return fm
		}

		// 1. Injected post-token rollback restores the exact raw pre-existing files.
		wantErr := errors.New("injected rollback on corrupt prior")
		if _, err := newFlow(wantErr).Start(context.Background()); !errors.Is(err, wantErr) {
			t.Fatalf("Start err = %v, want %v", err, wantErr)
		}
		if raw, err := os.ReadFile(paths.CredentialsFilePath()); err != nil || !bytes.Equal(raw, corruptCreds) {
			t.Fatalf("credentials rollback mismatch: (%q, %v)", string(raw), err)
		}
		if raw, err := os.ReadFile(paths.TokenFilePath()); err != nil || !bytes.Equal(raw, corruptTok) {
			t.Fatalf("token rollback mismatch: (%q, %v)", string(raw), err)
		}

		// 2. Clean login replaces corrupt regular credentials.json and token.json cleanly.
		acct, err := newFlow(nil).Start(context.Background())
		if err != nil || acct.AccountID != "acct-repaired" {
			t.Fatalf("Start replace corrupt = (%+v, %v)", acct, err)
		}
		gotTok, err := mgr.LoadToken()
		if err != nil || gotTok.RefreshToken != "1//replaced-refresh" {
			t.Fatalf("replaced token = (%+v, %v)", gotTok, err)
		}
		gotCreds, err := mgr.LoadCredentials()
		if err != nil || gotCreds != newCreds {
			t.Fatalf("replaced creds = (%+v, %v)", gotCreds, err)
		}
	})
}

func TestPersistentTokenSource_AutoRefreshAndInvalidGrant(t *testing.T) {
	withPermissiveUmask(t)

	creds := config.Credentials{
		ClientID:     "cid-refresh",
		ClientSecret: "GOCSPX-synthetic-refresh-secret",
	}
	mgr, paths := newTestConfigManagerWithCreds(t, creds)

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

type warnHookHandler struct {
	slog.Handler
	onWarn func()
}

func (h *warnHookHandler) Handle(ctx context.Context, r slog.Record) error {
	if r.Level >= slog.LevelWarn && h.onWarn != nil {
		h.onWarn()
	}
	return h.Handler.Handle(ctx, r)
}

func TestPersistentTokenSource_GateUnlockedBeforeAuthWarningLog(t *testing.T) {
	for _, tc := range []struct {
		name         string
		refreshToken string
	}{
		{"missing_refresh_token", ""},
		{"invalid_grant", "1//synthetic-revoked"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mgr, _ := newTestConfigManagerWithCreds(t, config.Credentials{
				ClientID:     "cid-warn-gate",
				ClientSecret: "GOCSPX-warn-gate-secret",
			})
			if err := mgr.SaveToken(config.Token{
				AccessToken:  "ya29.expired-warn-gate",
				TokenType:    "Bearer",
				RefreshToken: tc.refreshToken,
				Expiry:       time.Now().Add(-time.Hour),
			}); err != nil {
				t.Fatalf("SaveToken: %v", err)
			}

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_ = json.NewEncoder(w).Encode(map[string]any{"error": "invalid_grant"})
			}))
			defer srv.Close()

			var (
				pts    *PersistentTokenSource
				events []string
			)
			logger := slog.New(&warnHookHandler{
				Handler: slog.NewTextHandler(io.Discard, nil),
				onWarn: func() {
					events = append(events, "warn")
					select {
					case pts.gate <- struct{}{}:
						<-pts.gate
					default:
						t.Error("p.gate still held while slog.Warn executed")
					}
				},
			})

			var err error
			pts, err = NewPersistentTokenSource(TokenSourceOptions{
				ConfigManager: mgr,
				Endpoint: oauth2.Endpoint{
					AuthURL:  "https://accounts.google.com/o/oauth2/v2/auth",
					TokenURL: srv.URL + "/token",
				},
				HTTPClient: srv.Client(),
				Logger:     logger,
				OnAuthError: func(error) {
					events = append(events, "callback")
				},
			})
			if err != nil {
				t.Fatalf("NewPersistentTokenSource: %v", err)
			}

			if _, tokErr := pts.TokenWithContext(context.Background()); !errors.Is(tokErr, ErrAuthRequired) {
				t.Fatalf("TokenWithContext err = %v, want ErrAuthRequired", tokErr)
			}
			if len(events) != 2 || events[0] != "warn" || events[1] != "callback" {
				t.Fatalf("event order = %v, want [warn callback]", events)
			}
		})
	}
}

func TestRevokeToken_BestEffort(t *testing.T) {
	const secretToken = "1//synthetic-revoke-secret-token"

	var (
		mu             sync.Mutex
		gotContentType string
		gotToken       string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		ct := r.Header.Get("Content-Type")
		_ = r.ParseForm()
		tok := r.Form.Get("token")
		mu.Lock()
		gotContentType = ct
		gotToken = tok
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	var nilCtx context.Context
	if err := RevokeToken(nilCtx, srv.Client(), srv.URL, secretToken); err == nil {
		t.Fatal("RevokeToken(nil, ...) unexpectedly succeeded")
	}

	if err := RevokeToken(context.Background(), srv.Client(), srv.URL, secretToken); err != nil {
		t.Fatalf("RevokeToken valid: %v", err)
	}
	mu.Lock()
	ct := gotContentType
	tok := gotToken
	mu.Unlock()
	if !strings.HasPrefix(ct, "application/x-www-form-urlencoded") {
		t.Fatalf("Content-Type = %q", ct)
	}
	if tok != secretToken {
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
	fm := mustNewFlowManager(t, FlowOptions{
		ConfigManager: mgr,
		RevokeURL:     srv.URL,
		HTTPClient:    srv.Client(),
		AccountResolver: func(context.Context, oauth2.TokenSource) (AccountInfo, error) {
			return AccountInfo{}, nil
		},
	})
	mu.Lock()
	gotToken = ""
	mu.Unlock()
	if err := fm.Revoke(context.Background(), secretToken); err != nil {
		t.Fatalf("FlowManager.Revoke: %v", err)
	}
	mu.Lock()
	tok = gotToken
	mu.Unlock()
	if tok != secretToken {
		t.Fatalf("FlowManager.Revoke sent unexpected token")
	}
}

func TestIsInvalidGrant_NegativeNonOAuthError(t *testing.T) {
	if IsInvalidGrant(errors.New("proxy said invalid_grant")) {
		t.Fatal("IsInvalidGrant must return false for plain non-OAuth error text")
	}
	if IsInvalidGrant(&oauth2.RetrieveError{
		Response: &http.Response{StatusCode: http.StatusBadRequest},
		Body:     []byte(`{"error":"invalid_client","error_description":"invalid_grant disabled by policy"}`),
	}) {
		t.Fatal("IsInvalidGrant must return false when structured JSON error is invalid_client despite description mentioning invalid_grant")
	}
	if IsInvalidGrant(&oauth2.RetrieveError{
		Response:  &http.Response{StatusCode: http.StatusBadRequest},
		ErrorCode: "invalid_client",
		Body:      []byte(`{"error":"invalid_grant"}`),
	}) {
		t.Fatal("IsInvalidGrant must return false when RetrieveError.ErrorCode is non-invalid_grant")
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

func TestPersistentTokenSource_ContextTimeoutWhileGateHeld(t *testing.T) {
	mgr, _ := newTestConfigManagerWithCreds(t, config.Credentials{ClientID: "cid", ClientSecret: "csec"})
	if err := mgr.SaveToken(config.Token{
		AccessToken:  "ya29.expired",
		TokenType:    "Bearer",
		RefreshToken: "1//refresh-gate",
		Expiry:       time.Now().Add(-time.Hour),
		AccountID:    "acct-gate",
		AccountEmail: "gate@example.com",
	}); err != nil {
		t.Fatalf("SaveToken: %v", err)
	}

	started := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseFn := func() {
		releaseOnce.Do(func() { close(release) })
	}

	tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-release
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": "ya29.fresh-after-gate",
			"token_type":   "Bearer",
			"expires_in":   3600,
		})
	}))
	t.Cleanup(tokenSrv.Close)
	t.Cleanup(releaseFn)

	pts, err := NewPersistentTokenSource(TokenSourceOptions{
		ConfigManager: mgr,
		Endpoint: oauth2.Endpoint{
			AuthURL:  "https://accounts.google.com/o/oauth2/v2/auth",
			TokenURL: tokenSrv.URL + "/token",
		},
		HTTPClient: tokenSrv.Client(),
	})
	if err != nil {
		t.Fatalf("NewPersistentTokenSource: %v", err)
	}

	var nilCtx context.Context
	if _, err := pts.TokenWithContext(nilCtx); err == nil {
		t.Fatal("TokenWithContext(nil) unexpectedly succeeded")
	}

	firstDone := make(chan error, 1)
	go func() {
		_, firstErr := pts.TokenWithContext(context.Background())
		firstDone <- firstErr
	}()

	waitSignal(t, started, "timed out waiting for first refresh to reach token endpoint")

	waitCtx, waitCancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer waitCancel()
	err2Ch := make(chan error, 1)
	go func() {
		_, waitErr := pts.TokenWithContext(waitCtx)
		err2Ch <- waitErr
	}()

	select {
	case waitErr := <-err2Ch:
		if !errors.Is(waitErr, context.DeadlineExceeded) {
			t.Fatalf("second TokenWithContext err = %v, want context.DeadlineExceeded", waitErr)
		}
	case <-time.After(time.Second):
		t.Fatal("second TokenWithContext blocked >1s waiting on gate")
	}

	releaseFn()
	if firstErr := <-firstDone; firstErr != nil {
		t.Fatalf("first TokenWithContext failed: %v", firstErr)
	}
}

func TestPersistentTokenSource_ExpectedAccountID(t *testing.T) {
	mgr, _ := newTestConfigManagerWithCreds(t, config.Credentials{ClientID: "cid-acct", ClientSecret: "GOCSPX-acct-secret"})

	savePair := func(acctID, email, access string, exp time.Time) {
		t.Helper()
		cfg := config.DefaultConfig()
		cfg.AccountID = acctID
		cfg.AccountEmail = email
		if err := mgr.SaveConfig(cfg); err != nil {
			t.Fatalf("SaveConfig(%s): %v", acctID, err)
		}
		if err := mgr.SaveToken(config.Token{
			AccessToken:  access,
			TokenType:    "Bearer",
			RefreshToken: "1//refresh-" + acctID,
			Expiry:       exp,
			AccountID:    acctID,
			AccountEmail: email,
		}); err != nil {
			t.Fatalf("SaveToken(%s): %v", acctID, err)
		}
	}

	savePair("acct-A", "a@example.com", "ya29.acct-A-expired", time.Now().Add(-time.Minute))

	inFlight := make(chan struct{})
	allowResp := make(chan struct{})
	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() { close(allowResp) })
	}
	var waitRefresh bool
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		wait := waitRefresh
		mu.Unlock()
		if wait {
			close(inFlight)
			<-allowResp
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": "ya29.acct-A-refreshed",
			"token_type":   "Bearer",
			"expires_in":   3600,
		})
	}))
	defer srv.Close()
	defer release()

	pts, err := NewPersistentTokenSource(TokenSourceOptions{
		ConfigManager:     mgr,
		ExpectedAccountID: "acct-A",
		Endpoint: oauth2.Endpoint{
			AuthURL:  "https://accounts.google.com/o/oauth2/v2/auth",
			TokenURL: srv.URL + "/token",
		},
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewPersistentTokenSource: %v", err)
	}

	// 1. Matching account succeeds and refreshes.
	tok, err := pts.TokenWithContext(context.Background())
	if err != nil || tok.AccessToken != "ya29.acct-A-refreshed" {
		t.Fatalf("same-account TokenWithContext = (%+v, %v)", tok, err)
	}

	// 2. Switching token/config to acct-B during in-flight refresh for acct-A fails
	// with ErrAccountMismatch + ErrAuthRequired and does NOT overwrite acct-B's token.
	savePair("acct-A", "a@example.com", "ya29.acct-A-stale", time.Now().Add(-time.Minute))
	mu.Lock()
	waitRefresh = true
	mu.Unlock()

	raceErrCh := make(chan error, 1)
	go func() {
		_, rErr := pts.TokenWithContext(context.Background())
		raceErrCh <- rErr
	}()
	waitSignal(t, inFlight, "timed out waiting for acct-A refresh HTTP call")
	savePair("acct-B", "b@example.com", "ya29.acct-B-live", time.Now().Add(time.Hour))
	release()

	raceErr := <-raceErrCh
	if !errors.Is(raceErr, ErrAccountMismatch) || !errors.Is(raceErr, ErrAuthRequired) {
		t.Fatalf("cross-account refresh err = %v, want ErrAccountMismatch + ErrAuthRequired", raceErr)
	}
	latestTok, err := mgr.LoadToken()
	if err != nil || latestTok.AccountID != "acct-B" || latestTok.AccessToken != "ya29.acct-B-live" {
		t.Fatalf("acct-B token overwritten after mismatch: (%+v, %v)", latestTok, err)
	}

	// 3. Entry check also rejects when stored token already belongs to acct-B.
	if _, entryErr := pts.TokenWithContext(context.Background()); !errors.Is(entryErr, ErrAccountMismatch) || !errors.Is(entryErr, ErrAuthRequired) {
		t.Fatalf("entry mismatch err = %v, want ErrAccountMismatch + ErrAuthRequired", entryErr)
	}
}
