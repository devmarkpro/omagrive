package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/oauth2"

	"github.com/devmarkpro/omagrive/daemon/internal/config"
	"github.com/devmarkpro/omagrive/daemon/internal/version"
)

func isolateDaemonEnv(t *testing.T) config.Paths {
	t.Helper()
	base := t.TempDir()
	t.Setenv("OMAGDRIVE_CONFIG_DIR", filepath.Join(base, "config"))
	t.Setenv("OMAGDRIVE_STATE_DIR", filepath.Join(base, "state"))
	t.Setenv("OMAGDRIVE_DATA_DIR", filepath.Join(base, "data"))
	t.Setenv("OMAGDRIVE_RUNTIME_DIR", filepath.Join(base, "runtime"))
	t.Setenv("OMAGDRIVE_MOUNT", filepath.Join(base, "mount"))

	paths, err := config.ResolvePaths()
	if err != nil {
		t.Fatalf("ResolvePaths: %v", err)
	}
	return paths
}

func TestParseCredentialsJSON(t *testing.T) {
	t.Run("flat_format", func(t *testing.T) {
		creds, err := parseCredentialsJSON([]byte(`{"client_id":"cid-flat","client_secret":"GOCSPX-flat-secret"}`))
		if err != nil {
			t.Fatalf("parseCredentialsJSON flat: %v", err)
		}
		if creds.ClientID != "cid-flat" || creds.ClientSecret != "GOCSPX-flat-secret" {
			t.Fatalf("parsed creds mismatch: %s", creds.ClientID)
		}
	})

	t.Run("google_installed_format", func(t *testing.T) {
		payload := `{"installed":{"client_id":"cid-inst.apps.googleusercontent.com","project_id":"demo","auth_uri":"https://accounts.google.com/o/oauth2/auth","token_uri":"https://oauth2.googleapis.com/token","client_secret":"GOCSPX-installed-secret"}}`
		creds, err := parseCredentialsJSON([]byte(payload))
		if err != nil {
			t.Fatalf("parseCredentialsJSON installed: %v", err)
		}
		if creds.ClientID != "cid-inst.apps.googleusercontent.com" || creds.ClientSecret != "GOCSPX-installed-secret" {
			t.Fatalf("parsed installed creds mismatch: %s", creds.ClientID)
		}
	})

	t.Run("rejects_invalid_or_web_or_incomplete", func(t *testing.T) {
		badCases := []string{
			`not-json-GOCSPX-leak-check`,
			`{}`,
			`{"client_id":"only-id"}`,
			`{"installed":{"client_id":"only-id","client_secret":"   "}}`,
			`{"web":{"client_id":"web-id","client_secret":"web-sec"}}`,
		}
		for _, payload := range badCases {
			if _, err := parseCredentialsJSON([]byte(payload)); err == nil {
				t.Fatalf("parseCredentialsJSON(%q) unexpectedly succeeded", payload)
			} else if strings.Contains(err.Error(), "GOCSPX-leak-check") {
				t.Fatalf("parseCredentialsJSON error leaked raw input: %v", err)
			}
		}
	})
}

func TestLoadCredentialsFileGuards(t *testing.T) {
	dir := t.TempDir()

	// Reject directory instead of regular file.
	if _, err := loadCredentialsFile(dir); err == nil {
		t.Fatal("expected error loading directory as credentials file")
	}

	// Unpadded control: valid credentials JSON under 1 MiB loads cleanly.
	validJSON := []byte(`{"installed":{"client_id":"control-cid","client_secret":"control-csec"}}`)
	okPath := filepath.Join(dir, "valid.json")
	if err := os.WriteFile(okPath, validJSON, 0o600); err != nil {
		t.Fatalf("WriteFile valid: %v", err)
	}
	got, err := loadCredentialsFile(okPath)
	if err != nil || got.ClientID != "control-cid" || got.ClientSecret != "control-csec" {
		t.Fatalf("unpadded loadCredentialsFile = (%+v, %v), want control-cid", got, err)
	}

	// Reject oversized file (> 1 MiB) even when payload is valid JSON padded past limit.
	bigPath := filepath.Join(dir, "big.json")
	padded := append(bytes.Repeat([]byte(" "), int(maxCredentialsFileBytes)-len(validJSON)+16), validJSON...)
	if err := os.WriteFile(bigPath, padded, 0o600); err != nil {
		t.Fatalf("WriteFile big: %v", err)
	}
	if _, err := loadCredentialsFile(bigPath); err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("loadCredentialsFile(>1 MiB padded JSON) err = %v, want error containing \"exceeds\"", err)
	}
}

func TestDaemonCLIVersionAndFlagGuards(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"--version"}, &stdout, &stderr, nil)
	if code != 0 {
		t.Fatalf("--version exit code = %d, stderr=%s", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "omagdrive-daemon "+version.Version) {
		t.Fatalf("--version stdout = %q", stdout.String())
	}

	// Reject --credentials-file without --login.
	stdout.Reset()
	stderr.Reset()
	if code := run(context.Background(), []string{"--credentials-file", "/tmp/none.json"}, &stdout, &stderr, nil); code != 2 {
		t.Fatalf("--credentials-file without --login code = %d, want 2", code)
	}

	// Reject unknown secret CLI flag (never accept --client-secret in argv).
	stdout.Reset()
	stderr.Reset()
	if code := run(context.Background(), []string{"--login", "--client-secret=forbidden"}, &stdout, &stderr, nil); code != 2 {
		t.Fatalf("--client-secret exit code = %d, want 2", code)
	}
}

func TestDaemonLoginEndToEndAndSecretRedaction(t *testing.T) {
	paths := isolateDaemonEnv(t)

	const (
		clientID     = "synthetic-cli-cid.apps.googleusercontent.com"
		clientSecret = "GOCSPX-synthetic-cli-secret-value"
		authCode     = "4/0A-synthetic-cli-auth-code"
		accessToken  = "ya29.synthetic-cli-access-token"
		refreshToken = "1//synthetic-cli-refresh-token"
		accountID    = "perm-cli-acct-77"
		accountEmail = "cli-user@example.com"
	)

	// Write Google Cloud Console "installed" credentials JSON file.
	credsInputPath := filepath.Join(t.TempDir(), "client_secret.json")
	credsPayload := map[string]any{
		"installed": map[string]any{
			"client_id":     clientID,
			"client_secret": clientSecret,
		},
	}
	rawCreds, _ := json.Marshal(credsPayload)
	if err := os.WriteFile(credsInputPath, rawCreds, 0o600); err != nil {
		t.Fatalf("WriteFile credsInputPath: %v", err)
	}

	// Mock Google OAuth token + Drive about.get server.
	mockSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/token":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token":  accessToken,
				"token_type":    "Bearer",
				"refresh_token": refreshToken,
				"expires_in":    3600,
			})
		case "/drive/v3/about":
			if got := r.Header.Get("Authorization"); got != "Bearer "+accessToken {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"user": map[string]any{
					"permissionId": accountID,
					"emailAddress": accountEmail,
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer mockSrv.Close()

	var stdout, stderr bytes.Buffer
	hooks := &daemonHooks{
		endpoint: oauth2.Endpoint{
			AuthURL:  "https://accounts.google.com/o/oauth2/v2/auth",
			TokenURL: mockSrv.URL + "/token",
		},
		driveEndpoint: mockSrv.URL,
		httpClient:    mockSrv.Client(),
		timeout:       5 * time.Second,
		browserOpener: func(ctx context.Context, rawAuthURL string) error {
			parsed, err := url.Parse(rawAuthURL)
			if err != nil {
				return err
			}
			q := parsed.Query()
			cb, err := url.Parse(q.Get("redirect_uri"))
			if err != nil {
				return err
			}
			cbq := cb.Query()
			cbq.Set("state", q.Get("state"))
			cbq.Set("code", authCode)
			cb.RawQuery = cbq.Encode()

			req, err := http.NewRequestWithContext(ctx, http.MethodGet, cb.String(), nil)
			if err != nil {
				return err
			}
			resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
			if err != nil {
				return err
			}
			_ = resp.Body.Close()
			return nil
		},
	}

	code := run(context.Background(), []string{"--login", "--credentials-file", credsInputPath}, &stdout, &stderr, hooks)
	if code != 0 {
		t.Fatalf("--login exit code = %d\nstdout:\n%s\nstderr:\n%s", code, stdout.String(), stderr.String())
	}

	// Verify non-secret guidance and signed-in account printed cleanly.
	outStr := stdout.String()
	if !strings.Contains(outStr, "In production") {
		t.Fatalf("stdout missing In production guidance:\n%s", outStr)
	}
	if !strings.Contains(outStr, accountEmail) || !strings.Contains(outStr, accountID) {
		t.Fatalf("stdout missing signed-in account info:\n%s", outStr)
	}

	// INV-SEC-01: Verify credentials.json and token.json saved with 0600 in StateDir.
	for _, secretPath := range []string{paths.CredentialsFilePath(), paths.TokenFilePath()} {
		info, statErr := os.Lstat(secretPath)
		if statErr != nil {
			t.Fatalf("Lstat %s: %v", secretPath, statErr)
		}
		if info.Mode().Perm() != 0o600 {
			t.Fatalf("%s mode = %04o, want 0600", secretPath, info.Mode().Perm())
		}
	}

	mgr := config.NewManager(paths)
	savedCfg, err := mgr.LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if savedCfg.AccountID != accountID || savedCfg.AccountEmail != accountEmail {
		t.Fatalf("saved config mismatch: %+v", savedCfg)
	}

	// INV-SEC-02: Verify neither stdout nor stderr leaked any secret.
	combined := outStr + "\n" + stderr.String()
	for _, secret := range []string{clientSecret, accessToken, refreshToken, authCode} {
		if strings.Contains(combined, secret) {
			t.Fatalf("CLI output leaked secret %q:\n%s", secret, combined)
		}
	}

	// Verify error path redacts secrets even if token endpoint echoes client_secret.
	errSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"invalid_client","error_description":"bad secret ` + clientSecret + ` code=` + authCode + `"}`))
	}))
	defer errSrv.Close()

	stdout.Reset()
	stderr.Reset()
	hooks.endpoint.TokenURL = errSrv.URL + "/token"
	hooks.httpClient = errSrv.Client()
	errCode := run(context.Background(), []string{"--login"}, &stdout, &stderr, hooks)
	if errCode == 0 {
		t.Fatal("expected non-zero exit code on token exchange error")
	}
	errCombined := stdout.String() + "\n" + stderr.String()
	for _, secret := range []string{clientSecret, authCode} {
		if strings.Contains(errCombined, secret) {
			t.Fatalf("error output leaked secret %q:\n%s", secret, errCombined)
		}
	}
}

func TestDaemonLogin_CanceledReplacementPreservesExistingClient(t *testing.T) {
	paths := isolateDaemonEnv(t)
	mgr := config.NewManager(paths)

	priorCreds := config.Credentials{
		ClientID:     "prior-client-id.apps.googleusercontent.com",
		ClientSecret: "GOCSPX-prior-client-secret",
	}
	priorTok := config.Token{
		AccessToken:  "ya29.prior-access-token",
		TokenType:    "Bearer",
		RefreshToken: "1//prior-refresh-token",
		Expiry:       time.Now().Add(time.Hour).Round(time.Second),
		AccountID:    "acct-prior-1",
		AccountEmail: "prior@example.com",
	}
	if err := mgr.SaveCredentials(priorCreds); err != nil {
		t.Fatalf("SaveCredentials prior: %v", err)
	}
	if err := mgr.SaveToken(priorTok); err != nil {
		t.Fatalf("SaveToken prior: %v", err)
	}
	cfg := config.DefaultConfig()
	cfg.AccountID = priorTok.AccountID
	cfg.AccountEmail = priorTok.AccountEmail
	if err := mgr.SaveConfig(cfg); err != nil {
		t.Fatalf("SaveConfig prior: %v", err)
	}

	// Write replacement credentials file for client B.
	credsBPath := filepath.Join(t.TempDir(), "client_b.json")
	if err := os.WriteFile(credsBPath, []byte(`{"installed":{"client_id":"new-client-b","client_secret":"GOCSPX-new-secret-b"}}`), 0o600); err != nil {
		t.Fatalf("WriteFile credsB: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	var stdout, stderr bytes.Buffer
	hooks := &daemonHooks{
		endpoint: oauth2.Endpoint{
			AuthURL:  "https://accounts.google.com/o/oauth2/v2/auth",
			TokenURL: "https://127.0.0.1:1/token",
		},
		timeout: 5 * time.Second,
		browserOpener: func(flowCtx context.Context, _ string) error {
			cancel()
			<-flowCtx.Done()
			return nil
		},
	}

	code := run(ctx, []string{"--login", "--credentials-file", credsBPath}, &stdout, &stderr, hooks)
	if code == 0 {
		t.Fatal("expected non-zero exit code for canceled replacement login")
	}

	gotCreds, err := mgr.LoadCredentials()
	if err != nil || gotCreds != priorCreds {
		t.Fatalf("prior credentials altered on canceled login: (%+v, %v), want %+v", gotCreds, err, priorCreds)
	}
	gotTok, err := mgr.LoadToken()
	if err != nil || gotTok.RefreshToken != priorTok.RefreshToken || gotTok.AccessToken != priorTok.AccessToken {
		t.Fatalf("prior token altered on canceled login: (%+v, %v)", gotTok, err)
	}
	gotCfg, err := mgr.LoadConfig()
	if err != nil || gotCfg.AccountID != priorTok.AccountID || gotCfg.AccountEmail != priorTok.AccountEmail {
		t.Fatalf("prior config altered on canceled login: (%+v, %v)", gotCfg, err)
	}
}

func TestDaemonLogin_CrossProcessFlockSerializesConcurrentLogins(t *testing.T) {
	paths := isolateDaemonEnv(t)

	credsPath := filepath.Join(t.TempDir(), "client.json")
	if err := os.WriteFile(credsPath, []byte(`{"installed":{"client_id":"flock-cid","client_secret":"GOCSPX-flock-secret"}}`), 0o600); err != nil {
		t.Fatalf("WriteFile creds: %v", err)
	}

	mockSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/token":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token":  "ya29.flock-access",
				"token_type":    "Bearer",
				"refresh_token": "1//flock-refresh",
				"expires_in":    3600,
			})
		case "/drive/v3/about":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"user": map[string]any{
					"permissionId": "acct-flock-1",
					"emailAddress": "flock@example.com",
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer mockSrv.Close()

	completeCallback := func(ctx context.Context, rawAuthURL string) error {
		parsed, err := url.Parse(rawAuthURL)
		if err != nil {
			return err
		}
		q := parsed.Query()
		cb, err := url.Parse(q.Get("redirect_uri"))
		if err != nil {
			return err
		}
		cbq := cb.Query()
		cbq.Set("state", q.Get("state"))
		cbq.Set("code", "4/0A-flock-code")
		cb.RawQuery = cbq.Encode()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, cb.String(), nil)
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

	started := make(chan struct{})
	release := make(chan struct{})
	firstDone := make(chan int, 1)
	var firstStdout, firstStderr bytes.Buffer
	hooks1 := &daemonHooks{
		endpoint: oauth2.Endpoint{
			AuthURL:  "https://accounts.google.com/o/oauth2/v2/auth",
			TokenURL: mockSrv.URL + "/token",
		},
		driveEndpoint: mockSrv.URL,
		httpClient:    mockSrv.Client(),
		timeout:       5 * time.Second,
		browserOpener: func(ctx context.Context, rawAuthURL string) error {
			close(started)
			<-release
			return completeCallback(ctx, rawAuthURL)
		},
	}

	go func() {
		firstDone <- run(context.Background(), []string{"--login", "--credentials-file", credsPath}, &firstStdout, &firstStderr, hooks1)
	}()

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for first --login to acquire lock and start browser opener")
	}

	// Second concurrent --login uses separate hooks/FlowManager; only OS flock rejects it.
	var secondStdout, secondStderr bytes.Buffer
	hooks2 := &daemonHooks{
		endpoint:      hooks1.endpoint,
		driveEndpoint: mockSrv.URL,
		httpClient:    mockSrv.Client(),
		timeout:       5 * time.Second,
		browserOpener: func(context.Context, string) error {
			t.Fatal("second concurrent --login should fail on flock before invoking browserOpener")
			return nil
		},
	}
	secondCode := run(context.Background(), []string{"--login"}, &secondStdout, &secondStderr, hooks2)
	if secondCode == 0 {
		close(release)
		t.Fatal("expected second concurrent --login to fail while .login.lock is held")
	}
	if !strings.Contains(secondStderr.String(), "in progress") {
		close(release)
		t.Fatalf("second stderr = %q, want in-progress lock error", secondStderr.String())
	}

	close(release)
	if firstCode := <-firstDone; firstCode != 0 {
		t.Fatalf("first --login failed (%d): %s", firstCode, firstStderr.String())
	}

	// Sequential third --login after lock release succeeds cleanly.
	var thirdStdout, thirdStderr bytes.Buffer
	hooks3 := &daemonHooks{
		endpoint:      hooks1.endpoint,
		driveEndpoint: mockSrv.URL,
		httpClient:    mockSrv.Client(),
		timeout:       5 * time.Second,
		browserOpener: completeCallback,
	}
	if thirdCode := run(context.Background(), []string{"--login"}, &thirdStdout, &thirdStderr, hooks3); thirdCode != 0 {
		t.Fatalf("sequential third --login failed (%d): %s", thirdCode, thirdStderr.String())
	}
	if _, err := os.Lstat(filepath.Join(paths.StateDir, ".login.lock")); err != nil {
		t.Fatalf("expected .login.lock file in StateDir: %v", err)
	}
}

func TestDaemonRunMissingAuthAndNilContext(t *testing.T) {
	var stdout, stderr bytes.Buffer
	var nilCtx context.Context
	if code := run(nilCtx, nil, &stdout, &stderr, nil); code != 1 {
		t.Fatalf("run(nil ctx) code = %d, want 1", code)
	}

	for _, tc := range []struct {
		name      string
		saveCreds bool
		cfgAcct   string
		tok       *config.Token
		wantSub   string
		forbidSub string
	}{
		{
			name:    "missing_credentials_prompts_login",
			wantSub: "--login --credentials-file",
		},
		{
			name:      "missing_token_prompts_login",
			saveCreds: true,
			wantSub:   "--login",
			forbidSub: "GOCSPX-secret-guard",
		},
		{
			name:      "missing_account_id_prompts_login",
			saveCreds: true,
			tok: &config.Token{
				AccessToken: "ya29.no-acct", TokenType: "Bearer", RefreshToken: "1//no-acct", Expiry: time.Now().Add(time.Hour),
			},
			wantSub: "account_id",
		},
		{
			name:      "mismatched_config_and_token_account_id",
			saveCreds: true,
			cfgAcct:   "acct-cfg",
			tok: &config.Token{
				AccessToken: "ya29.mismatch", TokenType: "Bearer", RefreshToken: "1//mismatch", Expiry: time.Now().Add(time.Hour), AccountID: "acct-tok",
			},
			wantSub: "does not match",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			paths := isolateDaemonEnv(t)
			mgr := config.NewManager(paths)
			if tc.saveCreds {
				if err := mgr.SaveCredentials(config.Credentials{ClientID: "cid", ClientSecret: "GOCSPX-secret-guard"}); err != nil {
					t.Fatalf("SaveCredentials: %v", err)
				}
			}
			if tc.cfgAcct != "" {
				cfg := config.DefaultConfig()
				cfg.AccountID = tc.cfgAcct
				if err := mgr.SaveConfig(cfg); err != nil {
					t.Fatalf("SaveConfig: %v", err)
				}
			}
			if tc.tok != nil {
				if err := mgr.SaveToken(*tc.tok); err != nil {
					t.Fatalf("SaveToken: %v", err)
				}
			}
			stdout.Reset()
			stderr.Reset()
			if code := run(context.Background(), nil, &stdout, &stderr, nil); code != 1 || !strings.Contains(stderr.String(), tc.wantSub) {
				t.Fatalf("%s = (code=%d, stderr=%q), want %q", tc.name, code, stderr.String(), tc.wantSub)
			}
			if tc.forbidSub != "" && strings.Contains(stderr.String(), tc.forbidSub) {
				t.Fatalf("stderr leaked %q: %s", tc.forbidSub, stderr.String())
			}
		})
	}
}

func TestDaemonAccountLockPreventsReconcile(t *testing.T) {
	paths := isolateDaemonEnv(t)
	mgr := config.NewManager(paths)
	if err := mgr.SaveCredentials(config.Credentials{ClientID: "cid-lock", ClientSecret: "GOCSPX-lock"}); err != nil {
		t.Fatalf("SaveCredentials: %v", err)
	}
	const acctID = "acct-locked-1"
	cfg := config.DefaultConfig()
	cfg.AccountID = acctID
	if err := mgr.SaveConfig(cfg); err != nil {
		t.Fatalf("SaveConfig: %v", err)
	}
	if err := mgr.SaveToken(config.Token{
		AccessToken: "ya29.locked", TokenType: "Bearer", RefreshToken: "1//locked",
		Expiry: time.Now().Add(time.Hour), AccountID: acctID,
	}); err != nil {
		t.Fatalf("SaveToken: %v", err)
	}

	acctDir, err := paths.AccountDataDir(acctID)
	if err != nil {
		t.Fatalf("AccountDataDir: %v", err)
	}
	blobsDir, err := paths.BlobsDir(acctID)
	if err != nil {
		t.Fatalf("BlobsDir: %v", err)
	}
	if err := os.MkdirAll(blobsDir, 0o700); err != nil {
		t.Fatalf("MkdirAll blobsDir: %v", err)
	}
	orphanBlob := filepath.Join(blobsDir, "999")
	if err := os.WriteFile(orphanBlob, []byte("owned-by-active-daemon"), 0o600); err != nil {
		t.Fatalf("WriteFile orphanBlob: %v", err)
	}

	unlock, err := acquireAccountLock(acctDir)
	if err != nil {
		t.Fatalf("acquireAccountLock: %v", err)
	}
	defer unlock()

	var stdout, stderr bytes.Buffer
	if code := run(context.Background(), nil, &stdout, &stderr, nil); code != 1 || !strings.Contains(stderr.String(), "account daemon lock") {
		t.Fatalf("second daemon run = (code=%d, stderr=%q), want account lock failure", code, stderr.String())
	}
	if data, rErr := os.ReadFile(orphanBlob); rErr != nil || string(data) != "owned-by-active-daemon" {
		t.Fatalf("second daemon touched blobs/ during active lock: data=%q err=%v", string(data), rErr)
	}
	unlock()

	// Lock can be re-acquired immediately once released.
	unlockAgain, err := acquireAccountLock(acctDir)
	if err != nil {
		t.Fatalf("re-acquireAccountLock after unlock: %v", err)
	}
	unlockAgain()
}
