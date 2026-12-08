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

	// Reject oversized file (> 1 MiB).
	bigPath := filepath.Join(dir, "big.json")
	if err := os.WriteFile(bigPath, bytes.Repeat([]byte(" "), int(maxCredentialsFileBytes)+16), 0o600); err != nil {
		t.Fatalf("WriteFile big: %v", err)
	}
	if _, err := loadCredentialsFile(bigPath); err == nil {
		t.Fatal("expected error loading >1 MiB credentials file")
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
