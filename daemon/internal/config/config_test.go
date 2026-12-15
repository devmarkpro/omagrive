package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"golang.org/x/oauth2"
	"golang.org/x/sys/unix"
)

func testPaths(t *testing.T) Paths {
	t.Helper()
	base := t.TempDir()
	return Paths{
		ConfigDir:  filepath.Join(base, "config"),
		StateDir:   filepath.Join(base, "state"),
		DataDir:    filepath.Join(base, "data"),
		RuntimeDir: filepath.Join(base, "runtime"),
		MountDir:   filepath.Join(base, "mount"),
	}
}

func TestINV_SEC_01_AtomicSecretPermissionsAndSeparation(t *testing.T) {
	// Test under permissive umask 0000 to verify 0600/0700 modes never rely on process umask.
	oldMask := syscall.Umask(0)
	defer syscall.Umask(oldMask)

	paths := testPaths(t)
	mgr := NewManager(paths)

	cfg := DefaultConfig()
	cfg.AccountID = "100200300"
	cfg.AccountEmail = "user@example.com"
	if err := mgr.SaveConfig(cfg); err != nil {
		t.Fatalf("SaveConfig: %v", err)
	}

	creds := Credentials{
		ClientID:     "synthetic-client-id.apps.googleusercontent.com",
		ClientSecret: "synthetic-client-secret-value",
	}
	if err := mgr.SaveCredentials(creds); err != nil {
		t.Fatalf("SaveCredentials: %v", err)
	}

	tok := Token{
		AccessToken:  "ya29.synthetic-access-token",
		TokenType:    "Bearer",
		RefreshToken: "1//synthetic-refresh-token",
		Expiry:       time.Date(2026, 12, 7, 15, 0, 0, 0, time.UTC),
		AccountID:    "100200300",
		AccountEmail: "user@example.com",
	}
	if err := mgr.SaveToken(tok); err != nil {
		t.Fatalf("SaveToken: %v", err)
	}

	stateInfo, err := os.Lstat(paths.StateDir)
	if err != nil {
		t.Fatalf("Lstat StateDir: %v", err)
	}
	if got := stateInfo.Mode().Perm(); got != 0o700 {
		t.Fatalf("StateDir mode = %04o, want 0700", got)
	}

	for _, secretFile := range []string{paths.CredentialsFilePath(), paths.TokenFilePath()} {
		info, statErr := os.Lstat(secretFile)
		if statErr != nil {
			t.Fatalf("Lstat %s: %v", secretFile, statErr)
		}
		if got := info.Mode().Perm(); got != 0o600 {
			t.Fatalf("%s mode = %04o, want 0600", secretFile, got)
		}
	}

	// Ensure no leftover temp files exist in ConfigDir or StateDir.
	for _, dir := range []string{paths.ConfigDir, paths.StateDir} {
		entries, readErr := os.ReadDir(dir)
		if readErr != nil {
			t.Fatalf("ReadDir %s: %v", dir, readErr)
		}
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), ".tmp-") {
				t.Fatalf("unexpected leftover temp file %s in %s", e.Name(), dir)
			}
		}
	}

	// Verify config.json never stores secrets and secret files do not exist in ConfigDir.
	rawCfg, err := os.ReadFile(paths.ConfigFilePath())
	if err != nil {
		t.Fatalf("ReadFile config.json: %v", err)
	}
	for _, secret := range []string{creds.ClientSecret, tok.AccessToken, tok.RefreshToken} {
		if strings.Contains(string(rawCfg), secret) {
			t.Fatalf("config.json leaked secret %q", secret)
		}
	}
	for _, wrongPath := range []string{
		filepath.Join(paths.ConfigDir, "credentials.json"),
		filepath.Join(paths.ConfigDir, "token.json"),
	} {
		if _, err := os.Stat(wrongPath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("unexpected secret file in ConfigDir: %s", wrongPath)
		}
	}

	// Verify atomic rename replacement: an open fd to old token.json continues to
	// read the old payload while reopening the path reads the replacement.
	oldFile, err := os.Open(paths.TokenFilePath())
	if err != nil {
		t.Fatalf("open old token.json: %v", err)
	}
	defer func() { _ = oldFile.Close() }()

	updatedTok := tok
	updatedTok.AccessToken = "ya29.synthetic-replaced-access"
	updatedTok.RefreshToken = "1//synthetic-replaced-refresh"
	if err := mgr.SaveToken(updatedTok); err != nil {
		t.Fatalf("SaveToken replacement: %v", err)
	}

	oldBytes, err := io.ReadAll(oldFile)
	if err != nil {
		t.Fatalf("read old fd after replace: %v", err)
	}
	if !strings.Contains(string(oldBytes), tok.AccessToken) || strings.Contains(string(oldBytes), updatedTok.AccessToken) {
		t.Fatalf("old fd did not retain old inode contents: %q", string(oldBytes))
	}
	gotReplaced, err := mgr.LoadToken()
	if err != nil {
		t.Fatalf("LoadToken after replace: %v", err)
	}
	if gotReplaced.AccessToken != updatedTok.AccessToken || gotReplaced.RefreshToken != updatedTok.RefreshToken {
		t.Fatalf("reopened token = %+v, want replaced token", gotReplaced)
	}

	// Reject overlapping ConfigDir and StateDir (including via symlinked ConfigDir).
	sameDirPaths := testPaths(t)
	sameDirPaths.StateDir = sameDirPaths.ConfigDir
	sameMgr := NewManager(sameDirPaths)
	if err := sameMgr.SaveCredentials(creds); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("SaveCredentials with StateDir == ConfigDir err = %v, want ErrInvalidConfig", err)
	}
	if err := sameMgr.SaveToken(tok); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("SaveToken with StateDir == ConfigDir err = %v, want ErrInvalidConfig", err)
	}
	nestedPaths := testPaths(t)
	nestedPaths.StateDir = filepath.Join(nestedPaths.ConfigDir, "state")
	if err := NewManager(nestedPaths).SaveToken(tok); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("SaveToken with StateDir inside ConfigDir err = %v, want ErrInvalidConfig", err)
	}
	symOverlap := testPaths(t)
	if err := os.MkdirAll(symOverlap.StateDir, 0o700); err != nil {
		t.Fatalf("MkdirAll symOverlap.StateDir: %v", err)
	}
	symCfg := filepath.Join(t.TempDir(), "sym-cfg-to-state")
	if err := os.Symlink(symOverlap.StateDir, symCfg); err != nil {
		t.Fatalf("Symlink symCfg: %v", err)
	}
	symOverlap.ConfigDir = symCfg
	if err := NewManager(symOverlap).SaveCredentials(creds); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("SaveCredentials with symlinked ConfigDir -> StateDir err = %v, want ErrInvalidConfig", err)
	}
}

func TestINV_SEC_01_RejectSymlinkStateDirAndFiles(t *testing.T) {
	base := t.TempDir()
	realDir := filepath.Join(base, "real-state")
	if err := os.MkdirAll(realDir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	symlinkDir := filepath.Join(base, "sym-state")
	if err := os.Symlink(realDir, symlinkDir); err != nil {
		t.Fatalf("Symlink dir: %v", err)
	}

	paths := testPaths(t)
	paths.StateDir = symlinkDir
	mgr := NewManager(paths)

	creds := Credentials{ClientID: "cid", ClientSecret: "csec"}
	if err := mgr.SaveCredentials(creds); !errors.Is(err, ErrSymlinkPath) {
		t.Fatalf("SaveCredentials on symlink StateDir err = %v, want ErrSymlinkPath", err)
	}
	if err := mgr.SaveToken(Token{AccessToken: "at", RefreshToken: "rt"}); !errors.Is(err, ErrSymlinkPath) {
		t.Fatalf("SaveToken on symlink StateDir err = %v, want ErrSymlinkPath", err)
	}
	if _, err := mgr.LoadCredentials(); !errors.Is(err, ErrSymlinkPath) {
		t.Fatalf("LoadCredentials on symlink StateDir err = %v, want ErrSymlinkPath", err)
	}

	// Symlink file inside real StateDir must also be rejected.
	paths2 := testPaths(t)
	if err := os.MkdirAll(paths2.StateDir, 0o700); err != nil {
		t.Fatalf("MkdirAll paths2.StateDir: %v", err)
	}
	decoy := filepath.Join(base, "decoy.json")
	if err := os.WriteFile(decoy, []byte(`{"client_id":"a","client_secret":"b"}`), 0o600); err != nil {
		t.Fatalf("WriteFile decoy: %v", err)
	}
	if err := os.Symlink(decoy, paths2.TokenFilePath()); err != nil {
		t.Fatalf("Symlink token.json: %v", err)
	}
	mgr2 := NewManager(paths2)
	if _, err := mgr2.LoadToken(); !errors.Is(err, ErrSymlinkPath) {
		t.Fatalf("LoadToken on symlink token.json err = %v, want ErrSymlinkPath", err)
	}
	if err := mgr2.SaveToken(Token{AccessToken: "at", RefreshToken: "rt"}); !errors.Is(err, ErrSymlinkPath) {
		t.Fatalf("SaveToken on symlink token.json err = %v, want ErrSymlinkPath", err)
	}
	if err := mgr2.ClearToken(); !errors.Is(err, ErrSymlinkPath) {
		t.Fatalf("ClearToken on symlink token.json err = %v, want ErrSymlinkPath", err)
	}

	// Symlinked credentials.json must also be rejected on load/save/clear.
	if err := os.Symlink(decoy, paths2.CredentialsFilePath()); err != nil {
		t.Fatalf("Symlink credentials.json: %v", err)
	}
	if _, err := mgr2.LoadCredentials(); !errors.Is(err, ErrSymlinkPath) {
		t.Fatalf("LoadCredentials on symlink credentials.json err = %v, want ErrSymlinkPath", err)
	}
	if err := mgr2.SaveCredentials(creds); !errors.Is(err, ErrSymlinkPath) {
		t.Fatalf("SaveCredentials on symlink credentials.json err = %v, want ErrSymlinkPath", err)
	}
	if err := mgr2.ClearCredentials(); !errors.Is(err, ErrSymlinkPath) {
		t.Fatalf("ClearCredentials on symlink credentials.json err = %v, want ErrSymlinkPath", err)
	}

	// Overly permissive StateDir (0755) must be rejected on LoadCredentials/LoadToken.
	paths3 := testPaths(t)
	mgr3 := NewManager(paths3)
	if err := mgr3.SaveCredentials(creds); err != nil {
		t.Fatalf("SaveCredentials mgr3: %v", err)
	}
	if err := mgr3.SaveToken(Token{AccessToken: "at", RefreshToken: "rt", AccountID: "acct-3"}); err != nil {
		t.Fatalf("SaveToken mgr3: %v", err)
	}
	if err := os.Chmod(paths3.StateDir, 0o755); err != nil {
		t.Fatalf("Chmod StateDir 0755: %v", err)
	}
	if _, err := mgr3.LoadCredentials(); err == nil {
		t.Fatal("LoadCredentials on 0755 StateDir unexpectedly succeeded")
	}
	if _, err := mgr3.LoadToken(); err == nil {
		t.Fatal("LoadToken on 0755 StateDir unexpectedly succeeded")
	}
	// Restore 0700 and corrupt token.json with traversal account_id -> LoadToken rejects.
	if err := os.Chmod(paths3.StateDir, 0o700); err != nil {
		t.Fatalf("Chmod StateDir 0700: %v", err)
	}
	if err := os.WriteFile(paths3.TokenFilePath(), []byte(`{"access_token":"at","account_id":"../evil"}`), 0o600); err != nil {
		t.Fatalf("write invalid account_id token: %v", err)
	}
	if _, err := mgr3.LoadToken(); !errors.Is(err, ErrInvalidAccountID) {
		t.Fatalf("LoadToken invalid account_id err = %v, want ErrInvalidAccountID", err)
	}

	// Symlinked ConfigDir (e.g. stowed dotfiles) must work cleanly without chmodding the symlink.
	stowTarget := filepath.Join(base, "stow-config")
	if err := os.MkdirAll(stowTarget, 0o755); err != nil {
		t.Fatalf("MkdirAll stowTarget: %v", err)
	}
	paths4 := testPaths(t)
	paths4.ConfigDir = filepath.Join(base, "sym-config")
	if err := os.Symlink(stowTarget, paths4.ConfigDir); err != nil {
		t.Fatalf("Symlink ConfigDir: %v", err)
	}
	mgr4 := NewManager(paths4)
	if err := mgr4.SaveConfig(DefaultConfig()); err != nil {
		t.Fatalf("SaveConfig on symlinked ConfigDir: %v", err)
	}
	if _, err := mgr4.LoadConfig(); err != nil {
		t.Fatalf("LoadConfig on symlinked ConfigDir: %v", err)
	}

	// Non-regular FIFO secret file must be rejected promptly without blocking.
	paths5 := testPaths(t)
	if err := os.MkdirAll(paths5.StateDir, 0o700); err != nil {
		t.Fatalf("MkdirAll paths5.StateDir: %v", err)
	}
	if err := unix.Mkfifo(paths5.TokenFilePath(), 0o600); err != nil {
		t.Fatalf("Mkfifo token.json: %v", err)
	}
	fifoDone := make(chan error, 1)
	go func() {
		_, loadErr := NewManager(paths5).LoadToken()
		fifoDone <- loadErr
	}()
	select {
	case loadErr := <-fifoDone:
		if loadErr == nil {
			t.Fatal("LoadToken on FIFO unexpectedly succeeded")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("LoadToken blocked on FIFO instead of failing via O_NONBLOCK")
	}
}

func TestINV_SEC_01_ConfigDefaultsAndRoundTrip(t *testing.T) {
	paths := testPaths(t)
	mgr := NewManager(paths)

	// Missing config.json yields defaults without error.
	cfg, err := mgr.LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig missing: %v", err)
	}
	if cfg.CacheLimitBytes != DefaultCacheLimitBytes {
		t.Fatalf("CacheLimitBytes = %d, want %d", cfg.CacheLimitBytes, DefaultCacheLimitBytes)
	}
	if cfg.PollIntervalSec != DefaultPollIntervalSec {
		t.Fatalf("PollIntervalSec = %d, want %d", cfg.PollIntervalSec, DefaultPollIntervalSec)
	}
	if cfg.LogLevel != DefaultLogLevel {
		t.Fatalf("LogLevel = %q, want %q", cfg.LogLevel, DefaultLogLevel)
	}

	// Negative or invalid settings fail validation.
	badCfg := cfg
	badCfg.CacheLimitBytes = -1
	if err := mgr.SaveConfig(badCfg); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("SaveConfig negative cache limit err = %v, want ErrInvalidConfig", err)
	}
	badCfg = cfg
	badCfg.PollIntervalSec = -5
	if err := mgr.SaveConfig(badCfg); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("SaveConfig negative poll interval err = %v, want ErrInvalidConfig", err)
	}
	badCfg = cfg
	badCfg.LogLevel = "verbose"
	if err := mgr.SaveConfig(badCfg); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("SaveConfig invalid log level err = %v, want ErrInvalidConfig", err)
	}

	// Valid round trip (also verifies LogLevel case normalization).
	wantCfg := Config{
		CacheLimitBytes: 5 * 1024 * 1024 * 1024,
		AccountID:       "acct_1",
		AccountEmail:    "acct1@example.com",
		PollIntervalSec: 60,
		LogLevel:        "DEBUG",
	}
	if err := mgr.SaveConfig(wantCfg); err != nil {
		t.Fatalf("SaveConfig: %v", err)
	}
	gotCfg, err := mgr.LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	wantCfg.LogLevel = "debug"
	if gotCfg != wantCfg {
		t.Fatalf("LoadConfig = %+v, want %+v", gotCfg, wantCfg)
	}

	wantCreds := Credentials{ClientID: "cid-1", ClientSecret: "csec-1"}
	if err := mgr.SaveCredentials(wantCreds); err != nil {
		t.Fatalf("SaveCredentials: %v", err)
	}
	gotCreds, err := mgr.LoadCredentials()
	if err != nil {
		t.Fatalf("LoadCredentials: %v", err)
	}
	if gotCreds != wantCreds {
		t.Fatalf("LoadCredentials = %+v, want %+v", gotCreds, wantCreds)
	}
	if err := mgr.ClearCredentials(); err != nil {
		t.Fatalf("ClearCredentials: %v", err)
	}
	if _, err := mgr.LoadCredentials(); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("LoadCredentials after clear err = %v, want os.ErrNotExist", err)
	}

	wantTok := Token{
		AccessToken:  "ya29.tok1",
		TokenType:    "Bearer",
		RefreshToken: "1//ref1",
		Expiry:       time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC),
		AccountID:    "acct_1",
		AccountEmail: "acct1@example.com",
	}
	if err := mgr.SaveToken(wantTok); err != nil {
		t.Fatalf("SaveToken: %v", err)
	}
	gotTok, err := mgr.LoadToken()
	if err != nil {
		t.Fatalf("LoadToken: %v", err)
	}
	if gotTok.AccessToken != wantTok.AccessToken ||
		gotTok.TokenType != wantTok.TokenType ||
		gotTok.RefreshToken != wantTok.RefreshToken ||
		gotTok.AccountID != wantTok.AccountID ||
		gotTok.AccountEmail != wantTok.AccountEmail ||
		!gotTok.Expiry.Equal(wantTok.Expiry) {
		t.Fatalf("LoadToken mismatch: got %+v, want %+v", gotTok, wantTok)
	}
	if err := mgr.ClearToken(); err != nil {
		t.Fatalf("ClearToken: %v", err)
	}
	if _, err := mgr.LoadToken(); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("LoadToken after clear err = %v, want os.ErrNotExist", err)
	}
}

func TestINV_SEC_01_PathsEnvAndAccountIsolation(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", "")
	t.Setenv("XDG_STATE_HOME", "")
	t.Setenv("XDG_DATA_HOME", "")
	t.Setenv("XDG_RUNTIME_DIR", "")
	t.Setenv("OMAGDRIVE_CONFIG_DIR", "")
	t.Setenv("OMAGDRIVE_STATE_DIR", "")
	t.Setenv("OMAGDRIVE_DATA_DIR", "")
	t.Setenv("OMAGDRIVE_RUNTIME_DIR", "")
	t.Setenv("OMAGDRIVE_MOUNT", "")

	defaults, err := ResolvePaths()
	if err != nil {
		t.Fatalf("ResolvePaths defaults: %v", err)
	}
	if defaults.ConfigDir != filepath.Join(home, ".config", "omagdrive") {
		t.Fatalf("ConfigDir = %q", defaults.ConfigDir)
	}
	if defaults.StateDir != filepath.Join(home, ".local", "state", "omagdrive") {
		t.Fatalf("StateDir = %q", defaults.StateDir)
	}
	if defaults.DataDir != filepath.Join(home, ".local", "share", "omagdrive") {
		t.Fatalf("DataDir = %q", defaults.DataDir)
	}
	if defaults.MountDir != filepath.Join(home, "GoogleDrive") {
		t.Fatalf("MountDir = %q", defaults.MountDir)
	}
	if !strings.HasSuffix(defaults.RuntimeDir, fmt.Sprintf("omagdrive-%d", os.Geteuid())) {
		t.Fatalf("RuntimeDir = %q", defaults.RuntimeDir)
	}

	// Explicit OMAGDRIVE_* overrides take precedence over XDG_*.
	overrideBase := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(overrideBase, "xdg-cfg"))
	t.Setenv("OMAGDRIVE_CONFIG_DIR", filepath.Join(overrideBase, "iso-cfg"))
	t.Setenv("OMAGDRIVE_STATE_DIR", filepath.Join(overrideBase, "iso-state"))
	t.Setenv("OMAGDRIVE_DATA_DIR", filepath.Join(overrideBase, "iso-data"))
	t.Setenv("OMAGDRIVE_RUNTIME_DIR", filepath.Join(overrideBase, "iso-run"))
	t.Setenv("OMAGDRIVE_MOUNT", filepath.Join(overrideBase, "iso-mnt"))

	iso, err := ResolvePaths()
	if err != nil {
		t.Fatalf("ResolvePaths overrides: %v", err)
	}
	if iso.ConfigDir != filepath.Join(overrideBase, "iso-cfg") ||
		iso.StateDir != filepath.Join(overrideBase, "iso-state") ||
		iso.DataDir != filepath.Join(overrideBase, "iso-data") ||
		iso.RuntimeDir != filepath.Join(overrideBase, "iso-run") ||
		iso.MountDir != filepath.Join(overrideBase, "iso-mnt") {
		t.Fatalf("unexpected override paths: %+v", iso)
	}

	// Account isolation and path-traversal rejection.
	dirA, err := iso.AccountDataDir("acct-a@example.com")
	if err != nil {
		t.Fatalf("AccountDataDir A: %v", err)
	}
	dirB, err := iso.AccountDataDir("acct-b@example.com")
	if err != nil {
		t.Fatalf("AccountDataDir B: %v", err)
	}
	if dirA == dirB {
		t.Fatalf("accounts A and B share directory %q", dirA)
	}
	dbA, err := iso.IndexDBPath("acct-a@example.com")
	if err != nil || dbA != filepath.Join(dirA, "index.db") {
		t.Fatalf("IndexDBPath A = (%q, %v)", dbA, err)
	}
	blobsA, err := iso.BlobsDir("acct-a@example.com")
	if err != nil || blobsA != filepath.Join(dirA, "blobs") {
		t.Fatalf("BlobsDir A = (%q, %v)", blobsA, err)
	}
	trashA, err := iso.TrashDir("acct-a@example.com")
	if err != nil || trashA != filepath.Join(dirA, "trash") {
		t.Fatalf("TrashDir A = (%q, %v)", trashA, err)
	}

	badIDs := []string{
		"",
		".",
		"..",
		"../evil",
		"a/b",
		`a\b`,
		"acct\x00id",
		"acct\nid",
		"acct id",
		"acct$id",
		strings.Repeat("a", 256),
	}
	for _, id := range badIDs {
		if _, err := iso.AccountDataDir(id); !errors.Is(err, ErrInvalidAccountID) {
			t.Fatalf("AccountDataDir(%q) err = %v, want ErrInvalidAccountID", id, err)
		}
	}
}

func TestINV_SEC_01_ConcurrentManagerWrites(t *testing.T) {
	paths := testPaths(t)
	mgr := NewManager(paths)

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for j := 0; j < 10; j++ {
				if err := mgr.SaveToken(Token{
					AccessToken:  fmt.Sprintf("ya29.token-%d-%d", idx, j),
					TokenType:    "Bearer",
					RefreshToken: fmt.Sprintf("1//refresh-%d-%d", idx, j),
					Expiry:       time.Now().UTC().Truncate(time.Second),
					AccountID:    "acct_race",
				}); err != nil {
					t.Errorf("SaveToken: %v", err)
					return
				}
				if _, err := mgr.LoadToken(); err != nil {
					t.Errorf("LoadToken: %v", err)
					return
				}
			}
		}(i)
	}
	wg.Wait()
}

func TestINV_SEC_02_SecretRedaction(t *testing.T) {
	creds := Credentials{
		ClientID:     "public-client-id",
		ClientSecret: "GOCSPX-synthetic-client-secret-999",
	}
	tok := Token{
		AccessToken:  "ya29.synthetic-access-secret-888",
		TokenType:    "Bearer",
		RefreshToken: "1//synthetic-refresh-secret-777",
		Expiry:       time.Date(2026, 12, 7, 15, 0, 0, 0, time.UTC),
		AccountID:    "acct-1",
		AccountEmail: "user@example.com",
	}

	// Verify %v, %+v, %#v, %s on value and pointer forms never emit secret material.
	formatted := fmt.Sprintf(
		"%v %+v %#v %s | %v %+v %#v %s | %v %+v %v %+v",
		creds, creds, creds, creds,
		&creds, &creds, &creds, &creds,
		tok, tok, &tok, &tok,
	)
	for _, secret := range []string{creds.ClientSecret, tok.AccessToken, tok.RefreshToken} {
		if strings.Contains(formatted, secret) {
			t.Fatalf("fmt formatting leaked secret %q in %q", secret, formatted)
		}
	}
	if !strings.Contains(formatted, RedactedValue) {
		t.Fatalf("expected %q in formatted output %q", RedactedValue, formatted)
	}

	oauthTok := &oauth2.Token{
		AccessToken:  "synthetic-oauth2-struct-access",
		TokenType:    "Bearer",
		RefreshToken: "synthetic-oauth2-struct-refresh",
	}
	plainStruct := &struct {
		AccessToken  string
		ClientSecret string
		SafeField    string
	}{
		AccessToken:  "synthetic-plain-struct-access",
		ClientSecret: "synthetic-plain-struct-secret",
		SafeField:    "safe-struct-value",
	}
	secretMap := map[string]any{
		"access_token": "synthetic-map-access",
		"error_code":   "MAP_ERR_OK",
		"nested": map[string]any{
			"secret": "synthetic-nested-map-secret",
		},
	}

	type deepLeaf struct {
		ClientSecret string
	}
	type deepWrap struct {
		Next any
	}
	deepObj := any(deepLeaf{ClientSecret: "synthetic-deep-struct-secret"})
	for i := 0; i < 10; i++ {
		deepObj = deepWrap{Next: deepObj}
	}

	logSecrets := []string{
		"synthetic-raw-token",
		"synthetic-access-val",
		"synthetic-refresh-val",
		"synthetic-client-secret-val",
		"synthetic-generic-secret",
		"synthetic-auth-header",
		"synthetic-auth-code",
		"synthetic-code-verifier",
		"synthetic-password-val",
		"synthetic-bearer-xyz",
		"ya29.synthetic-google-access",
		"1//synthetic-google-refresh",
		"GOCSPX-synthetic-google-secret",
		"synthetic-group-secret",
		"synthetic-opaque-msg-secret",
		"4/0A-synthetic-bare-code",
		"synthetic-bare-kv-token",
		"synthetic-json-access",
		"synthetic-json-refresh",
		"synthetic-escaped-secret",
		"tail-after-quote",
		"synthetic-oauth2-struct-access",
		"synthetic-oauth2-struct-refresh",
		"synthetic-plain-struct-access",
		"synthetic-plain-struct-secret",
		"synthetic-map-access",
		"synthetic-nested-map-secret",
		"synthetic-deep-struct-secret",
		"synthetic-upload-id-secret",
		"synthetic-standalone-upload-id",
		"synthetic-resumable-session-secret",
		"synthetic-conflict-resumable-secret",
		"synthetic-json-upload-id",
		"synthetic-json-resumable-uri",
		"synthetic-json-conflict-uri",
		"synthetic-kv-resumable-uri",
		"synthetic-kv-conflict-uri",
	}

	emit := func(logger *slog.Logger) {
		logger.Info(
			"oauth exchange failed with Bearer synthetic-bearer-xyz",
			"token", "synthetic-raw-token",
			"access_token", "synthetic-access-val",
			"refresh_token", "synthetic-refresh-val",
			"client_secret", "synthetic-client-secret-val",
			"secret", "synthetic-generic-secret",
			"authorization", "synthetic-auth-header",
			"code", "synthetic-auth-code",
			"auth_code", "synthetic-auth-code",
			"code_verifier", "synthetic-code-verifier",
			"password", "synthetic-password-val",
			"upload_id", "synthetic-standalone-upload-id",
			"resumable_uri", "https://upload.example.test/session?id=synthetic-resumable-session-secret",
			"conflict_resumable_uri", "https://upload.example.test/conflict?id=synthetic-conflict-resumable-secret",
			"raw_header", "Bearer synthetic-bearer-xyz",
			"google_access", "ya29.synthetic-google-access",
			"google_refresh", "1//synthetic-google-refresh",
			"google_secret", "GOCSPX-synthetic-google-secret",
			"bare_code_query", "code=4/0A-synthetic-bare-code&grant_type=authorization_code",
			"bare_tok_kv", "token=synthetic-bare-kv-token",
			"bare_upload_id", "https://www.googleapis.com/upload/drive/v3/files?uploadType=resumable&upload_id=synthetic-upload-id-secret",
			"bare_resumable_kv", "resumable_uri=https://upload.example.test/raw?x=synthetic-kv-resumable-uri",
			"bare_conflict_kv", "conflict_resumable_uri=https://upload.example.test/rawc?x=synthetic-kv-conflict-uri",
			"safe_kv", "error_code=0 start_page_token=cursor123",
			"creds", creds,
			"tok", tok,
			"oauth_tok", oauthTok,
			"plain_struct", plainStruct,
			"secret_map", secretMap,
			"deep_struct", deepObj,
			"err", fmt.Errorf(`upstream {"access_token":"synthetic-json-access","refresh_token":"synthetic-json-refresh","client_secret":"synthetic-escaped-secret\"tail-after-quote\\end","upload_id":"synthetic-json-upload-id","resumable_uri":"https://upload.example.test/r?k=synthetic-json-resumable-uri","conflict_resumable_uri":"https://upload.example.test/c?k=synthetic-json-conflict-uri","error_code":"ERR_KEEP"}`),
			slog.Group("nested",
				slog.String("refresh_token", "synthetic-refresh-val"),
				slog.String("error_code", "AUTH_REQUIRED"),
				slog.String("start_page_token", "page-token-42"),
			),
		)
		logger.WithGroup("token").Info("group-level secret test", "value", "synthetic-group-secret", "msg", "synthetic-opaque-msg-secret")
	}

	var jsonBuf bytes.Buffer
	emit(NewJSONLogger(&jsonBuf, slog.LevelDebug))
	jsonOut := jsonBuf.String()

	var textBuf bytes.Buffer
	emit(NewTextLogger(&textBuf, slog.LevelDebug))
	textOut := textBuf.String()

	for _, out := range []string{jsonOut, textOut} {
		for _, secret := range logSecrets {
			if strings.Contains(out, secret) {
				t.Fatalf("slog output leaked secret %q:\n%s", secret, out)
			}
		}
		if strings.Contains(out, creds.ClientSecret) || strings.Contains(out, tok.AccessToken) || strings.Contains(out, tok.RefreshToken) {
			t.Fatalf("slog output leaked struct secret:\n%s", out)
		}
		// Non-secret operational fields and top-level record message must remain intact.
		for _, keep := range []string{
			"group-level secret test",
			"AUTH_REQUIRED",
			"page-token-42",
			"public-client-id",
			"error_code=0",
			"start_page_token=cursor123",
			"ERR_KEEP",
			"safe-struct-value",
			"MAP_ERR_OK",
		} {
			if !strings.Contains(out, keep) {
				t.Fatalf("slog output over-redacted non-secret %q:\n%s", keep, out)
			}
		}
	}
}

func TestINV_SEC_01_AuthSnapshotAndRestore(t *testing.T) {
	paths := testPaths(t)
	mgr := NewManager(paths)

	// 1. Fresh install snapshot records absence of all three files.
	emptySnap, err := mgr.SnapshotAuthFiles()
	if err != nil {
		t.Fatalf("SnapshotAuthFiles empty: %v", err)
	}
	if emptySnap.HasConfig() {
		t.Fatal("HasConfig unexpectedly true on empty snapshot")
	}

	if err := mgr.SaveCredentials(Credentials{ClientID: "cid", ClientSecret: "GOCSPX-snap-secret"}); err != nil {
		t.Fatalf("SaveCredentials: %v", err)
	}
	if err := mgr.SaveToken(Token{AccessToken: "ya29.snap-tok", RefreshToken: "1//snap-ref"}); err != nil {
		t.Fatalf("SaveToken: %v", err)
	}
	if err := mgr.SaveConfig(Config{CacheLimitBytes: DefaultCacheLimitBytes, PollIntervalSec: DefaultPollIntervalSec, LogLevel: DefaultLogLevel, AccountID: "acct-snap"}); err != nil {
		t.Fatalf("SaveConfig: %v", err)
	}

	if err := mgr.RestoreConfig(emptySnap); err != nil {
		t.Fatalf("RestoreConfig empty: %v", err)
	}
	if err := mgr.RestoreAuthFiles(emptySnap, true, true); err != nil {
		t.Fatalf("RestoreAuthFiles empty: %v", err)
	}
	if _, err := os.Lstat(paths.CredentialsFilePath()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("credentials.json still present after empty restore: err=%v", err)
	}
	if _, err := os.Lstat(paths.TokenFilePath()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("token.json still present after empty restore: err=%v", err)
	}
	if _, err := os.Lstat(paths.ConfigFilePath()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("config.json still present after empty restore: err=%v", err)
	}

	// 2. Corrupt regular token.json is snapshotted faithfully without parsing, and redacted in String().
	if err := os.MkdirAll(paths.StateDir, 0o700); err != nil {
		t.Fatalf("MkdirAll StateDir: %v", err)
	}
	corruptBytes := []byte("{corrupt-regular-token-json")
	if err := os.WriteFile(paths.TokenFilePath(), corruptBytes, 0o600); err != nil {
		t.Fatalf("WriteFile corrupt token: %v", err)
	}
	priorCreds := Credentials{ClientID: "cid-1", ClientSecret: "GOCSPX-prior-snap-secret"}
	if err := mgr.SaveCredentials(priorCreds); err != nil {
		t.Fatalf("SaveCredentials prior: %v", err)
	}

	snap, err := mgr.SnapshotAuthFiles()
	if err != nil {
		t.Fatalf("SnapshotAuthFiles corrupt token: %v", err)
	}
	if strings.Contains(snap.String(), priorCreds.ClientSecret) {
		t.Fatalf("AuthSnapshot.String leaked secret: %s", snap.String())
	}

	if err := mgr.SaveCredentials(Credentials{ClientID: "cid-2", ClientSecret: "GOCSPX-new-snap-secret"}); err != nil {
		t.Fatalf("SaveCredentials new: %v", err)
	}
	if err := mgr.SaveToken(Token{AccessToken: "ya29.new-snap-tok", RefreshToken: "1//new-snap-ref"}); err != nil {
		t.Fatalf("SaveToken new: %v", err)
	}

	if err := mgr.RestoreAuthFiles(snap, true, true); err != nil {
		t.Fatalf("RestoreAuthFiles: %v", err)
	}
	gotCreds, err := mgr.LoadCredentials()
	if err != nil || gotCreds != priorCreds {
		t.Fatalf("restored credentials = (%+v, %v), want %+v", gotCreds, err, priorCreds)
	}
	gotRawTok, err := os.ReadFile(paths.TokenFilePath())
	if err != nil || !bytes.Equal(gotRawTok, corruptBytes) {
		t.Fatalf("restored token bytes = (%q, %v), want %q", string(gotRawTok), err, string(corruptBytes))
	}

	// 3. Symlinked config.json (inside regular or symlinked ConfigDir) preserves its symlink target across SaveConfig -> RestoreConfig.
	for _, symConfigDir := range []bool{false, true} {
		subName := "regular_config_dir"
		if symConfigDir {
			subName = "symlinked_config_dir"
		}
		t.Run(subName, func(t *testing.T) {
			root := t.TempDir()
			p := Paths{
				ConfigDir:  filepath.Join(root, "config"),
				StateDir:   filepath.Join(root, "state"),
				DataDir:    filepath.Join(root, "data"),
				RuntimeDir: filepath.Join(root, "runtime"),
				MountDir:   filepath.Join(root, "mount"),
			}
			if symConfigDir {
				realCfgDir := filepath.Join(root, "real-config")
				if mkErr := os.MkdirAll(realCfgDir, 0o755); mkErr != nil {
					t.Fatalf("MkdirAll realCfgDir: %v", mkErr)
				}
				if slErr := os.Symlink(realCfgDir, p.ConfigDir); slErr != nil {
					t.Fatalf("Symlink ConfigDir: %v", slErr)
				}
			} else if mkErr := os.MkdirAll(p.ConfigDir, 0o700); mkErr != nil {
				t.Fatalf("MkdirAll ConfigDir: %v", mkErr)
			}

			dotfilesDir := filepath.Join(root, "dotfiles")
			if mkErr := os.MkdirAll(dotfilesDir, 0o700); mkErr != nil {
				t.Fatalf("MkdirAll dotfiles: %v", mkErr)
			}
			targetFile := filepath.Join(dotfilesDir, "omagdrive-config.json")
			if wrErr := os.WriteFile(targetFile, []byte("{\n  \"account_id\": \"acct-symlink\",\n  \"account_email\": \"sym@example.com\"\n}\n"), 0o600); wrErr != nil {
				t.Fatalf("WriteFile symlink target: %v", wrErr)
			}
			if slErr := os.Symlink(targetFile, p.ConfigFilePath()); slErr != nil {
				t.Fatalf("Symlink config.json: %v", slErr)
			}

			m := NewManager(p)
			symSnap, sErr := m.SnapshotAuthFiles()
			if sErr != nil {
				t.Fatalf("SnapshotAuthFiles symlink config: %v", sErr)
			}
			if !symSnap.HasConfig() {
				t.Fatal("HasConfig unexpectedly false on symlinked config.json")
			}
			if symSnap.configData != nil {
				t.Fatalf("expected symlink SnapshotAuthFiles to skip reading regular configData, got %d bytes", len(symSnap.configData))
			}

			// Simulate SaveConfig replacing config.json during sign-in (with an after-rename hook test too).
			hookErr := errors.New("injected syncDir error")
			m.SetBeforeSyncDirAfterRenameHookForTest(func(target string) error {
				if target == configFileName {
					return hookErr
				}
				return nil
			})
			saveErr := m.SaveConfig(Config{CacheLimitBytes: DefaultCacheLimitBytes, PollIntervalSec: DefaultPollIntervalSec, LogLevel: DefaultLogLevel, AccountID: "acct-new"})
			m.SetBeforeSyncDirAfterRenameHookForTest(nil)
			if !errors.Is(saveErr, hookErr) {
				t.Fatalf("SaveConfig hook err = %v, want %v", saveErr, hookErr)
			}

			// Verify SaveConfig replaced config.json with a regular file before rollback.
			midInfo, lErr := os.Lstat(p.ConfigFilePath())
			if lErr != nil {
				t.Fatalf("Lstat config.json after SaveConfig: %v", lErr)
			}
			if midInfo.Mode()&os.ModeSymlink != 0 {
				t.Fatal("expected SaveConfig atomicWriteFile to overwrite config.json symlink with regular file before RestoreConfig")
			}

			if rErr := m.RestoreConfig(symSnap); rErr != nil {
				t.Fatalf("RestoreConfig symlink: %v", rErr)
			}
			restoredInfo, lErr := os.Lstat(p.ConfigFilePath())
			if lErr != nil {
				t.Fatalf("Lstat config.json after RestoreConfig: %v", lErr)
			}
			if restoredInfo.Mode()&os.ModeSymlink == 0 {
				t.Fatal("expected RestoreConfig to restore config.json as a symlink")
			}
			gotTarget, rlErr := os.Readlink(p.ConfigFilePath())
			if rlErr != nil || gotTarget != targetFile {
				t.Fatalf("Readlink config.json = (%q, %v), want %q", gotTarget, rlErr, targetFile)
			}
			gotCfg, lcErr := m.LoadConfig()
			if lcErr != nil || gotCfg.AccountID != "acct-symlink" || gotCfg.AccountEmail != "sym@example.com" {
				t.Fatalf("LoadConfig after symlink restore = (%+v, %v)", gotCfg, lcErr)
			}
		})
	}

	// 4. Symlink config.json pointing to a non-regular target (e.g. directory) succeeds without calling readRegularFile.
	nonRegPaths := testPaths(t)
	if err := os.MkdirAll(nonRegPaths.ConfigDir, 0o700); err != nil {
		t.Fatalf("MkdirAll non-reg ConfigDir: %v", err)
	}
	nonRegTarget := t.TempDir()
	if err := os.Symlink(nonRegTarget, nonRegPaths.ConfigFilePath()); err != nil {
		t.Fatalf("Symlink non-reg config.json: %v", err)
	}
	nonRegMgr := NewManager(nonRegPaths)
	nonRegSnap, err := nonRegMgr.SnapshotAuthFiles()
	if err != nil {
		t.Fatalf("SnapshotAuthFiles symlink to dir: %v", err)
	}
	if !nonRegSnap.HasConfig() || !nonRegSnap.configIsSymlink || nonRegSnap.configSymlinkTarget != nonRegTarget || nonRegSnap.configData != nil {
		t.Fatalf("unexpected non-reg symlink snapshot: has=%v isSym=%v target=%q dataLen=%d",
			nonRegSnap.HasConfig(), nonRegSnap.configIsSymlink, nonRegSnap.configSymlinkTarget, len(nonRegSnap.configData))
	}
}
