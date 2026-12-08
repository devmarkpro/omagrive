package config

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

const (
	// DefaultCacheLimitBytes is the default 10 GiB streaming cache limit.
	DefaultCacheLimitBytes int64 = 10 * 1024 * 1024 * 1024
	// DefaultPollIntervalSec is the default Drive changes.list poll interval.
	DefaultPollIntervalSec = 45
	// DefaultLogLevel is the default structured logging level.
	DefaultLogLevel = "info"

	dirMode  os.FileMode = 0o700
	fileMode os.FileMode = 0o600
)

var (
	// ErrSymlinkPath indicates a security-sensitive config/state directory or file
	// is unexpectedly a symbolic link (INV-SEC-01).
	ErrSymlinkPath = errors.New("symlink path is not permitted")
	// ErrInvalidConfig indicates invalid non-secret configuration values.
	ErrInvalidConfig = errors.New("invalid configuration")
)

// Config holds non-secret OmaGDrive settings stored under ~/.config/omagdrive/config.json.
// OAuth client secrets and tokens are strictly excluded from this struct (INV-SEC-01).
type Config struct {
	CacheLimitBytes int64  `json:"cache_limit_bytes"`
	AccountID       string `json:"account_id"`
	AccountEmail    string `json:"account_email"`
	PollIntervalSec int    `json:"poll_interval_sec"`
	LogLevel        string `json:"log_level"`
}

// DefaultConfig returns non-secret configuration populated with documented defaults.
func DefaultConfig() Config {
	return Config{
		CacheLimitBytes: DefaultCacheLimitBytes,
		PollIntervalSec: DefaultPollIntervalSec,
		LogLevel:        DefaultLogLevel,
	}
}

func (c Config) normalize() (Config, error) {
	if c.CacheLimitBytes < 0 {
		return Config{}, fmt.Errorf("%w: cache_limit_bytes must be non-negative", ErrInvalidConfig)
	}
	if c.CacheLimitBytes == 0 {
		c.CacheLimitBytes = DefaultCacheLimitBytes
	}
	if c.PollIntervalSec < 0 {
		return Config{}, fmt.Errorf("%w: poll_interval_sec must be non-negative", ErrInvalidConfig)
	}
	if c.PollIntervalSec == 0 {
		c.PollIntervalSec = DefaultPollIntervalSec
	}
	c.LogLevel = strings.ToLower(strings.TrimSpace(c.LogLevel))
	if c.LogLevel == "" {
		c.LogLevel = DefaultLogLevel
	}
	switch c.LogLevel {
	case "debug", "info", "warn", "error":
	default:
		return Config{}, fmt.Errorf("%w: unsupported log_level %q", ErrInvalidConfig, c.LogLevel)
	}
	if c.AccountID != "" {
		if err := ValidateAccountID(c.AccountID); err != nil {
			return Config{}, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
		}
	}
	return c, nil
}

// Credentials holds the user's Google Cloud OAuth2 Desktop client credentials,
// persisted exclusively under ~/.local/state/omagdrive/credentials.json (INV-SEC-01).
type Credentials struct {
	ClientID     string `json:"client_id"`
	ClientSecret string `json:"client_secret"`
}

// LogValue implements slog.LogValuer so ClientSecret is always redacted (INV-SEC-02).
func (c Credentials) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("client_id", c.ClientID),
		slog.String("client_secret", RedactedValue),
	)
}

// String implements fmt.Stringer with redacted secrets (INV-SEC-02).
func (c Credentials) String() string {
	return fmt.Sprintf("Credentials{ClientID:%q, ClientSecret:%s}", c.ClientID, RedactedValue)
}

// GoString implements fmt.GoStringer with redacted secrets (INV-SEC-02).
func (c Credentials) GoString() string {
	return c.String()
}

// Token holds OAuth2 tokens and bound account metadata, persisted exclusively
// under ~/.local/state/omagdrive/token.json (INV-SEC-01).
type Token struct {
	AccessToken  string    `json:"access_token"`
	TokenType    string    `json:"token_type"`
	RefreshToken string    `json:"refresh_token"`
	Expiry       time.Time `json:"expiry"`
	AccountID    string    `json:"account_id,omitempty"`
	AccountEmail string    `json:"account_email,omitempty"`
}

// LogValue implements slog.LogValuer so access and refresh tokens are always redacted (INV-SEC-02).
func (t Token) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("access_token", RedactedValue),
		slog.String("token_type", t.TokenType),
		slog.String("refresh_token", RedactedValue),
		slog.Time("expiry", t.Expiry),
		slog.String("account_id", t.AccountID),
		slog.String("account_email", t.AccountEmail),
	)
}

// String implements fmt.Stringer with redacted tokens (INV-SEC-02).
func (t Token) String() string {
	return fmt.Sprintf(
		"Token{AccessToken:%s, TokenType:%q, RefreshToken:%s, Expiry:%s, AccountID:%q, AccountEmail:%q}",
		RedactedValue, t.TokenType, RedactedValue, t.Expiry.Format(time.RFC3339), t.AccountID, t.AccountEmail,
	)
}

// GoString implements fmt.GoStringer with redacted tokens (INV-SEC-02).
func (t Token) GoString() string {
	return t.String()
}

// Manager is the sole-writer persistence coordinator separating non-secret
// configuration from 0600 secret OAuth credentials and tokens (INV-SEC-01).
type Manager struct {
	mu                           sync.Mutex
	paths                        Paths
	beforeSyncDirAfterRenameHook func(targetName string) error
}

// NewManager constructs a sole-writer persistence Manager for paths.
func NewManager(paths Paths) *Manager {
	return &Manager{paths: paths}
}

// SetBeforeSyncDirAfterRenameHookForTest registers an optional hook invoked
// inside atomicWriteFile right after os.Rename succeeds and before syncDir.
func (m *Manager) SetBeforeSyncDirAfterRenameHookForTest(fn func(targetName string) error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.beforeSyncDirAfterRenameHook = fn
}

// Paths returns a copy of the configured Paths.
func (m *Manager) Paths() Paths {
	return m.paths
}

// LoadConfig reads non-secret settings from config.json, returning defaults if absent.
func (m *Manager) LoadConfig() (Config, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	cfgPath := m.paths.ConfigFilePath()
	data, err := readRegularFile(cfgPath, false)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return DefaultConfig(), nil
		}
		return Config{}, fmt.Errorf("read config: %w", err)
	}

	cfg := DefaultConfig()
	if err := json.Unmarshal(data, &cfg); err != nil {
		return Config{}, fmt.Errorf("parse config: %w", err)
	}
	return cfg.normalize()
}

// SaveConfig atomically persists non-secret settings to config.json.
func (m *Manager) SaveConfig(cfg Config) error {
	norm, err := cfg.normalize()
	if err != nil {
		return err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	data, err := json.MarshalIndent(norm, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal config: %w", err)
	}
	data = append(data, '\n')

	return m.atomicWriteFile(m.paths.ConfigDir, configFileName, data, dirMode, fileMode, false)
}

// LoadCredentials reads OAuth client credentials from <StateDir>/credentials.json.
func (m *Manager) LoadCredentials() (Credentials, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if err := verifyDirNoSymlink(m.paths.StateDir); err != nil && !errors.Is(err, os.ErrNotExist) {
		return Credentials{}, err
	}
	data, err := readRegularFile(m.paths.CredentialsFilePath(), true)
	if err != nil {
		return Credentials{}, fmt.Errorf("read credentials: %w", err)
	}

	var creds Credentials
	if err := json.Unmarshal(data, &creds); err != nil {
		return Credentials{}, fmt.Errorf("parse credentials: %w", err)
	}
	return creds, nil
}

// SaveCredentials atomically writes OAuth client credentials with 0600 permissions
// inside a 0700 non-symlink state directory (INV-SEC-01).
func (m *Manager) SaveCredentials(creds Credentials) error {
	if strings.TrimSpace(creds.ClientID) == "" || strings.TrimSpace(creds.ClientSecret) == "" {
		return errors.New("client_id and client_secret must be non-empty")
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if err := m.ensureStateIsolatedFromConfig(); err != nil {
		return err
	}

	// #nosec G117 -- INV-SEC-01: persisted atomically to 0600 file in StateDir, never logged or returned in IPC.
	data, err := json.MarshalIndent(creds, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal credentials: %w", err)
	}
	data = append(data, '\n')

	return m.atomicWriteFile(m.paths.StateDir, credsFileName, data, dirMode, fileMode, true)
}

// ClearCredentials removes <StateDir>/credentials.json if present.
func (m *Manager) ClearCredentials() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	return removeStateFile(m.paths.StateDir, m.paths.CredentialsFilePath())
}

// LoadToken reads OAuth tokens from <StateDir>/token.json.
func (m *Manager) LoadToken() (Token, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if err := verifyDirNoSymlink(m.paths.StateDir); err != nil && !errors.Is(err, os.ErrNotExist) {
		return Token{}, err
	}
	data, err := readRegularFile(m.paths.TokenFilePath(), true)
	if err != nil {
		return Token{}, fmt.Errorf("read token: %w", err)
	}

	var tok Token
	if err := json.Unmarshal(data, &tok); err != nil {
		return Token{}, fmt.Errorf("parse token: %w", err)
	}
	if tok.AccountID != "" {
		if err := ValidateAccountID(tok.AccountID); err != nil {
			return Token{}, fmt.Errorf("token account_id: %w", err)
		}
	}
	return tok, nil
}

// SaveToken atomically writes OAuth tokens with 0600 permissions inside a
// 0700 non-symlink state directory (INV-SEC-01).
func (m *Manager) SaveToken(tok Token) error {
	if tok.AccountID != "" {
		if err := ValidateAccountID(tok.AccountID); err != nil {
			return fmt.Errorf("token account_id: %w", err)
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if err := m.ensureStateIsolatedFromConfig(); err != nil {
		return err
	}

	// #nosec G117 -- INV-SEC-01: persisted atomically to 0600 file in StateDir, never logged or returned in IPC.
	data, err := json.MarshalIndent(tok, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal token: %w", err)
	}
	data = append(data, '\n')

	return m.atomicWriteFile(m.paths.StateDir, tokenFileName, data, dirMode, fileMode, true)
}

// ClearToken removes <StateDir>/token.json if present.
func (m *Manager) ClearToken() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	return removeStateFile(m.paths.StateDir, m.paths.TokenFilePath())
}

// AuthSnapshot holds an opaque pre-update snapshot of raw credentials, token,
// and config file/symlink state so failed auth persistence can roll back touched
// files without exposing secret material outside package config (INV-SEC-01, INV-SEC-02).
type AuthSnapshot struct {
	hasCreds  bool
	credsData []byte

	hasToken  bool
	tokenData []byte

	hasConfig           bool
	configData          []byte
	configIsSymlink     bool
	configSymlinkTarget string
}

// String implements fmt.Stringer with redacted secrets (INV-SEC-02).
func (s AuthSnapshot) String() string {
	return fmt.Sprintf(
		"AuthSnapshot{hasCreds:%v, creds:%s, hasToken:%v, token:%s, hasConfig:%v}",
		s.hasCreds, RedactedValue, s.hasToken, RedactedValue, s.hasConfig,
	)
}

// GoString implements fmt.GoStringer with redacted secrets (INV-SEC-02).
func (s AuthSnapshot) GoString() string { return s.String() }

// LogValue implements slog.LogValuer with redacted secrets (INV-SEC-02).
func (s AuthSnapshot) LogValue() slog.Value {
	return slog.GroupValue(
		slog.Bool("has_creds", s.hasCreds),
		slog.String("creds", RedactedValue),
		slog.Bool("has_token", s.hasToken),
		slog.String("token", RedactedValue),
		slog.Bool("has_config", s.hasConfig),
	)
}

// HasConfig reports whether config.json existed when the snapshot was taken.
func (s *AuthSnapshot) HasConfig() bool {
	return s != nil && s.hasConfig
}

// SnapshotAuthFiles captures the raw on-disk state of credentials.json,
// token.json, and config.json without parsing JSON so even corrupt or truncated
// regular auth files (and symlinked config.json) can be snapshotted and restored safely (INV-SEC-01).
func (m *Manager) SnapshotAuthFiles() (*AuthSnapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	snap := &AuthSnapshot{}

	if err := verifyDirNoSymlink(m.paths.StateDir); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("snapshot state dir: %w", err)
	}

	if data, err := readRegularFile(m.paths.CredentialsFilePath(), true); err == nil {
		snap.hasCreds = true
		snap.credsData = data
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("snapshot credentials: %w", err)
	}

	if data, err := readRegularFile(m.paths.TokenFilePath(), true); err == nil {
		snap.hasToken = true
		snap.tokenData = data
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("snapshot token: %w", err)
	}

	cfgPath := m.paths.ConfigFilePath()
	cfgInfo, lstatErr := os.Lstat(cfgPath)
	if lstatErr == nil {
		if cfgInfo.Mode()&os.ModeSymlink != 0 {
			target, linkErr := os.Readlink(cfgPath)
			if linkErr != nil {
				return nil, fmt.Errorf("snapshot config symlink: %w", linkErr)
			}
			snap.hasConfig = true
			snap.configIsSymlink = true
			snap.configSymlinkTarget = target
		} else if data, err := readRegularFile(cfgPath, false); err == nil {
			snap.hasConfig = true
			snap.configData = data
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("snapshot config: %w", err)
		}
	} else if !errors.Is(lstatErr, os.ErrNotExist) {
		return nil, fmt.Errorf("snapshot config: %w", lstatErr)
	}

	return snap, nil
}

// RestoreAuthFiles rolls back credentials.json (when credTouched) and
// token.json (when tokTouched) to the state captured in snap.
func (m *Manager) RestoreAuthFiles(snap *AuthSnapshot, credTouched, tokTouched bool) error {
	if !credTouched && !tokTouched {
		return nil
	}
	if snap == nil {
		return errors.New("restore auth files: snapshot must not be nil")
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	var errs []error
	if credTouched {
		if err := m.restoreStateFileLocked("credentials", credsFileName, m.paths.CredentialsFilePath(), snap.hasCreds, snap.credsData); err != nil {
			errs = append(errs, err)
		}
	}
	if tokTouched {
		if err := m.restoreStateFileLocked("token", tokenFileName, m.paths.TokenFilePath(), snap.hasToken, snap.tokenData); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (m *Manager) restoreStateFileLocked(label, fileName, filePath string, existed bool, data []byte) error {
	if existed {
		if err := m.ensureStateIsolatedFromConfig(); err != nil {
			return fmt.Errorf("restore %s: %w", label, err)
		}
		if err := m.atomicWriteFile(m.paths.StateDir, fileName, data, dirMode, fileMode, true); err != nil {
			return fmt.Errorf("restore %s: %w", label, err)
		}
		return nil
	}
	if err := removeStateFile(m.paths.StateDir, filePath); err != nil {
		return fmt.Errorf("remove %s: %w", label, err)
	}
	return nil
}

// RestoreConfig restores config.json from snap (preserving symlinks), or removes it if absent before.
func (m *Manager) RestoreConfig(snap *AuthSnapshot) error {
	if snap == nil {
		return errors.New("restore config: snapshot must not be nil")
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if snap.hasConfig {
		if snap.configIsSymlink {
			if err := atomicWriteSymlink(m.paths.ConfigDir, configFileName, snap.configSymlinkTarget, dirMode); err != nil {
				return fmt.Errorf("restore config symlink: %w", err)
			}
			return nil
		}
		if err := m.atomicWriteFile(m.paths.ConfigDir, configFileName, snap.configData, dirMode, fileMode, false); err != nil {
			return fmt.Errorf("restore config: %w", err)
		}
		return nil
	}
	if err := removeConfigFile(m.paths.ConfigDir, m.paths.ConfigFilePath()); err != nil {
		return fmt.Errorf("remove config: %w", err)
	}
	return nil
}

func removeConfigFile(configDir, filePath string) error {
	if err := os.Remove(filePath); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if err := syncDir(configDir); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func removeStateFile(stateDir, filePath string) error {
	if err := verifyDirNoSymlink(stateDir); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	info, err := os.Lstat(filePath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: %s", ErrSymlinkPath, filePath)
	}
	if err := os.Remove(filePath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return syncDir(stateDir)
}

func verifyDirNoSymlink(dir string) error {
	if strings.TrimSpace(dir) == "" {
		return errors.New("directory path is empty")
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: %s", ErrSymlinkPath, dir)
	}
	if !info.IsDir() {
		return fmt.Errorf("%s is not a directory", dir)
	}
	if st, ok := info.Sys().(*syscall.Stat_t); ok {
		uid := os.Geteuid()
		if int64(st.Uid) != int64(uid) {
			return fmt.Errorf("directory %s is owned by uid %d, expected %d", dir, st.Uid, uid)
		}
	}
	if perm := info.Mode().Perm(); perm&0o077 != 0 {
		return fmt.Errorf("state directory %s has overly permissive mode %04o; expected 0700", dir, perm)
	}
	return nil
}

func ensureSecureDir(dir string, mode os.FileMode, rejectSymlink bool) error {
	if strings.TrimSpace(dir) == "" {
		return errors.New("directory path is empty")
	}
	info, err := os.Lstat(dir)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("lstat %s: %w", dir, err)
		}
		if mkErr := os.MkdirAll(dir, mode); mkErr != nil {
			return fmt.Errorf("mkdir %s: %w", dir, mkErr)
		}
		info, err = os.Lstat(dir)
		if err != nil {
			return fmt.Errorf("lstat after mkdir %s: %w", dir, err)
		}
	}

	isSymlink := info.Mode()&os.ModeSymlink != 0
	if isSymlink {
		if rejectSymlink {
			return fmt.Errorf("%w: %s", ErrSymlinkPath, dir)
		}
		info, err = os.Stat(dir)
		if err != nil {
			return fmt.Errorf("stat symlinked directory %s: %w", dir, err)
		}
	}
	if !info.IsDir() {
		return fmt.Errorf("%s is not a directory", dir)
	}
	if rejectSymlink {
		if st, ok := info.Sys().(*syscall.Stat_t); ok {
			uid := os.Geteuid()
			if int64(st.Uid) != int64(uid) {
				return fmt.Errorf("directory %s is owned by uid %d, expected %d", dir, st.Uid, uid)
			}
		}
	}
	if !isSymlink && info.Mode().Perm() != mode {
		if chErr := os.Chmod(dir, mode); chErr != nil {
			return fmt.Errorf("chmod %s: %w", dir, chErr)
		}
	}
	return nil
}

func (m *Manager) ensureStateIsolatedFromConfig() error {
	if strings.TrimSpace(m.paths.StateDir) == "" {
		return errors.New("state directory is empty")
	}
	if strings.TrimSpace(m.paths.ConfigDir) == "" {
		return nil
	}
	stateCanon, err := canonicalDirPath(m.paths.StateDir)
	if err != nil {
		return fmt.Errorf("resolve state directory %q: %w", m.paths.StateDir, err)
	}
	cfgCanon, err := canonicalDirPath(m.paths.ConfigDir)
	if err != nil {
		return fmt.Errorf("resolve config directory %q: %w", m.paths.ConfigDir, err)
	}
	if pathsOverlap(cfgCanon, stateCanon) {
		return fmt.Errorf("%w: state_dir %q must not overlap config_dir %q", ErrInvalidConfig, stateCanon, cfgCanon)
	}
	return nil
}

func canonicalDirPath(dir string) (string, error) {
	abs, err := filepath.Abs(strings.TrimSpace(dir))
	if err != nil {
		return "", err
	}
	var tail []string
	cur := abs
	for {
		resolved, evalErr := filepath.EvalSymlinks(cur)
		if evalErr == nil {
			parts := append([]string{resolved}, tail...)
			return filepath.Join(parts...), nil
		}
		if !errors.Is(evalErr, os.ErrNotExist) {
			return "", evalErr
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return abs, nil
		}
		tail = append([]string{filepath.Base(cur)}, tail...)
		cur = parent
	}
}

func pathsOverlap(a, b string) bool {
	return isSameOrSubpath(a, b) || isSameOrSubpath(b, a)
}

func isSameOrSubpath(base, target string) bool {
	rel, err := filepath.Rel(base, target)
	if err != nil {
		return false
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)))
}

func readRegularFile(path string, rejectSymlink bool) ([]byte, error) {
	if rejectSymlink {
		cleanPath := filepath.Clean(path)
		fd, err := unix.Open(cleanPath, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
		if err != nil {
			if errors.Is(err, unix.ELOOP) {
				return nil, fmt.Errorf("%w: %s", ErrSymlinkPath, path)
			}
			if errors.Is(err, unix.ENOENT) {
				return nil, fmt.Errorf("open %s: %w", path, os.ErrNotExist)
			}
			return nil, fmt.Errorf("open %s: %w", path, err)
		}
		if fd < 0 {
			return nil, fmt.Errorf("invalid fd %d opening %s", fd, path)
		}
		f := os.NewFile(uintptr(fd), cleanPath)
		defer func() { _ = f.Close() }()

		info, err := f.Stat()
		if err != nil {
			return nil, fmt.Errorf("stat %s: %w", path, err)
		}
		if !info.Mode().IsRegular() {
			return nil, fmt.Errorf("%s is not a regular file", path)
		}
		return io.ReadAll(f)
	}

	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s is not a regular file", path)
	}
	// #nosec G304 -- path is resolved inside Manager from validated config Paths.
	return os.ReadFile(filepath.Clean(path))
}

func (m *Manager) atomicWriteFile(dir, targetName string, data []byte, dirPerm, perm os.FileMode, rejectSymlink bool) error {
	if err := ensureSecureDir(dir, dirPerm, rejectSymlink); err != nil {
		return err
	}

	targetPath := filepath.Join(dir, targetName)
	if rejectSymlink {
		if info, err := os.Lstat(targetPath); err == nil {
			if info.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf("%w: %s", ErrSymlinkPath, targetPath)
			}
			if !info.Mode().IsRegular() {
				return fmt.Errorf("%s is not a regular file", targetPath)
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("lstat %s: %w", targetPath, err)
		}
	}

	tmpPath, err := newTempSiblingPath(dir, targetName)
	if err != nil {
		return err
	}

	// INV-SEC-01: Create directly with 0600 (never 0644 + chmod) and enforce via fd chmod before writing.
	// #nosec G304 -- tmpPath is constructed inside verified dir with random suffix.
	f, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, perm)
	if err != nil {
		return fmt.Errorf("create temp file %s: %w", tmpPath, err)
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if err := f.Chmod(perm); err != nil {
		_ = f.Close()
		return fmt.Errorf("chmod temp file %s: %w", tmpPath, err)
	}

	if err := writeFull(f, data); err != nil {
		_ = f.Close()
		return fmt.Errorf("write temp file %s: %w", tmpPath, err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return fmt.Errorf("sync temp file %s: %w", tmpPath, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close temp file %s: %w", tmpPath, err)
	}

	if err := os.Rename(tmpPath, targetPath); err != nil {
		return fmt.Errorf("rename %s -> %s: %w", tmpPath, targetPath, err)
	}
	cleanup = false

	if m != nil && m.beforeSyncDirAfterRenameHook != nil {
		if err := m.beforeSyncDirAfterRenameHook(targetName); err != nil {
			return err
		}
	}

	return syncDir(dir)
}

func atomicWriteSymlink(dir, targetName, symlinkTarget string, dirPerm os.FileMode) error {
	if err := ensureSecureDir(dir, dirPerm, false); err != nil {
		return err
	}

	tmpPath, err := newTempSiblingPath(dir, targetName)
	if err != nil {
		return err
	}
	if err := os.Symlink(symlinkTarget, tmpPath); err != nil {
		return fmt.Errorf("create temp symlink %s: %w", tmpPath, err)
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	targetPath := filepath.Join(dir, targetName)
	if err := os.Rename(tmpPath, targetPath); err != nil {
		return fmt.Errorf("rename symlink %s -> %s: %w", tmpPath, targetPath, err)
	}
	cleanup = false

	return syncDir(dir)
}

func newTempSiblingPath(dir, targetName string) (string, error) {
	var rnd [12]byte
	if _, err := rand.Read(rnd[:]); err != nil {
		return "", fmt.Errorf("generate temp suffix: %w", err)
	}
	return filepath.Join(dir, fmt.Sprintf(".tmp-%s-%s", targetName, hex.EncodeToString(rnd[:]))), nil
}

func writeFull(f *os.File, data []byte) error {
	for len(data) > 0 {
		n, err := f.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return errors.New("short zero-byte write")
		}
		data = data[n:]
	}
	return nil
}

func syncDir(dir string) error {
	// #nosec G304 -- dir is a verified config/state directory path.
	d, err := os.Open(filepath.Clean(dir))
	if err != nil {
		return fmt.Errorf("open dir %s for fsync: %w", dir, err)
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	return errors.Join(syncErr, closeErr)
}
