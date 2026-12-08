package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"golang.org/x/oauth2"
	"golang.org/x/sys/unix"

	"github.com/devmarkpro/omagrive/daemon/internal/auth"
	"github.com/devmarkpro/omagrive/daemon/internal/config"
	"github.com/devmarkpro/omagrive/daemon/internal/drive"
	"github.com/devmarkpro/omagrive/daemon/internal/version"
)

const maxCredentialsFileBytes int64 = 1 << 20 // 1 MiB

type daemonHooks struct {
	endpoint      oauth2.Endpoint
	driveEndpoint string
	httpClient    *http.Client
	browserOpener auth.BrowserOpener
	timeout       time.Duration
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr, nil))
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer, hooks *daemonHooks) int {
	if stdout == nil {
		stdout = io.Discard
	}
	if stderr == nil {
		stderr = io.Discard
	}
	if ctx == nil {
		ctx = context.Background()
	}

	fs := flag.NewFlagSet("omagdrive-daemon", flag.ContinueOnError)
	fs.SetOutput(stderr)

	showVersion := fs.Bool("version", false, "print daemon version and exit")
	login := fs.Bool("login", false, "run interactive Google Drive OAuth2 sign-in")
	credsFile := fs.String("credentials-file", "", "path to Google Cloud Desktop OAuth client JSON file (use with --login)")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() > 0 {
		_, _ = fmt.Fprintf(stderr, "omagdrive-daemon: unexpected positional arguments: %v\n", fs.Args())
		return 2
	}

	if *showVersion {
		_, _ = fmt.Fprintf(stdout, "omagdrive-daemon %s\n", version.Version)
		return 0
	}

	if strings.TrimSpace(*credsFile) != "" && !*login {
		_, _ = fmt.Fprintln(stderr, "omagdrive-daemon: --credentials-file requires --login")
		return 2
	}

	paths, err := config.ResolvePaths()
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "omagdrive-daemon: resolve paths: %s\n", config.RedactString(err.Error()))
		return 1
	}
	cfgMgr := config.NewManager(paths)

	logLevel := slog.LevelInfo
	if cfg, cfgErr := cfgMgr.LoadConfig(); cfgErr == nil {
		logLevel = parseLogLevel(cfg.LogLevel)
	}
	logger := config.NewTextLogger(stderr, logLevel)

	if *login {
		if err := runLogin(ctx, cfgMgr, strings.TrimSpace(*credsFile), stdout, logger, hooks); err != nil {
			logger.Error("google drive login failed", "error", err)
			_, _ = fmt.Fprintf(stderr, "omagdrive-daemon: login failed: %s\n", config.RedactString(err.Error()))
			return 1
		}
		return 0
	}

	_, _ = fmt.Fprintln(stderr, "omagdrive-daemon: FUSE mount and background sync land in M1.3; use --login for OAuth2 sign-in or --version")
	return 1
}

func runLogin(
	ctx context.Context,
	cfgMgr *config.Manager,
	credsFile string,
	stdout io.Writer,
	logger *slog.Logger,
	hooks *daemonHooks,
) error {
	unlockLogin, err := acquireLoginLock(cfgMgr.Paths().StateDir)
	if err != nil {
		return err
	}
	defer unlockLogin()

	var (
		importedSecret string
		pendingCreds   *config.Credentials
	)
	if credsFile != "" {
		creds, loadErr := loadCredentialsFile(credsFile)
		if loadErr != nil {
			return loadErr
		}
		importedSecret = creds.ClientSecret
		pendingCreds = &creds
		logger.Info("validated OAuth client credentials from import file", "client_id", creds.ClientID)
	} else if _, err := cfgMgr.LoadCredentials(); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return errors.New("no OAuth client credentials found in state directory; pass --login --credentials-file <path>")
		}
		return fmt.Errorf("load OAuth client credentials: %s", scrubErr(err, importedSecret))
	}

	var (
		endpoint      oauth2.Endpoint
		driveEndpoint string
		httpClient    *http.Client
		timeout       time.Duration
		opener        auth.BrowserOpener
	)
	if hooks != nil {
		endpoint = hooks.endpoint
		driveEndpoint = hooks.driveEndpoint
		httpClient = hooks.httpClient
		timeout = hooks.timeout
		opener = hooks.browserOpener
	}
	if opener == nil {
		opener = func(openCtx context.Context, authURL string) error {
			if err := auth.OpenBrowser(openCtx, authURL); err != nil && openCtx.Err() == nil {
				logger.Warn("could not launch browser automatically; open the printed authorization URL manually", "error", err)
			}
			return nil
		}
	}

	fm, err := auth.NewFlowManager(auth.FlowOptions{
		ConfigManager: cfgMgr,
		Credentials:   pendingCreds,
		Endpoint:      endpoint,
		HTTPClient:    httpClient,
		Timeout:       timeout,
		Logger:        logger,
		BrowserOpener: opener,
		OnAuthURL: func(authURL string) {
			_, _ = fmt.Fprintln(stdout, "Google Cloud OAuth setup:")
			_, _ = fmt.Fprintln(stdout, "  Ensure your Google Cloud OAuth consent screen is set to \"In production\"")
			_, _ = fmt.Fprintln(stdout, "  so personal Gmail refresh tokens do not expire after 7 days.")
			_, _ = fmt.Fprintln(stdout, "")
			_, _ = fmt.Fprintln(stdout, "Opening default browser for Google Drive authorization...")
			_, _ = fmt.Fprintf(stdout, "If the browser does not open automatically, visit:\n  %s\n", authURL)
		},
		AccountResolver: func(resolveCtx context.Context, ts oauth2.TokenSource) (auth.AccountInfo, error) {
			var base http.RoundTripper
			if httpClient != nil {
				base = httpClient.Transport
			}
			driveHTTP := drive.NewHTTPClient(ts, base)
			cl, clErr := drive.NewClient(resolveCtx, drive.ClientOptions{
				HTTPClient: driveHTTP,
				Endpoint:   driveEndpoint,
				Logger:     logger,
			})
			if clErr != nil {
				return auth.AccountInfo{}, clErr
			}
			return cl.GetAbout(resolveCtx)
		},
	})
	if err != nil {
		return fmt.Errorf("initialize OAuth flow: %s", scrubErr(err, importedSecret))
	}

	acct, err := fm.Start(ctx)
	if err != nil {
		return fmt.Errorf("%s", scrubErr(err, importedSecret))
	}

	if acct.Email != "" {
		_, _ = fmt.Fprintf(stdout, "Signed in to Google Drive as %s (account_id: %s)\n", acct.Email, acct.AccountID)
	} else {
		_, _ = fmt.Fprintf(stdout, "Signed in to Google Drive (account_id: %s)\n", acct.AccountID)
	}
	return nil
}

func ensureSecureStateDir(stateDir string) (string, error) {
	trimmed := strings.TrimSpace(stateDir)
	if trimmed == "" {
		return "", errors.New("state directory must not be empty")
	}
	cleanDir := filepath.Clean(trimmed)
	if mkErr := os.MkdirAll(filepath.Dir(cleanDir), 0o700); mkErr != nil {
		return "", fmt.Errorf("create state parent directory: %w", mkErr)
	}
	if mkErr := os.Mkdir(cleanDir, 0o700); mkErr != nil && !errors.Is(mkErr, os.ErrExist) {
		return "", fmt.Errorf("create state directory %q: %w", cleanDir, mkErr)
	}
	info, err := os.Lstat(cleanDir)
	if err != nil {
		return "", fmt.Errorf("stat state directory %q: %w", cleanDir, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return "", fmt.Errorf("state directory %q must not be a symlink", cleanDir)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("state directory %q is not a directory", cleanDir)
	}
	if st, ok := info.Sys().(*syscall.Stat_t); ok {
		uid := os.Geteuid()
		if uid < 0 || int64(st.Uid) != int64(uid) {
			return "", fmt.Errorf("state directory %q is owned by uid %d, expected %d", cleanDir, st.Uid, uid)
		}
	}
	if perm := info.Mode().Perm(); perm != 0o700 {
		// #nosec G302 -- cleanDir is a verified directory requiring owner rwx (0700) with zero group/other bits.
		if err := os.Chmod(cleanDir, 0o700); err != nil {
			return "", fmt.Errorf("chmod state directory %q: %w", cleanDir, err)
		}
	}
	return cleanDir, nil
}

func acquireLoginLock(stateDir string) (func(), error) {
	cleanDir, err := ensureSecureStateDir(stateDir)
	if err != nil {
		return nil, err
	}
	lockPath := filepath.Join(cleanDir, ".login.lock")
	// #nosec G304 -- lockPath is fixed inside verified 0700 non-symlink StateDir with O_NOFOLLOW.
	fd, err := unix.Open(lockPath, unix.O_CREAT|unix.O_RDWR|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open login lock %q: %w", lockPath, err)
	}
	if fd < 0 {
		return nil, fmt.Errorf("open login lock %q: invalid file descriptor", lockPath)
	}
	f := os.NewFile(uintptr(fd), lockPath)

	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("stat login lock %q: %w", lockPath, err)
	}
	if !info.Mode().IsRegular() {
		_ = f.Close()
		return nil, fmt.Errorf("login lock %q must be a regular file", lockPath)
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EAGAIN) {
			return nil, fmt.Errorf("%w: another login process holds %s", auth.ErrFlowInProgress, lockPath)
		}
		return nil, fmt.Errorf("lock login file %q: %w", lockPath, err)
	}
	return func() {
		_ = f.Close()
	}, nil
}

func loadCredentialsFile(path string) (config.Credentials, error) {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return config.Credentials{}, errors.New("credentials file path must not be empty")
	}
	cleanPath := filepath.Clean(trimmed)

	// #nosec G304 -- cleanPath is explicitly provided by the user via --credentials-file for one-time OAuth client import.
	fd, err := unix.Open(cleanPath, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return config.Credentials{}, fmt.Errorf("open credentials file %q: %w", cleanPath, err)
	}
	if fd < 0 {
		return config.Credentials{}, fmt.Errorf("open credentials file %q: invalid file descriptor", cleanPath)
	}
	f := os.NewFile(uintptr(fd), cleanPath)
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil {
		return config.Credentials{}, fmt.Errorf("stat credentials file %q: %w", cleanPath, err)
	}
	if !info.Mode().IsRegular() {
		return config.Credentials{}, fmt.Errorf("credentials file %q must be a regular file", cleanPath)
	}
	if info.Size() > maxCredentialsFileBytes {
		return config.Credentials{}, fmt.Errorf("credentials file %q exceeds %d bytes", cleanPath, maxCredentialsFileBytes)
	}

	data, err := io.ReadAll(io.LimitReader(f, maxCredentialsFileBytes+1))
	if err != nil {
		return config.Credentials{}, fmt.Errorf("read credentials file %q: %w", cleanPath, err)
	}
	if int64(len(data)) > maxCredentialsFileBytes {
		return config.Credentials{}, fmt.Errorf("credentials file %q exceeds %d bytes", cleanPath, maxCredentialsFileBytes)
	}
	return parseCredentialsJSON(data)
}

func parseCredentialsJSON(data []byte) (config.Credentials, error) {
	type credentialsEnvelope struct {
		ClientID     string              `json:"client_id"`
		ClientSecret string              `json:"client_secret"`
		Installed    *config.Credentials `json:"installed"`
		Web          *config.Credentials `json:"web"`
	}

	var env credentialsEnvelope
	if err := json.Unmarshal(data, &env); err != nil {
		return config.Credentials{}, errors.New("parse credentials JSON: invalid JSON payload")
	}

	var creds config.Credentials
	switch {
	case env.Installed != nil:
		creds = *env.Installed
	case strings.TrimSpace(env.ClientID) != "" || strings.TrimSpace(env.ClientSecret) != "":
		creds = config.Credentials{
			ClientID:     env.ClientID,
			ClientSecret: env.ClientSecret,
		}
	case env.Web != nil:
		return config.Credentials{}, errors.New("credentials JSON defines a 'web' client; Google Cloud Desktop ('installed') credentials are required")
	default:
		return config.Credentials{}, errors.New("credentials JSON missing client_id/client_secret or 'installed' section")
	}

	creds.ClientID = strings.TrimSpace(creds.ClientID)
	creds.ClientSecret = strings.TrimSpace(creds.ClientSecret)
	if creds.ClientID == "" || creds.ClientSecret == "" {
		return config.Credentials{}, errors.New("credentials JSON must contain non-empty client_id and client_secret")
	}
	return creds, nil
}

func parseLogLevel(level string) slog.Level {
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

func scrubErr(err error, secrets ...string) string {
	if err == nil {
		return ""
	}
	out := err.Error()
	for _, s := range secrets {
		if s != "" {
			out = strings.ReplaceAll(out, s, config.RedactedValue)
		}
	}
	return config.RedactString(out)
}
