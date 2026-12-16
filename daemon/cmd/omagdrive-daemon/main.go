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
	"sync"
	"syscall"
	"time"

	"golang.org/x/oauth2"
	"golang.org/x/sys/unix"

	"github.com/devmarkpro/omagrive/daemon/internal/auth"
	"github.com/devmarkpro/omagrive/daemon/internal/cache"
	"github.com/devmarkpro/omagrive/daemon/internal/config"
	"github.com/devmarkpro/omagrive/daemon/internal/drive"
	"github.com/devmarkpro/omagrive/daemon/internal/fetch"
	omafs "github.com/devmarkpro/omagrive/daemon/internal/fs"
	"github.com/devmarkpro/omagrive/daemon/internal/store"
	"github.com/devmarkpro/omagrive/daemon/internal/syncer"
	"github.com/devmarkpro/omagrive/daemon/internal/version"
)

const maxCredentialsFileBytes int64 = 1 << 20 // 1 MiB

type daemonHooks struct {
	endpoint                oauth2.Endpoint
	driveEndpoint           string
	httpClient              *http.Client
	browserOpener           auth.BrowserOpener
	timeout                 time.Duration
	accessFlushPeriod       time.Duration
	uploadDebounce          time.Duration
	offlineBase             time.Duration
	initialCrawlRetryBase   time.Duration
	initialCrawlRetryMax    time.Duration
	cacheLimitBytes         int64
	diskGuard               *cache.DiskGuard
	onMounted               func(mountpoint string)
	onStoreReady            func(st *store.Store)
	onCacheReady            func(ev *cache.Evictor, hy *cache.Hydrator)
	onPinManagerReady       func(pm *cache.PinManager)
	onUploaderReady         func(up *syncer.Uploader)
	onInitialCrawlDone      func(drive.CrawlResult, error)
	onInitialCrawlRetryWait func(delay time.Duration, err error)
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
		_, _ = fmt.Fprintln(stderr, "omagdrive-daemon: context must not be nil")
		return 1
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

	if err := runDaemon(ctx, cfgMgr, logger, hooks); err != nil {
		logger.Error("omagdrive daemon exited with error", "error", err)
		_, _ = fmt.Fprintf(stderr, "omagdrive-daemon: %s\n", config.RedactString(err.Error()))
		return 1
	}
	return 0
}

func newShutdownContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 20*time.Second)
}

func runDaemon(ctx context.Context, cfgMgr *config.Manager, logger *slog.Logger, hooks *daemonHooks) error {
	if ctx == nil {
		return errors.New("daemon: context must not be nil")
	}

	creds, err := cfgMgr.LoadCredentials()
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return errors.New("not signed in to Google Drive; run: omagdrive-daemon --login --credentials-file <path>")
		}
		return fmt.Errorf("load OAuth credentials: %s", scrubErr(err))
	}
	if strings.TrimSpace(creds.ClientID) == "" || strings.TrimSpace(creds.ClientSecret) == "" {
		return errors.New("stored OAuth credentials are incomplete; run: omagdrive-daemon --login --credentials-file <path>")
	}

	tok, err := cfgMgr.LoadToken()
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return errors.New("no Google Drive OAuth token found; run: omagdrive-daemon --login")
		}
		return fmt.Errorf("load OAuth token: %s", scrubErr(err, creds.ClientSecret))
	}

	cfg, err := cfgMgr.LoadConfig()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	cfgAccountID := strings.TrimSpace(cfg.AccountID)
	tokAccountID := strings.TrimSpace(tok.AccountID)
	if cfgAccountID != "" && tokAccountID != "" && cfgAccountID != tokAccountID {
		return fmt.Errorf("%w: config account_id %q does not match token account_id %q (run omagdrive-daemon --login)", auth.ErrAccountMismatch, cfgAccountID, tokAccountID)
	}
	accountID := cfgAccountID
	if accountID == "" {
		accountID = tokAccountID
	}
	if err := config.ValidateAccountID(accountID); err != nil {
		return fmt.Errorf("missing or invalid account_id (run omagdrive-daemon --login): %w", err)
	}

	paths := cfgMgr.Paths()
	accountDir, err := paths.AccountDataDir(accountID)
	if err != nil {
		return err
	}
	if _, err := ensureSecureStateDir(accountDir); err != nil {
		return fmt.Errorf("prepare account data directory: %w", err)
	}
	unlockAccount, err := acquireAccountLock(accountDir)
	if err != nil {
		return err
	}
	defer unlockAccount()

	dbPath, err := paths.IndexDBPath(accountID)
	if err != nil {
		return err
	}
	blobsDir, err := paths.BlobsDir(accountID)
	if err != nil {
		return err
	}
	trashDir, err := paths.TrashDir(accountID)
	if err != nil {
		return err
	}

	st, err := store.Open(dbPath)
	if err != nil {
		return fmt.Errorf("open index database: %w", err)
	}
	closedStore := false
	closeStore := func() error {
		if closedStore {
			return nil
		}
		closedStore = true
		return st.Close()
	}
	defer func() {
		if !closedStore {
			_ = st.Close()
		}
	}()

	blobs, err := store.NewBlobStore(blobsDir, st)
	if err != nil {
		return fmt.Errorf("initialize blob store: %w", err)
	}
	if err := blobs.Reconcile(ctx); err != nil {
		return fmt.Errorf("reconcile blob store: %w", err)
	}
	if _, err := st.ReconcileDirtyUploadQueue(ctx); err != nil {
		return fmt.Errorf("reconcile dirty upload queue: %w", err)
	}
	if hooks != nil && hooks.onStoreReady != nil {
		hooks.onStoreReady(st)
	}

	var (
		endpoint                oauth2.Endpoint
		driveEndpoint           string
		httpClient              *http.Client
		accessFlushPeriod       time.Duration
		uploadDebounce          time.Duration
		retryBase               = 5 * time.Second
		retryMax                = 60 * time.Second
		cacheLimit              = cfg.CacheLimitBytes
		diskGuard               *cache.DiskGuard
		onMounted               func(string)
		onCacheReady            func(*cache.Evictor, *cache.Hydrator)
		onPinManagerReady       func(*cache.PinManager)
		onUploaderReady         func(*syncer.Uploader)
		onInitialCrawlDone      func(drive.CrawlResult, error)
		onInitialCrawlRetryWait func(time.Duration, error)
		offlineBase             time.Duration
	)
	if hooks != nil {
		endpoint = hooks.endpoint
		driveEndpoint = hooks.driveEndpoint
		httpClient = hooks.httpClient
		accessFlushPeriod = hooks.accessFlushPeriod
		uploadDebounce = hooks.uploadDebounce
		offlineBase = hooks.offlineBase
		diskGuard = hooks.diskGuard
		if hooks.cacheLimitBytes > 0 {
			cacheLimit = hooks.cacheLimitBytes
		}
		if hooks.initialCrawlRetryBase > 0 {
			retryBase = hooks.initialCrawlRetryBase
		}
		if hooks.initialCrawlRetryMax > 0 {
			retryMax = hooks.initialCrawlRetryMax
		}
		if retryMax < retryBase {
			retryMax = retryBase
		}
		onMounted = hooks.onMounted
		onCacheReady = hooks.onCacheReady
		onPinManagerReady = hooks.onPinManagerReady
		onUploaderReady = hooks.onUploaderReady
		onInitialCrawlDone = hooks.onInitialCrawlDone
		onInitialCrawlRetryWait = hooks.onInitialCrawlRetryWait
	}
	if cacheLimit < 0 {
		cacheLimit = config.DefaultConfig().CacheLimitBytes
	}

	pts, err := auth.NewPersistentTokenSource(auth.TokenSourceOptions{
		ConfigManager:     cfgMgr,
		Endpoint:          endpoint,
		HTTPClient:        httpClient,
		Logger:            logger,
		ExpectedAccountID: accountID,
		OnAuthError: func(authErr error) {
			logger.Warn("google drive authentication requires re-login", "error", scrubErr(authErr, creds.ClientSecret, tok.AccessToken, tok.RefreshToken))
		},
	})
	if err != nil {
		return fmt.Errorf("initialize token source: %s", scrubErr(err, creds.ClientSecret, tok.AccessToken, tok.RefreshToken))
	}

	var baseRT http.RoundTripper
	if httpClient != nil {
		baseRT = httpClient.Transport
	}
	driveHTTP := drive.NewHTTPClient(pts, baseRT)
	var offlineTracker *drive.OfflineTracker
	if offlineBase > 0 {
		offlineTracker = drive.NewOfflineTracker(drive.OfflineOptions{Base: offlineBase})
	}
	cl, err := drive.NewClient(ctx, drive.ClientOptions{
		HTTPClient: driveHTTP,
		Endpoint:   driveEndpoint,
		Offline:    offlineTracker,
		Logger:     logger,
	})
	if err != nil {
		return fmt.Errorf("initialize drive client: %s", scrubErr(err, creds.ClientSecret, tok.AccessToken, tok.RefreshToken))
	}

	if diskGuard == nil {
		diskGuard = cache.NewDiskGuard(cache.DiskGuardOptions{})
	}
	evictor, err := cache.NewEvictor(cache.EvictorOptions{
		Store:      st,
		Blobs:      blobs,
		LimitBytes: cacheLimit,
		Logger:     logger,
	})
	if err != nil {
		return fmt.Errorf("initialize cache evictor: %w", err)
	}
	defer evictor.Stop()

	fetcher, err := fetch.NewFetcher(fetch.Options{
		Store:      st,
		Blobs:      blobs,
		Downloader: cl,
		OnChunkWritten: func(nodeID, chunkIdx int64) {
			evictor.Trigger(cache.ChunkRef{NodeID: nodeID, ChunkIndex: chunkIdx})
		},
		Logger: logger,
	})
	if err != nil {
		return fmt.Errorf("initialize chunk fetcher: %w", err)
	}
	closedFetcher := false
	closeFetcher := func() {
		if !closedFetcher {
			closedFetcher = true
			fetcher.Close()
		}
	}
	defer closeFetcher()

	hydrator, err := cache.NewHydrator(cache.HydratorOptions{
		Store:            st,
		Blobs:            blobs,
		Fetcher:          fetcher,
		BlobsDir:         blobsDir,
		DiskGuard:        diskGuard,
		OfflineRetryBase: offlineBase,
		Logger:           logger,
	})
	if err != nil {
		return fmt.Errorf("initialize pin hydrator: %w", err)
	}
	defer hydrator.Stop()

	pinMgr, err := cache.NewPinManager(cache.PinManagerOptions{
		Store:     st,
		Blobs:     blobs,
		Hydrator:  hydrator,
		Evictor:   evictor,
		DiskGuard: diskGuard,
		BlobsDir:  blobsDir,
		Logger:    logger,
	})
	if err != nil {
		return fmt.Errorf("initialize pin manager: %w", err)
	}

	uploader, err := syncer.NewUploader(syncer.UploaderOptions{
		Store:    st,
		Blobs:    blobs,
		Drive:    cl,
		Evictor:  evictor,
		Hydrator: hydrator,
		Offline:  cl.OfflineTracker(),
		OnAuthError: func(authErr error) {
			logger.Warn("upload paused pending re-authentication", "error", scrubErr(authErr, creds.ClientSecret, tok.AccessToken, tok.RefreshToken))
		},
		Logger: logger,
	})
	if err != nil {
		return fmt.Errorf("initialize uploader: %w", err)
	}
	defer uploader.Stop()

	syncState, err := st.GetSyncState(ctx)
	if err != nil {
		return fmt.Errorf("read sync state: %w", err)
	}

	if err := evictor.Start(ctx); err != nil {
		return fmt.Errorf("start cache evictor: %w", err)
	}
	if err := hydrator.Start(ctx); err != nil {
		return fmt.Errorf("start pin hydrator: %w", err)
	}
	if syncState.StartPageToken == "" {
		uploader.SetCrawlBlocked(true)
	}
	if err := uploader.Start(ctx); err != nil {
		return fmt.Errorf("start uploader: %w", err)
	}

	mountedFS, err := omafs.Mount(ctx, omafs.MountOptions{
		Mountpoint:          paths.MountDir,
		Store:               st,
		Reader:              fetcher,
		Blobs:               blobs,
		Hydrator:            fetcher,
		HandleTracker:       evictor,
		UploadNotifier:      uploader,
		MoveObserver:        pinMoveObserver{pm: pinMgr},
		TrashDir:            trashDir,
		UploadDebounce:      uploadDebounce,
		AccessFlushInterval: accessFlushPeriod,
		Logger:              logger,
	})
	if err != nil {
		return fmt.Errorf("mount Google Drive: %w", err)
	}
	logger.Info("mounted Google Drive", "mountpoint", mountedFS.Mountpoint(), "account_id", accountID)
	if onMounted != nil {
		onMounted(mountedFS.Mountpoint())
	}
	if onCacheReady != nil {
		onCacheReady(evictor, hydrator)
	}
	if onPinManagerReady != nil {
		onPinManagerReady(pinMgr)
	}
	if onUploaderReady != nil {
		onUploaderReady(uploader)
	}
	hydrator.Notify()
	uploader.Notify()

	crawlCtx, cancelCrawl := context.WithCancel(ctx)
	defer cancelCrawl()
	var crawlWG sync.WaitGroup
	if syncState.StartPageToken == "" {
		crawlWG.Add(1)
		go func() {
			defer crawlWG.Done()
			runInitialCrawlLoop(
				crawlCtx, cl, st, hydrator, uploader, logger, retryBase, retryMax,
				onInitialCrawlDone, onInitialCrawlRetryWait, creds.ClientSecret, tok.AccessToken, tok.RefreshToken,
			)
		}()
	}

	<-ctx.Done()
	cancelCrawl()
	crawlWG.Wait()
	uploader.Stop()
	hydrator.Stop()
	closeFetcher()
	evictor.Stop()

	shutdownCtx, shutdownCancel := newShutdownContext()
	defer shutdownCancel()
	unmountErr := mountedFS.Unmount(shutdownCtx)
	closeErr := closeStore()
	return errors.Join(unmountErr, closeErr)
}

func runInitialCrawlLoop(
	ctx context.Context,
	cl *drive.Client,
	st *store.Store,
	hydrator *cache.Hydrator,
	uploader *syncer.Uploader,
	logger *slog.Logger,
	retryBase, retryMax time.Duration,
	onDone func(drive.CrawlResult, error),
	onRetryWait func(time.Duration, error),
	secrets ...string,
) {
	delay := retryBase
	for {
		res, crawlErr := drive.InitialCrawl(ctx, cl, st)
		if crawlErr == nil {
			logger.Info("initial drive crawl completed", "inserted", res.Inserted, "discarded_orphans", res.DiscardedOrphans)
			if uploader != nil {
				uploader.SetCrawlBlocked(false)
			}
			if hydrator != nil {
				hydrator.Notify()
			}
			if onDone != nil {
				onDone(res, nil)
			}
			return
		}
		if ctx.Err() != nil {
			return
		}
		if errors.Is(crawlErr, auth.ErrAuthRequired) || errors.Is(crawlErr, auth.ErrAccountMismatch) {
			logger.Warn("initial drive crawl aborted due to authentication error", "error", scrubErr(crawlErr, secrets...))
			if onDone != nil {
				onDone(res, crawlErr)
			}
			return
		}
		logger.Warn("initial drive crawl failed; retrying", "retry_in", delay, "error", scrubErr(crawlErr, secrets...))
		if onRetryWait != nil {
			onRetryWait(delay, crawlErr)
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		delay = min(delay*2, retryMax)
	}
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

var errAccountLocked = errors.New("account daemon lock already held")

func acquireProcessLock(dir, lockName, role string, busyErr error) (func(), error) {
	cleanDir, err := ensureSecureStateDir(dir)
	if err != nil {
		return nil, err
	}
	lockPath := filepath.Join(cleanDir, lockName)
	// #nosec G304 -- lockPath is fixed inside verified 0700 non-symlink directory with O_NOFOLLOW.
	fd, err := unix.Open(lockPath, unix.O_CREAT|unix.O_RDWR|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open %s lock %q: %w", role, lockPath, err)
	}
	if fd < 0 {
		return nil, fmt.Errorf("open %s lock %q: invalid file descriptor", role, lockPath)
	}
	f := os.NewFile(uintptr(fd), lockPath)

	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("stat %s lock %q: %w", role, lockPath, err)
	}
	if !info.Mode().IsRegular() {
		_ = f.Close()
		return nil, fmt.Errorf("%s lock %q must be a regular file", role, lockPath)
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EAGAIN) {
			return nil, fmt.Errorf("%w: another %s process holds %s", busyErr, role, lockPath)
		}
		return nil, fmt.Errorf("lock %s file %q: %w", role, lockPath, err)
	}
	var releaseOnce sync.Once
	return func() {
		releaseOnce.Do(func() {
			_ = f.Close()
		})
	}, nil
}

func acquireLoginLock(stateDir string) (func(), error) {
	return acquireProcessLock(stateDir, ".login.lock", "login", auth.ErrFlowInProgress)
}

func acquireAccountLock(accountDir string) (func(), error) {
	return acquireProcessLock(accountDir, ".daemon.lock", "daemon", errAccountLocked)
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

type pinMoveObserver struct {
	pm *cache.PinManager
}

func (p pinMoveObserver) OnNodeMoved(ctx context.Context, nodeID int64, wasEffectivelyPinned bool) error {
	if p.pm == nil {
		return nil
	}
	_, err := p.pm.HandleNodeMoved(ctx, nodeID, wasEffectivelyPinned)
	return err
}
