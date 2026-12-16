package drive

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"google.golang.org/api/drive/v3"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"

	"github.com/devmarkpro/omagrive/daemon/internal/auth"
	"github.com/devmarkpro/omagrive/daemon/internal/config"
)

const (
	// DefaultDownloadBaseURL is the production base URL for Drive v3 media Range reads.
	DefaultDownloadBaseURL = "https://www.googleapis.com"
	// MaxDownloadRangeBytes caps the byte span accepted by a single DownloadRange call.
	MaxDownloadRangeBytes int64 = 64 * 1024 * 1024
	// DefaultRangeAttemptTimeout bounds a single Drive HTTP attempt including body read.
	DefaultRangeAttemptTimeout = 60 * time.Second
	// DefaultUploadChunkAttemptTimeout bounds a single resumable upload chunk PUT attempt.
	DefaultUploadChunkAttemptTimeout = 5 * time.Minute

	listPageSize     int64 = 1000
	maxErrorBodyRead int64 = 64 * 1024
)

// ErrRevisionMismatch indicates remote Drive metadata or revision changed during download.
var ErrRevisionMismatch = errors.New("remote file revision changed during download")

type bodyErrTrackerKey struct{}

type bodyErrTracker struct {
	mu      sync.Mutex
	hop     uint64
	readErr error
}

func (t *bodyErrTracker) beginHop() uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.hop++
	t.readErr = nil
	return t.hop
}

func (t *bodyErrTracker) record(hop uint64, err error) {
	if err == nil || errors.Is(err, io.EOF) {
		return
	}
	t.mu.Lock()
	if hop == t.hop && t.readErr == nil {
		t.readErr = err
	}
	t.mu.Unlock()
}

func (t *bodyErrTracker) err() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.readErr
}

type trackingReadCloser struct {
	rc      io.ReadCloser
	tracker *bodyErrTracker
	hop     uint64
}

func (r *trackingReadCloser) Read(p []byte) (int, error) {
	n, err := r.rc.Read(p)
	if err != nil {
		r.tracker.record(r.hop, err)
	}
	return n, err
}

func (r *trackingReadCloser) Close() error {
	return r.rc.Close()
}

type bodyErrorTrackingTransport struct {
	base http.RoundTripper
}

func (t *bodyErrorTrackingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	tracker, _ := req.Context().Value(bodyErrTrackerKey{}).(*bodyErrTracker)
	var hop uint64
	if tracker != nil {
		hop = tracker.beginHop()
	}
	resp, err := t.base.RoundTrip(req)
	if err != nil || resp == nil || resp.Body == nil {
		return resp, err
	}
	if tracker != nil && !isClientHandledRedirect(req, resp) {
		resp.Body = &trackingReadCloser{
			rc:      resp.Body,
			tracker: tracker,
			hop:     hop,
		}
	}
	return resp, nil
}

func isClientHandledRedirect(req *http.Request, resp *http.Response) bool {
	if resp == nil || resp.Header.Get("Location") == "" {
		return false
	}
	switch resp.StatusCode {
	case http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther:
		return true
	case http.StatusTemporaryRedirect, http.StatusPermanentRedirect:
		return req == nil || req.GetBody != nil || req.Body == nil || req.Body == http.NoBody || req.ContentLength == 0
	default:
		return false
	}
}

// RemoteFile holds normalized Google Drive v3 file metadata used across sync/crawl.
type RemoteFile struct {
	ID                        string
	Name                      string
	MimeType                  string
	Size                      int64
	ModifiedTimeUnixNano      int64
	Parents                   []string
	Trashed                   bool
	WebViewLink               string
	MD5Checksum               string
	HeadRevisionID            string
	CanEdit                   bool
	CanDownload               bool
	CanTrash                  bool
	ShortcutTargetID          string
	ShortcutTargetMime        string
	ShortcutTargetResourceKey string
}

// FileListPage holds one paginated Drive files.list response.
type FileListPage struct {
	Files         []RemoteFile
	NextPageToken string
}

// ClientOptions configures a Drive API v3 Client.
type ClientOptions struct {
	HTTPClient                *http.Client
	Endpoint                  string
	DownloadBaseURL           string
	Pacer                     *Pacer
	Offline                   *OfflineTracker
	Logger                    *slog.Logger
	RangeAttemptTimeout       time.Duration
	UploadChunkAttemptTimeout time.Duration
}

// Client wraps Google Drive API v3 metadata calls and bounded HTTP Range downloads
// with token-bucket pacing and sticky offline backoff (INV-DATA-01, INV-FUSE-03).
type Client struct {
	svc                       *drive.Service
	httpClient                *http.Client
	downloadBaseURL           string
	pacer                     *Pacer
	offline                   *OfflineTracker
	logger                    *slog.Logger
	rangeAttemptTimeout       time.Duration
	uploadChunkAttemptTimeout time.Duration
}

// NewClient initializes a Drive v3 Client using option.WithHTTPClient (and optional
// test Endpoint override). Permanent delete APIs are never used (INV-DATA-01).
func NewClient(ctx context.Context, opts ClientOptions) (*Client, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	hc := opts.HTTPClient
	if hc == nil {
		hc = NewHTTPClient(nil, nil)
	}
	hcCopy := *hc
	if hcCopy.Transport == nil {
		hcCopy.Transport = http.DefaultTransport
	}
	hcCopy.Transport = &bodyErrorTrackingTransport{base: hcCopy.Transport}
	hc = &hcCopy

	pacer := opts.Pacer
	if pacer == nil {
		pacer = NewPacer(PacerOptions{})
	}
	offline := opts.Offline
	if offline == nil {
		offline = NewOfflineTracker(OfflineOptions{})
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, config.NewLoggerOptions(slog.LevelInfo)))
	}
	rangeAttemptTimeout := opts.RangeAttemptTimeout
	if rangeAttemptTimeout <= 0 {
		rangeAttemptTimeout = DefaultRangeAttemptTimeout
	}
	uploadChunkAttemptTimeout := opts.UploadChunkAttemptTimeout
	if uploadChunkAttemptTimeout <= 0 {
		uploadChunkAttemptTimeout = DefaultUploadChunkAttemptTimeout
	}

	svcOpts := []option.ClientOption{option.WithHTTPClient(hc)}
	downloadBase := strings.TrimSpace(opts.DownloadBaseURL)

	if ep := strings.TrimSpace(opts.Endpoint); ep != "" {
		u, err := validateDriveEndpointURL(ep)
		if err != nil {
			return nil, fmt.Errorf("invalid Drive endpoint: %w", err)
		}
		svcOpts = append(svcOpts, option.WithEndpoint(normalizeServiceEndpoint(u)))
		if downloadBase == "" {
			downloadBase = normalizeDownloadBase(u)
		}
	}
	if downloadBase == "" {
		downloadBase = DefaultDownloadBaseURL
	} else {
		u, err := validateDriveEndpointURL(downloadBase)
		if err != nil {
			return nil, fmt.Errorf("invalid DownloadBaseURL: %w", err)
		}
		downloadBase = normalizeDownloadBase(u)
	}

	svc, err := drive.NewService(ctx, svcOpts...)
	if err != nil {
		return nil, fmt.Errorf("create drive service: %w", err)
	}

	return &Client{
		svc:                       svc,
		httpClient:                hc,
		downloadBaseURL:           downloadBase,
		pacer:                     pacer,
		offline:                   offline,
		logger:                    logger,
		rangeAttemptTimeout:       rangeAttemptTimeout,
		uploadChunkAttemptTimeout: uploadChunkAttemptTimeout,
	}, nil
}

// OfflineTracker returns the client's sticky offline backoff coordinator.
func (c *Client) OfflineTracker() *OfflineTracker {
	return c.offline
}

// GetAbout returns the authenticated user's permissionId and email address.
func (c *Client) GetAbout(ctx context.Context) (auth.AccountInfo, error) {
	var about *drive.About
	if err := c.doAPI(ctx, func(callCtx context.Context) error {
		resp, err := c.svc.About.Get().
			Context(callCtx).
			Fields("user(permissionId,emailAddress)").
			Do()
		if err != nil {
			return err
		}
		about = resp
		return nil
	}); err != nil {
		return auth.AccountInfo{}, fmt.Errorf("drive about.get: %w", err)
	}
	if about == nil || about.User == nil {
		return auth.AccountInfo{}, errors.New("drive about.get returned missing user")
	}
	accountID := strings.TrimSpace(about.User.PermissionId)
	if err := config.ValidateAccountID(accountID); err != nil {
		return auth.AccountInfo{}, fmt.Errorf("drive about.get permissionId: %w", err)
	}
	return auth.AccountInfo{
		AccountID: accountID,
		Email:     strings.TrimSpace(about.User.EmailAddress),
	}, nil
}

// GetStartPageToken fetches the starting changes page token for My Drive.
func (c *Client) GetStartPageToken(ctx context.Context) (string, error) {
	var tok *drive.StartPageToken
	if err := c.doAPI(ctx, func(callCtx context.Context) error {
		resp, err := c.svc.Changes.GetStartPageToken().
			Context(callCtx).
			SupportsAllDrives(false).
			Do()
		if err != nil {
			return err
		}
		tok = resp
		return nil
	}); err != nil {
		return "", fmt.Errorf("drive changes.getStartPageToken: %w", err)
	}
	if tok == nil || strings.TrimSpace(tok.StartPageToken) == "" {
		return "", errors.New("drive changes.getStartPageToken returned empty token")
	}
	return tok.StartPageToken, nil
}

// GetRootID resolves the opaque Google Drive folder ID for My Drive ("root").
func (c *Client) GetRootID(ctx context.Context) (string, error) {
	var f *drive.File
	if err := c.doAPI(ctx, func(callCtx context.Context) error {
		resp, err := c.svc.Files.Get("root").
			Context(callCtx).
			Fields("id").
			Do()
		if err != nil {
			return err
		}
		f = resp
		return nil
	}); err != nil {
		return "", fmt.Errorf("drive files.get(root): %w", err)
	}
	if f == nil || strings.TrimSpace(f.Id) == "" {
		return "", errors.New("drive files.get(root) returned empty id")
	}
	return f.Id, nil
}

// GetFileMetadata fetches minimal version, size, and trashed metadata for one Drive file.
func (c *Client) GetFileMetadata(ctx context.Context, driveID string) (RemoteFile, error) {
	return c.getFileWithFields(ctx, "get file metadata", driveID, "id,size,md5Checksum,headRevisionId,trashed")
}

func (c *Client) getFileWithFields(ctx context.Context, opName, driveID, fields string) (RemoteFile, error) {
	if ctx == nil {
		return RemoteFile{}, fmt.Errorf("%s: context must not be nil", opName)
	}
	cleanID := strings.TrimSpace(driveID)
	if cleanID == "" || cleanID == "." || cleanID == ".." || strings.ContainsRune(cleanID, '/') {
		return RemoteFile{}, fmt.Errorf("%s: invalid driveID %q", opName, driveID)
	}

	var df *drive.File
	if err := c.doAPI(ctx, func(callCtx context.Context) error {
		resp, err := c.svc.Files.Get(cleanID).
			Fields(googleapi.Field(fields)).
			SupportsAllDrives(false).
			Context(callCtx).
			Do()
		if err != nil {
			return err
		}
		df = resp
		return nil
	}); err != nil {
		return RemoteFile{}, fmt.Errorf("drive files.get(%q): %w", cleanID, err)
	}
	if df == nil {
		return RemoteFile{}, fmt.Errorf("drive files.get(%q) returned empty file", cleanID)
	}
	return convertDriveFile(df), nil
}

// VerifyFileVersion fails closed unless remote Drive metadata still matches the
// expected revision, MD5, size, and untrashed state (PRRT_kwDOWJSxyM7BA76K).
func (c *Client) VerifyFileVersion(ctx context.Context, driveID, expectedRevisionID, expectedMD5 string, expectedSize int64) error {
	if ctx == nil {
		return errors.New("verify file version: context must not be nil")
	}
	if strings.TrimSpace(expectedRevisionID) == "" && strings.TrimSpace(expectedMD5) == "" {
		return fmt.Errorf("%w: missing both expected revision ID and MD5", ErrRevisionMismatch)
	}
	meta, err := c.GetFileMetadata(ctx, driveID)
	if err != nil {
		return err
	}
	if meta.Trashed {
		return fmt.Errorf("%w: remote file %q is trashed", ErrRevisionMismatch, driveID)
	}
	if meta.Size != expectedSize {
		return fmt.Errorf("%w: remote size %d != expected %d", ErrRevisionMismatch, meta.Size, expectedSize)
	}
	if expectedRevisionID != "" {
		if meta.HeadRevisionID != expectedRevisionID {
			return fmt.Errorf("%w: remote headRevisionId %q != expected %q", ErrRevisionMismatch, meta.HeadRevisionID, expectedRevisionID)
		}
	} else if meta.HeadRevisionID != "" {
		return fmt.Errorf("%w: unexpected remote headRevisionId %q", ErrRevisionMismatch, meta.HeadRevisionID)
	}
	if expectedMD5 != "" && meta.MD5Checksum != expectedMD5 {
		return fmt.Errorf("%w: remote md5Checksum %q != expected %q", ErrRevisionMismatch, meta.MD5Checksum, expectedMD5)
	}
	return nil
}

const listFilesFields = "nextPageToken, files(id, name, mimeType, size, modifiedTime, parents, trashed, webViewLink, md5Checksum, headRevisionId, capabilities(canEdit, canDownload, canTrash), shortcutDetails(targetId, targetMimeType, targetResourceKey))"

// ListMyDrivePage fetches one page of non-trashed My Drive metadata items.
func (c *Client) ListMyDrivePage(ctx context.Context, pageToken string) (*FileListPage, error) {
	return c.listFilesPage(ctx, "trashed = false", pageToken, false, "drive files.list")
}

// ListFolderChildrenPage fetches one page of active non-trashed direct children
// under folderDriveID (used to resync children on directory-overwrite conflict).
func (c *Client) ListFolderChildrenPage(ctx context.Context, folderDriveID, pageToken string) (*FileListPage, error) {
	if ctx == nil {
		return nil, errors.New("list folder children: context must not be nil")
	}
	cleanID, err := validateDriveIDArg("list folder children", folderDriveID)
	if err != nil {
		return nil, err
	}
	escaped := strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(cleanID)
	query := fmt.Sprintf("'%s' in parents and trashed = false", escaped)
	return c.listFilesPage(ctx, query, pageToken, true, fmt.Sprintf("drive files.list children(%q)", cleanID))
}

func (c *Client) listFilesPage(ctx context.Context, query, pageToken string, singleDrive bool, label string) (*FileListPage, error) {
	var list *drive.FileList
	if err := c.doAPI(ctx, func(callCtx context.Context) error {
		call := c.svc.Files.List().
			Context(callCtx).
			Q(query).
			Spaces("drive").
			PageSize(listPageSize).
			Fields(listFilesFields)
		if singleDrive {
			call = call.SupportsAllDrives(false).IncludeItemsFromAllDrives(false)
		}
		if pageToken != "" {
			call = call.PageToken(pageToken)
		}
		resp, err := call.Do()
		if err != nil {
			return err
		}
		list = resp
		return nil
	}); err != nil {
		return nil, fmt.Errorf("%s: %w", label, err)
	}
	if list == nil {
		return &FileListPage{}, nil
	}

	out := &FileListPage{
		Files:         make([]RemoteFile, 0, len(list.Files)),
		NextPageToken: list.NextPageToken,
	}
	for _, df := range list.Files {
		if df == nil {
			continue
		}
		out.Files = append(out.Files, convertDriveFile(df))
	}
	return out, nil
}

// DownloadRange fetches inclusive byte range [start, end] for driveID using
// bounded Range reads, sticky offline backoff, and pacer retry classification.
func (c *Client) DownloadRange(ctx context.Context, driveID string, start, end int64) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cleanID := strings.TrimSpace(driveID)
	if cleanID == "" || cleanID == "." || cleanID == ".." || strings.ContainsRune(cleanID, '/') {
		return nil, fmt.Errorf("download range: invalid driveID %q", driveID)
	}
	if start < 0 || end < start {
		return nil, fmt.Errorf("download range: invalid byte range %d-%d", start, end)
	}
	if end-start >= MaxDownloadRangeBytes {
		return nil, fmt.Errorf("download range: requested span %d-%d exceeds max %d bytes", start, end, MaxDownloadRangeBytes)
	}

	reqURL := c.downloadBaseURL + "/drive/v3/files/" + url.PathEscape(cleanID) + "?alt=media"
	if _, err := validateDriveEndpointURL(reqURL); err != nil {
		return nil, fmt.Errorf("download range: invalid target URL: %w", err)
	}
	rangeHeader := fmt.Sprintf("bytes=%d-%d", start, end)
	wantMax := end - start + 1

	var result []byte
	if err := c.retryLoop(ctx, func() (bool, time.Duration, error) {
		data, retryable, retryAfter, err := c.downloadRangeAttempt(ctx, cleanID, reqURL, rangeHeader, start, end, wantMax)
		if err == nil {
			result = data
		}
		return retryable, retryAfter, err
	}); err != nil {
		return nil, err
	}
	return result, nil
}

func (c *Client) prepareAttempt(ctx context.Context) (attemptCtx context.Context, cancel context.CancelFunc, attemptGen uint64, releaseProbe func(), err error) {
	return c.prepareAttemptWithTimeout(ctx, c.rangeAttemptTimeout)
}

func (c *Client) prepareAttemptWithTimeout(ctx context.Context, timeout time.Duration) (attemptCtx context.Context, cancel context.CancelFunc, attemptGen uint64, releaseProbe func(), err error) {
	if timeout <= 0 {
		timeout = c.rangeAttemptTimeout
	}
	if allowed, retryIn := c.offline.Allow(); !allowed {
		return nil, nil, 0, nil, fmt.Errorf("%w (retry in %s)", ErrOffline, retryIn.Round(time.Millisecond))
	}
	if waitErr := c.pacer.Wait(ctx); waitErr != nil {
		return nil, nil, 0, nil, waitErr
	}
	allowed, retryIn, attemptGen, releaseProbe := c.offline.AcquireProbe()
	if !allowed {
		return nil, nil, 0, nil, fmt.Errorf("%w (retry in %s)", ErrOffline, retryIn.Round(time.Millisecond))
	}
	attemptCtx, cancel = context.WithTimeout(ctx, timeout)
	return attemptCtx, cancel, attemptGen, releaseProbe, nil
}

func (c *Client) classifyBodyReadError(
	ctx, attemptCtx context.Context,
	cleanID, action string,
	attemptGen uint64,
	readErr error,
	recordOnOther bool,
) error {
	if errors.Is(ctx.Err(), context.Canceled) {
		return context.Canceled
	}
	if (attemptCtx.Err() != nil && ctx.Err() == nil) || IsNetworkError(readErr) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
		backoff := c.offline.RecordNetworkFailure()
		c.logger.Warn(action, "drive_id", cleanID, "backoff", backoff)
		return fmt.Errorf("%w: %w", ErrOffline, readErr)
	}
	if recordOnOther {
		c.offline.RecordSuccess(attemptGen)
	}
	return readErr
}

func (c *Client) downloadRangeAttempt(
	ctx context.Context,
	cleanID, reqURL, rangeHeader string,
	start, end, wantMax int64,
) (data []byte, retryable bool, retryAfter time.Duration, err error) {
	attemptCtx, cancelAttempt, attemptGen, releaseProbe, prepErr := c.prepareAttempt(ctx)
	if prepErr != nil {
		return nil, false, 0, prepErr
	}
	defer releaseProbe()
	defer cancelAttempt()

	req, err := http.NewRequestWithContext(attemptCtx, http.MethodGet, reqURL, nil)
	if err != nil {
		return nil, false, 0, fmt.Errorf("download range: build request: %w", err)
	}
	req.Header.Set("Range", rangeHeader)

	// #nosec G704 -- reqURL is built from validated downloadBaseURL and url.PathEscape(cleanID).
	resp, err := c.httpClient.Do(req)
	if err != nil {
		if errors.Is(err, auth.ErrAuthRequired) || auth.IsInvalidGrant(err) {
			return nil, false, 0, fmt.Errorf("%w", auth.ErrAuthRequired)
		}
		if errors.Is(ctx.Err(), context.Canceled) || (errors.Is(err, context.Canceled) && ctx.Err() != nil) {
			return nil, false, 0, context.Canceled
		}
		if IsNetworkError(err) || errors.Is(ctx.Err(), context.DeadlineExceeded) || (attemptCtx.Err() != nil && ctx.Err() == nil) {
			backoff := c.offline.RecordNetworkFailure()
			c.logger.Warn("drive range request offline", "drive_id", cleanID, "backoff", backoff)
			return nil, false, 0, fmt.Errorf("%w: %s", ErrOffline, config.RedactString(err.Error()))
		}
		return nil, false, 0, fmt.Errorf("download range %q: %s", cleanID, config.RedactString(err.Error()))
	}
	defer func() { _ = resp.Body.Close() }()

	switch resp.StatusCode {
	case http.StatusPartialContent:
		body, readErr := readPartialRangeBody(resp, start, end)
		if readErr != nil {
			return nil, false, 0, c.classifyBodyReadError(ctx, attemptCtx, cleanID, "drive range body read offline", attemptGen, readErr, true)
		}
		c.offline.RecordSuccess(attemptGen)
		return body, false, 0, nil

	case http.StatusOK:
		body, readErr := readFullOKRangeSlice(resp, start, wantMax)
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				if errors.Is(ctx.Err(), context.Canceled) {
					return nil, false, 0, context.Canceled
				}
				c.offline.RecordSuccess(attemptGen)
				return nil, false, 0, readErr
			}
			return nil, false, 0, c.classifyBodyReadError(ctx, attemptCtx, cleanID, "drive 200 range body read offline", attemptGen, readErr, true)
		}
		c.offline.RecordSuccess(attemptGen)
		return body, false, 0, nil

	case http.StatusRequestedRangeNotSatisfiable:
		if _, drainErr := io.Copy(io.Discard, io.LimitReader(resp.Body, maxErrorBodyRead)); drainErr != nil {
			wrapped := fmt.Errorf("read HTTP %d error body: %w", resp.StatusCode, drainErr)
			return nil, false, 0, c.classifyBodyReadError(ctx, attemptCtx, cleanID, "drive 416 error body read offline", attemptGen, wrapped, false)
		}
		c.offline.RecordSuccess(attemptGen)
		return nil, false, 0, fmt.Errorf("download range %d-%d: %w", start, end, io.EOF)

	default:
		errBody, readErr := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyRead))
		if readErr != nil {
			wrapped := fmt.Errorf("read HTTP %d error body: %w", resp.StatusCode, readErr)
			return nil, false, 0, c.classifyBodyReadError(ctx, attemptCtx, cleanID, "drive HTTP error body read offline", attemptGen, wrapped, false)
		}
		c.offline.RecordSuccess(attemptGen)

		reasons, msg := ParseDriveErrorBody(errBody)
		canRetry, after, mappedErr := classifyHTTPStatus(resp.StatusCode, reasons, resp.Header.Get("Retry-After"), msg, c.pacer.now())
		return nil, canRetry, after, mappedErr
	}
}

func (c *Client) doAPI(ctx context.Context, fn func(context.Context) error) error {
	return c.doAPIWithTimeout(ctx, c.rangeAttemptTimeout, fn)
}

func (c *Client) doAPIWithTimeout(ctx context.Context, timeout time.Duration, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	return c.retryLoop(ctx, func() (bool, time.Duration, error) {
		return c.doAPIAttemptWithTimeout(ctx, timeout, fn)
	})
}

func (c *Client) retryLoop(ctx context.Context, attemptFn func() (bool, time.Duration, error)) error {
	for attempt := 0; ; attempt++ {
		retryable, retryAfter, err := attemptFn()
		if err == nil {
			return nil
		}
		if !retryable || attempt >= c.pacer.maxRetries {
			return err
		}
		delay := c.pacer.nextDelay(attempt, retryAfter)
		if sleepErr := c.pacer.sleep(ctx, delay); sleepErr != nil {
			return sleepErr
		}
	}
}

func (c *Client) doAPIAttemptWithTimeout(ctx context.Context, timeout time.Duration, fn func(context.Context) error) (retryable bool, retryAfter time.Duration, err error) {
	attemptCtx, cancelAttempt, attemptGen, releaseProbe, prepErr := c.prepareAttemptWithTimeout(ctx, timeout)
	if prepErr != nil {
		return false, 0, prepErr
	}
	defer releaseProbe()
	defer cancelAttempt()

	tracker := &bodyErrTracker{}
	trackedCtx := context.WithValue(attemptCtx, bodyErrTrackerKey{}, tracker)

	callErr := fn(trackedCtx)
	bodyErr := tracker.err()

	if errors.Is(ctx.Err(), context.Canceled) ||
		(callErr != nil && errors.Is(callErr, context.Canceled) && ctx.Err() != nil) ||
		(bodyErr != nil && errors.Is(bodyErr, context.Canceled) && ctx.Err() != nil) {
		return false, 0, context.Canceled
	}
	if callErr == nil && bodyErr == nil {
		c.offline.RecordSuccess(attemptGen)
		return false, 0, nil
	}
	if errors.Is(callErr, auth.ErrAuthRequired) || auth.IsInvalidGrant(callErr) {
		return false, 0, fmt.Errorf("%w", auth.ErrAuthRequired)
	}
	if bodyErr != nil || IsNetworkError(callErr) || errors.Is(ctx.Err(), context.DeadlineExceeded) || (attemptCtx.Err() != nil && ctx.Err() == nil) {
		cause := callErr
		if bodyErr != nil {
			cause = bodyErr
		} else if attemptCtx.Err() != nil && ctx.Err() == nil {
			cause = attemptCtx.Err()
		}
		backoff := c.offline.RecordNetworkFailure()
		c.logger.Warn("drive API request offline", "backoff", backoff)
		return false, 0, fmt.Errorf("%w: %s", ErrOffline, config.RedactString(cause.Error()))
	}

	var gErr *googleapi.Error
	if errors.As(callErr, &gErr) {
		c.offline.RecordSuccess(attemptGen)
		canRetry, after, mapped := c.pacer.ClassifyError(callErr)
		return canRetry, after, mapped
	}

	return false, 0, fmt.Errorf("google drive request failed: %s", config.RedactString(callErr.Error()))
}

func convertDriveFile(df *drive.File) RemoteFile {
	var mtimeNano int64
	if df.ModifiedTime != "" {
		if t, err := time.Parse(time.RFC3339Nano, df.ModifiedTime); err == nil {
			mtimeNano = t.UnixNano()
		}
	}
	size := df.Size
	if size < 0 {
		size = 0
	}
	parents := make([]string, len(df.Parents))
	copy(parents, df.Parents)

	var canEdit, canDownload, canTrash bool
	if df.Capabilities != nil {
		canEdit = df.Capabilities.CanEdit
		canDownload = df.Capabilities.CanDownload
		canTrash = df.Capabilities.CanTrash
	}
	var targetID, targetMime, targetResourceKey string
	if df.ShortcutDetails != nil {
		targetID = df.ShortcutDetails.TargetId
		targetMime = df.ShortcutDetails.TargetMimeType
		targetResourceKey = df.ShortcutDetails.TargetResourceKey
	}
	return RemoteFile{
		ID:                        df.Id,
		Name:                      df.Name,
		MimeType:                  df.MimeType,
		Size:                      size,
		ModifiedTimeUnixNano:      mtimeNano,
		Parents:                   parents,
		Trashed:                   df.Trashed,
		WebViewLink:               df.WebViewLink,
		MD5Checksum:               df.Md5Checksum,
		HeadRevisionID:            df.HeadRevisionId,
		CanEdit:                   canEdit,
		CanDownload:               canDownload,
		CanTrash:                  canTrash,
		ShortcutTargetID:          targetID,
		ShortcutTargetMime:        targetMime,
		ShortcutTargetResourceKey: targetResourceKey,
	}
}

func readPartialRangeBody(resp *http.Response, reqStart, reqEnd int64) ([]byte, error) {
	expectedLen, err := parseContentRangeExpectedLen(resp.Header.Get("Content-Range"), reqStart, reqEnd)
	if err != nil {
		return nil, err
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, expectedLen+1))
	if err != nil {
		return nil, fmt.Errorf("read 206 partial content: %w", err)
	}
	if int64(len(data)) > expectedLen {
		return nil, fmt.Errorf("206 response exceeded Content-Range length %d", expectedLen)
	}
	if int64(len(data)) < expectedLen {
		return nil, fmt.Errorf("206 response truncated (got %d of %d bytes): %w", len(data), expectedLen, io.ErrUnexpectedEOF)
	}
	return data, nil
}

func readFullOKRangeSlice(resp *http.Response, start, wantMax int64) ([]byte, error) {
	if start > 0 {
		skipped, err := io.CopyN(io.Discard, resp.Body, start)
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, fmt.Errorf("skip leading bytes for range offset %d: %w", start, err)
		}
		if errors.Is(err, io.EOF) || skipped < start {
			return nil, fmt.Errorf("download range offset %d beyond EOF: %w", start, io.EOF)
		}
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, wantMax))
	if err != nil {
		return nil, fmt.Errorf("read 200 range slice: %w", err)
	}
	if resp.ContentLength >= 0 {
		if resp.ContentLength <= start && len(data) == 0 {
			return nil, fmt.Errorf("download range offset %d beyond Content-Length %d: %w", start, resp.ContentLength, io.EOF)
		}
		expectedRemaining := min(resp.ContentLength-start, wantMax)
		if expectedRemaining > 0 && int64(len(data)) < expectedRemaining {
			return nil, fmt.Errorf("200 response truncated (got %d of %d bytes): %w", len(data), expectedRemaining, io.ErrUnexpectedEOF)
		}
	} else if len(data) == 0 {
		return nil, fmt.Errorf("download range offset %d at/beyond EOF: %w", start, io.EOF)
	}
	return data, nil
}

func parseContentRangeExpectedLen(header string, reqStart, reqEnd int64) (int64, error) {
	trimmed := strings.TrimSpace(header)
	if len(trimmed) < len("bytes ")+3 || !strings.EqualFold(trimmed[:len("bytes ")], "bytes ") {
		return 0, fmt.Errorf("invalid or missing Content-Range header %q", header)
	}
	spec := strings.TrimSpace(trimmed[len("bytes "):])
	rangePart, totalPart, ok := strings.Cut(spec, "/")
	if !ok {
		return 0, fmt.Errorf("invalid Content-Range header %q", header)
	}
	startStr, endStr, ok := strings.Cut(rangePart, "-")
	if !ok {
		return 0, fmt.Errorf("invalid Content-Range span %q", header)
	}
	respStart, err := strconv.ParseInt(strings.TrimSpace(startStr), 10, 64)
	if err != nil || respStart < 0 {
		return 0, fmt.Errorf("invalid Content-Range start in %q", header)
	}
	respEnd, err := strconv.ParseInt(strings.TrimSpace(endStr), 10, 64)
	if err != nil || respEnd < respStart {
		return 0, fmt.Errorf("invalid Content-Range end in %q", header)
	}
	if respStart != reqStart {
		return 0, fmt.Errorf("Content-Range start %d does not match requested %d", respStart, reqStart)
	}
	if respEnd > reqEnd {
		return 0, fmt.Errorf("Content-Range end %d exceeds requested %d", respEnd, reqEnd)
	}
	if totalStr := strings.TrimSpace(totalPart); totalStr != "*" {
		totalSize, totalErr := strconv.ParseInt(totalStr, 10, 64)
		if totalErr != nil || totalSize <= respEnd {
			return 0, fmt.Errorf("invalid Content-Range total size in %q", header)
		}
	}
	expectedLen := respEnd - respStart + 1
	if expectedLen <= 0 || expectedLen > MaxDownloadRangeBytes {
		return 0, fmt.Errorf("Content-Range length %d out of bounds", expectedLen)
	}
	return expectedLen, nil
}

func validateDriveEndpointURL(raw string) (*url.URL, error) {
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
	if u.Host == "" || u.Hostname() == "" || u.User != nil {
		return nil, errors.New("URL must have a valid host without userinfo")
	}
	if u.Scheme == "https" {
		return u, nil
	}
	if u.Scheme == "http" && isLoopbackHost(u.Hostname()) {
		return u, nil
	}
	return nil, fmt.Errorf("unsupported endpoint URL scheme %q", u.Scheme)
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func normalizeServiceEndpoint(u *url.URL) string {
	copyURL := *u
	p := strings.TrimRight(copyURL.Path, "/")
	if !strings.HasSuffix(p, "/drive/v3") {
		p += "/drive/v3"
	}
	copyURL.Path = p + "/"
	return copyURL.String()
}

func normalizeDownloadBase(u *url.URL) string {
	copyURL := *u
	p := strings.TrimRight(copyURL.Path, "/")
	p = strings.TrimSuffix(p, "/drive/v3")
	copyURL.Path = p
	copyURL.RawQuery = ""
	copyURL.Fragment = ""
	return strings.TrimRight(copyURL.String(), "/")
}
