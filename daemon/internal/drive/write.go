package drive

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"google.golang.org/api/drive/v3"
	"google.golang.org/api/googleapi"

	"github.com/devmarkpro/omagrive/daemon/internal/auth"
	"github.com/devmarkpro/omagrive/daemon/internal/config"
)

// FileMeta is an alias for RemoteFile returned by Drive write/metadata endpoints.
type FileMeta = RemoteFile

// DefaultUploadChunkSize is the default 8 MiB chunk size for Drive resumable uploads
// (an exact multiple of Drive's 256 KiB upload quantum).
const DefaultUploadChunkSize int64 = 8 * 1024 * 1024

const writeMetaFields = "id,name,mimeType,parents,size,md5Checksum,headRevisionId,modifiedTime,webViewLink,trashed,capabilities(canEdit,canDownload,canTrash)"

var (
	// ErrUploadSessionExpired indicates Drive invalidated a resumable upload URI (404/410).
	ErrUploadSessionExpired = errors.New("google drive: resumable upload session expired")
	// ErrUploadHostMismatch indicates a resumable upload URI violates origin lock (INV-SEC-02).
	ErrUploadHostMismatch = errors.New("google drive: resumable upload URI host or scheme mismatch")
)

// ResumableUploadRequest describes either a new resumable file upload or a
// content overwrite against an existing Drive file ID.
type ResumableUploadRequest struct {
	ParentDriveID  string
	DriveID        string
	PreGeneratedID string
	Name           string
	MimeType       string
	ModifiedTime   int64
	Content        io.ReadSeeker
	Size           int64
	ExistingURI    string
	ChunkSize      int64
	OnURI          func(uri string) error
}

// MetadataPatch specifies metadata fields to update atomically via files.update (INV-DATA-01).
type MetadataPatch struct {
	Name          *string
	AddParents    []string
	RemoveParents []string
	Trashed       *bool
	ModifiedTime  *int64
}

type uploadHTTPResult struct {
	statusCode int
	header     http.Header
	body       []byte
}

// IsTerminalDriveError reports whether err represents a permanent non-auth failure
// that must not be blindly retried (4xx except 401/408/429 and transient 403 rate limits).
func IsTerminalDriveError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, auth.ErrAuthRequired) ||
		errors.Is(err, auth.ErrAccountMismatch) ||
		errors.Is(err, ErrOffline) ||
		IsNetworkError(err) {
		return false
	}
	if errors.Is(err, ErrInsufficientPermissions) ||
		errors.Is(err, ErrAbusiveFile) ||
		errors.Is(err, ErrDownloadQuotaExceeded) ||
		errors.Is(err, ErrStorageQuotaExceeded) ||
		errors.Is(err, ErrUploadHostMismatch) {
		return true
	}

	var gerr *googleapi.Error
	if errors.As(err, &gerr) {
		if gerr.Code == http.StatusForbidden {
			return !hasTransient403Reason(gerr)
		}
		return gerr.Code >= 400 && gerr.Code < 500 &&
			gerr.Code != http.StatusUnauthorized &&
			gerr.Code != http.StatusRequestTimeout &&
			gerr.Code != http.StatusTooManyRequests
	}

	if code, reasons, ok := extractDriveHTTPStatusAndReasons(err.Error()); ok {
		if code == http.StatusForbidden {
			for _, r := range reasons {
				if isTransient403ReasonString(r) {
					return false
				}
			}
			return true
		}
		return code >= 400 && code < 500 &&
			code != http.StatusUnauthorized &&
			code != http.StatusRequestTimeout &&
			code != http.StatusTooManyRequests
	}
	return false
}

// IsRetryableDriveError reports whether err is a transient/network/5xx failure
// suitable for scheduled exponential backoff retry.
func IsRetryableDriveError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) ||
		errors.Is(err, auth.ErrAuthRequired) ||
		errors.Is(err, auth.ErrAccountMismatch) ||
		IsTerminalDriveError(err) {
		return false
	}
	return true
}

func hasTransient403Reason(gerr *googleapi.Error) bool {
	if gerr == nil {
		return false
	}
	for _, item := range gerr.Errors {
		if isTransient403ReasonString(item.Reason) {
			return true
		}
	}
	reasons, _ := ParseDriveErrorBody([]byte(gerr.Body))
	for _, r := range reasons {
		if isTransient403ReasonString(r) {
			return true
		}
	}
	return false
}

func extractDriveHTTPStatusAndReasons(msg string) (int, []string, bool) {
	const prefix = "google drive HTTP "
	idx := strings.Index(msg, prefix)
	if idx < 0 {
		return 0, nil, false
	}
	rest := msg[idx+len(prefix):]
	endCode := 0
	for endCode < len(rest) && rest[endCode] >= '0' && rest[endCode] <= '9' {
		endCode++
	}
	if endCode == 0 {
		return 0, nil, false
	}
	code, err := strconv.Atoi(rest[:endCode])
	if err != nil {
		return 0, nil, false
	}
	afterCode := rest[endCode:]
	var reasons []string
	if strings.HasPrefix(afterCode, " (") {
		if closeIdx := strings.IndexByte(afterCode, ')'); closeIdx > 2 {
			for _, part := range strings.Split(afterCode[2:closeIdx], ",") {
				if trimmed := strings.TrimSpace(part); trimmed != "" {
					reasons = append(reasons, trimmed)
				}
			}
		}
	}
	return code, reasons, true
}

func wrapWriteDriveError(op string, err error) error {
	if err == nil {
		return nil
	}
	if !errors.Is(err, ErrStorageQuotaExceeded) {
		_, reasons, ok := extractDriveHTTPStatusAndReasons(err.Error())
		if ok {
			for _, r := range reasons {
				if strings.EqualFold(r, "storageQuotaExceeded") {
					return fmt.Errorf("%s: %w: %w", op, ErrStorageQuotaExceeded, err)
				}
			}
		}
	}
	return fmt.Errorf("%s: %w", op, err)
}

func isTransient403ReasonString(reason string) bool {
	trimmed := strings.TrimSpace(reason)
	switch {
	case strings.EqualFold(trimmed, "rateLimitExceeded"),
		strings.EqualFold(trimmed, "userRateLimitExceeded"),
		strings.EqualFold(trimmed, "sharingRateLimitExceeded"),
		strings.EqualFold(trimmed, "quotaExceeded"),
		strings.EqualFold(trimmed, "backendError"),
		strings.EqualFold(trimmed, "internalError"):
		return true
	default:
		return false
	}
}

// GenerateFileID pre-allocates a globally unique Drive file/folder ID so
// retried folder creations can safely reconcile 409 conflicts by ID.
func (c *Client) GenerateFileID(ctx context.Context) (string, error) {
	if ctx == nil {
		return "", errors.New("generate file id: context must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	var resp *drive.GeneratedIds
	if err := c.doAPI(ctx, func(callCtx context.Context) error {
		ids, err := c.svc.Files.GenerateIds().
			Count(1).
			Space("drive").
			Fields("ids").
			Context(callCtx).
			Do()
		if err != nil {
			return err
		}
		resp = ids
		return nil
	}); err != nil {
		return "", wrapWriteDriveError("drive files.generateIds", err)
	}
	if resp == nil || len(resp.Ids) == 0 || strings.TrimSpace(resp.Ids[0]) == "" {
		return "", errors.New("drive files.generateIds returned no IDs")
	}
	return strings.TrimSpace(resp.Ids[0]), nil
}

// CreateFolder creates a Drive folder under parentDriveID (or "root" when empty),
// optionally assigning a caller-supplied pregeneratedID for idempotent retries.
func (c *Client) CreateFolder(ctx context.Context, parentDriveID, name string, modifiedTimeNano int64, pregeneratedID string) (FileMeta, error) {
	if ctx == nil {
		return FileMeta{}, errors.New("create folder: context must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return FileMeta{}, err
	}
	if name == "" {
		return FileMeta{}, errors.New("create folder: name must not be empty")
	}
	parent := strings.TrimSpace(parentDriveID)
	if parent == "" {
		parent = "root"
	}

	reqFile := &drive.File{
		Name:     name,
		MimeType: MimeTypeFolder,
		Parents:  []string{parent},
	}
	if strings.TrimSpace(pregeneratedID) != "" {
		cleanPregen, idErr := validateDriveIDArg("create folder pregenerated id", pregeneratedID)
		if idErr != nil {
			return FileMeta{}, idErr
		}
		reqFile.Id = cleanPregen
	}
	if modifiedTimeNano > 0 {
		reqFile.ModifiedTime = time.Unix(0, modifiedTimeNano).UTC().Format(time.RFC3339Nano)
	}

	var resp *drive.File
	if err := c.doAPI(ctx, func(callCtx context.Context) error {
		created, err := c.svc.Files.Create(reqFile).
			Fields(googleapi.Field(writeMetaFields)).
			SupportsAllDrives(false).
			Context(callCtx).
			Do()
		if err != nil {
			return err
		}
		resp = created
		return nil
	}); err != nil {
		return FileMeta{}, wrapWriteDriveError(fmt.Sprintf("drive files.create(folder %q)", name), err)
	}
	if resp == nil {
		return FileMeta{}, fmt.Errorf("drive files.create(folder %q) returned empty file", name)
	}
	return convertDriveFile(resp), nil
}

// CreateFileResumable creates and uploads a Drive file via Google Drive's resumable
// upload protocol, resuming from req.ExistingURI when present and valid.
func (c *Client) CreateFileResumable(ctx context.Context, req ResumableUploadRequest) (FileMeta, error) {
	if ctx == nil {
		return FileMeta{}, errors.New("create file resumable: context must not be nil")
	}
	if req.Name == "" {
		return FileMeta{}, errors.New("create file resumable: name must not be empty")
	}
	parent := strings.TrimSpace(req.ParentDriveID)
	if parent == "" {
		parent = "root"
	}
	meta := map[string]any{
		"name":    req.Name,
		"parents": []string{parent},
	}
	if req.PreGeneratedID != "" {
		cleanPregenID, err := validateDriveIDArg("create file resumable", req.PreGeneratedID)
		if err != nil {
			return FileMeta{}, err
		}
		meta["id"] = cleanPregenID
	}
	if req.MimeType != "" {
		meta["mimeType"] = req.MimeType
	}
	if req.ModifiedTime > 0 {
		meta["modifiedTime"] = time.Unix(0, req.ModifiedTime).UTC().Format(time.RFC3339Nano)
	}
	metaBytes, err := json.Marshal(meta)
	if err != nil {
		return FileMeta{}, fmt.Errorf("marshal create upload metadata: %w", err)
	}

	startURL := strings.TrimRight(c.uploadBaseURL(), "/") +
		"/upload/drive/v3/files?uploadType=resumable&supportsAllDrives=false&fields=" +
		url.QueryEscape(writeMetaFields)
	return c.runResumableUpload(ctx, http.MethodPost, startURL, metaBytes, req)
}

// UpdateFileResumable uploads new file contents for an existing Drive file ID via
// Google Drive's resumable upload protocol, resuming from req.ExistingURI when valid.
func (c *Client) UpdateFileResumable(ctx context.Context, req ResumableUploadRequest) (FileMeta, error) {
	if ctx == nil {
		return FileMeta{}, errors.New("update file resumable: context must not be nil")
	}
	cleanID, err := validateDriveIDArg("update file resumable", req.DriveID)
	if err != nil {
		return FileMeta{}, err
	}

	meta := map[string]any{}
	if req.Name != "" {
		meta["name"] = req.Name
	}
	if req.MimeType != "" {
		meta["mimeType"] = req.MimeType
	}
	if req.ModifiedTime > 0 {
		meta["modifiedTime"] = time.Unix(0, req.ModifiedTime).UTC().Format(time.RFC3339Nano)
	}
	metaBytes, err := json.Marshal(meta)
	if err != nil {
		return FileMeta{}, fmt.Errorf("marshal update upload metadata: %w", err)
	}

	startURL := strings.TrimRight(c.uploadBaseURL(), "/") +
		"/upload/drive/v3/files/" + url.PathEscape(cleanID) +
		"?uploadType=resumable&supportsAllDrives=false&fields=" +
		url.QueryEscape(writeMetaFields)
	return c.runResumableUpload(ctx, http.MethodPatch, startURL, metaBytes, req)
}

// PatchFileMetadata applies rename, parent move, mtime, or trashed=true changes via
// Drive files.update (INV-DATA-01: never calls files.delete).
func (c *Client) PatchFileMetadata(ctx context.Context, driveID string, patch MetadataPatch) (FileMeta, error) {
	if ctx == nil {
		return FileMeta{}, errors.New("patch file metadata: context must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return FileMeta{}, err
	}
	cleanID, err := validateDriveIDArg("patch file metadata", driveID)
	if err != nil {
		return FileMeta{}, err
	}

	df := &drive.File{}
	if patch.Name != nil {
		df.Name = *patch.Name
		if df.Name == "" {
			df.ForceSendFields = append(df.ForceSendFields, "Name")
		}
	}
	if patch.Trashed != nil {
		df.Trashed = *patch.Trashed
		df.ForceSendFields = append(df.ForceSendFields, "Trashed")
	}
	if patch.ModifiedTime != nil {
		df.ModifiedTime = time.Unix(0, *patch.ModifiedTime).UTC().Format(time.RFC3339Nano)
	}

	var resp *drive.File
	if err := c.doAPI(ctx, func(callCtx context.Context) error {
		call := c.svc.Files.Update(cleanID, df).
			Fields(googleapi.Field(writeMetaFields)).
			SupportsAllDrives(false).
			Context(callCtx)
		if len(patch.AddParents) > 0 {
			call = call.AddParents(strings.Join(patch.AddParents, ","))
		}
		if len(patch.RemoveParents) > 0 {
			call = call.RemoveParents(strings.Join(patch.RemoveParents, ","))
		}
		updated, err := call.Do()
		if err != nil {
			return err
		}
		resp = updated
		return nil
	}); err != nil {
		return FileMeta{}, wrapWriteDriveError(fmt.Sprintf("drive files.update(%q)", cleanID), err)
	}
	if resp == nil {
		return FileMeta{}, fmt.Errorf("drive files.update(%q) returned empty file", cleanID)
	}
	return convertDriveFile(resp), nil
}

// GetFileMeta fetches full file metadata and capabilities for a single Drive item.
func (c *Client) GetFileMeta(ctx context.Context, driveID string) (FileMeta, error) {
	return c.getFileWithFields(ctx, "get file meta", driveID, writeMetaFields)
}

// HasNonTrashedChildren checks whether folderDriveID currently has any active
// non-trashed children on Drive.
func (c *Client) HasNonTrashedChildren(ctx context.Context, folderDriveID string) (bool, error) {
	if ctx == nil {
		return false, errors.New("has non-trashed children: context must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	cleanID, err := validateDriveIDArg("has non-trashed children", folderDriveID)
	if err != nil {
		return false, err
	}

	escaped := strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(cleanID)
	query := fmt.Sprintf("'%s' in parents and trashed = false", escaped)

	seenPageTokens := make(map[string]struct{})
	pageToken := ""
	for {
		var list *drive.FileList
		token := pageToken
		if err := c.doAPI(ctx, func(callCtx context.Context) error {
			call := c.svc.Files.List().
				Q(query).
				PageSize(1).
				Fields("nextPageToken, files(id)").
				SupportsAllDrives(false).
				IncludeItemsFromAllDrives(false).
				Context(callCtx)
			if token != "" {
				call = call.PageToken(token)
			}
			resp, err := call.Do()
			if err != nil {
				return err
			}
			list = resp
			return nil
		}); err != nil {
			return false, fmt.Errorf("drive files.list children(%q): %w", cleanID, err)
		}
		if list == nil {
			return false, nil
		}
		if len(list.Files) > 0 {
			return true, nil
		}
		if list.NextPageToken == "" {
			return false, nil
		}
		if _, seen := seenPageTokens[list.NextPageToken]; seen {
			return false, fmt.Errorf("drive files.list children(%q) encountered duplicate nextPageToken %q", cleanID, list.NextPageToken)
		}
		seenPageTokens[list.NextPageToken] = struct{}{}
		pageToken = list.NextPageToken
	}
}

func validateDriveIDArg(opName, driveID string) (string, error) {
	cleanID := strings.TrimSpace(driveID)
	if cleanID == "" || cleanID == "." || cleanID == ".." || strings.ContainsRune(cleanID, '/') {
		return "", fmt.Errorf("%s: invalid driveID %q", opName, driveID)
	}
	return cleanID, nil
}

func (c *Client) uploadBaseURL() string {
	if strings.TrimSpace(c.downloadBaseURL) != "" {
		return c.downloadBaseURL
	}
	return DefaultDownloadBaseURL
}

func (c *Client) validateResumableURI(rawURI string) (string, error) {
	trimmed := strings.TrimSpace(rawURI)
	if trimmed == "" {
		return "", fmt.Errorf("%w: empty URI", ErrUploadHostMismatch)
	}
	parsed, err := url.ParseRequestURI(trimmed)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" || parsed.User != nil {
		var scheme, host string
		if parsed != nil {
			scheme = config.RedactString(parsed.Scheme)
			host = config.RedactString(parsed.Host)
		}
		return "", fmt.Errorf("%w: invalid URI (scheme=%q host=%q)", ErrUploadHostMismatch, scheme, host)
	}
	base, err := url.Parse(c.uploadBaseURL())
	if err != nil || base.Scheme == "" || base.Host == "" {
		return "", fmt.Errorf("%w: invalid client base URL", ErrUploadHostMismatch)
	}
	if !strings.EqualFold(parsed.Scheme, base.Scheme) || !strings.EqualFold(parsed.Host, base.Host) {
		return "", fmt.Errorf(
			"%w: got %s://%s want %s://%s",
			ErrUploadHostMismatch,
			config.RedactString(parsed.Scheme),
			config.RedactString(parsed.Host),
			config.RedactString(base.Scheme),
			config.RedactString(base.Host),
		)
	}
	return parsed.String(), nil
}

func (c *Client) runResumableUpload(
	ctx context.Context,
	startMethod string,
	startURL string,
	metaPayload []byte,
	req ResumableUploadRequest,
) (FileMeta, error) {
	if err := ctx.Err(); err != nil {
		return FileMeta{}, err
	}
	if req.Size < 0 {
		return FileMeta{}, fmt.Errorf("resumable upload: invalid negative size %d", req.Size)
	}
	if req.Size > 0 && req.Content == nil {
		return FileMeta{}, errors.New("resumable upload: Content must not be nil for non-empty upload")
	}

	chunkSize := req.ChunkSize
	if chunkSize <= 0 {
		chunkSize = DefaultUploadChunkSize
	}

	sessionURI := ""
	if strings.TrimSpace(req.ExistingURI) != "" {
		validated, err := c.validateResumableURI(req.ExistingURI)
		if err != nil {
			return FileMeta{}, err
		}
		sessionURI = validated
	}

	restarted := false
	for {
		var offset int64
		var completedMeta *FileMeta

		if sessionURI != "" {
			probedOffset, doneMeta, expired, err := c.probeResumableSession(ctx, sessionURI, req.Size)
			if err != nil {
				return FileMeta{}, err
			}
			if doneMeta != nil {
				return *doneMeta, nil
			}
			if expired {
				sessionURI = ""
				restarted = true
			} else {
				offset = probedOffset
			}
		}

		if sessionURI == "" {
			initiated, err := c.startResumableSession(ctx, startMethod, startURL, metaPayload, req)
			if err != nil {
				return FileMeta{}, err
			}
			if req.OnURI != nil {
				if err := req.OnURI(initiated); err != nil {
					return FileMeta{}, err
				}
			}
			sessionURI = initiated
			offset = 0
		}

		var expired bool
		var err error
		if req.Size == 0 {
			var emptyMeta FileMeta
			emptyMeta, expired, err = c.uploadEmptyResumable(ctx, sessionURI)
			if err == nil && !expired {
				completedMeta = &emptyMeta
			}
		} else {
			completedMeta, expired, err = c.uploadChunksResumable(ctx, sessionURI, req.Content, req.Size, chunkSize, offset)
		}
		if err != nil {
			return FileMeta{}, err
		}
		if expired {
			if restarted {
				return FileMeta{}, ErrUploadSessionExpired
			}
			sessionURI = ""
			restarted = true
			continue
		}
		if completedMeta != nil {
			return *completedMeta, nil
		}
	}
}

func (c *Client) startResumableSession(
	ctx context.Context,
	method string,
	startURL string,
	metaPayload []byte,
	req ResumableUploadRequest,
) (string, error) {
	if _, err := c.validateResumableURI(startURL); err != nil {
		return "", err
	}
	res, err := c.doUploadHTTP(ctx, false, c.rangeAttemptTimeout, func(callCtx context.Context) (*http.Request, error) {
		httpReq, err := http.NewRequestWithContext(callCtx, method, startURL, bytes.NewReader(metaPayload))
		if err != nil {
			return nil, err
		}
		httpReq.Header.Set("Content-Type", "application/json; charset=UTF-8")
		httpReq.Header.Set("X-Upload-Content-Length", strconv.FormatInt(req.Size, 10))
		if req.MimeType != "" {
			httpReq.Header.Set("X-Upload-Content-Type", req.MimeType)
		}
		return httpReq, nil
	})
	if err != nil {
		return "", err
	}
	loc := strings.TrimSpace(res.header.Get("Location"))
	if loc == "" {
		return "", errors.New("google drive: resumable initiation returned empty Location header")
	}
	return c.validateResumableURI(loc)
}

// ProbeResumableUpload queries a persisted Drive resumable session URI for
// completion or expiration while enforcing the upload host/scheme origin lock.
func (c *Client) ProbeResumableUpload(ctx context.Context, sessionURI string, totalSize int64) (*FileMeta, bool, error) {
	if ctx == nil {
		return nil, false, errors.New("probe resumable upload: context must not be nil")
	}
	if totalSize < 0 {
		return nil, false, fmt.Errorf("probe resumable upload: invalid negative size %d", totalSize)
	}
	validated, err := c.validateResumableURI(sessionURI)
	if err != nil {
		return nil, false, err
	}
	_, doneMeta, expired, err := c.probeResumableSession(ctx, validated, totalSize)
	return doneMeta, expired, err
}

func (c *Client) probeResumableSession(ctx context.Context, sessionURI string, totalSize int64) (int64, *FileMeta, bool, error) {
	res, err := c.doUploadHTTP(ctx, true, c.rangeAttemptTimeout, func(callCtx context.Context) (*http.Request, error) {
		httpReq, err := http.NewRequestWithContext(callCtx, http.MethodPut, sessionURI, nil)
		if err != nil {
			return nil, err
		}
		httpReq.ContentLength = 0
		httpReq.Header.Set("Content-Length", "0")
		httpReq.Header.Set("Content-Range", fmt.Sprintf("bytes */%d", totalSize))
		return httpReq, nil
	})
	if err != nil {
		return 0, nil, false, err
	}
	if res.statusCode == http.StatusNotFound || res.statusCode == http.StatusGone {
		return 0, nil, true, nil
	}
	if res.statusCode == http.StatusOK || res.statusCode == http.StatusCreated {
		meta, decErr := decodeDriveFileBody(res.body)
		if decErr != nil {
			return 0, nil, false, decErr
		}
		return totalSize, &meta, false, nil
	}
	if res.statusCode == http.StatusPermanentRedirect {
		off, parseErr := parseUploadRangeHeader(res.header.Get("Range"))
		if parseErr != nil {
			return 0, nil, false, parseErr
		}
		return off, nil, false, nil
	}
	return 0, nil, false, fmt.Errorf("unexpected probe status %d", res.statusCode)
}

func (c *Client) uploadEmptyResumable(ctx context.Context, sessionURI string) (FileMeta, bool, error) {
	res, err := c.doUploadHTTP(ctx, true, c.rangeAttemptTimeout, func(callCtx context.Context) (*http.Request, error) {
		httpReq, err := http.NewRequestWithContext(callCtx, http.MethodPut, sessionURI, nil)
		if err != nil {
			return nil, err
		}
		httpReq.ContentLength = 0
		httpReq.Header.Set("Content-Length", "0")
		return httpReq, nil
	})
	if err != nil {
		return FileMeta{}, false, err
	}
	if res.statusCode == http.StatusNotFound || res.statusCode == http.StatusGone {
		return FileMeta{}, true, nil
	}
	if res.statusCode != http.StatusOK && res.statusCode != http.StatusCreated {
		return FileMeta{}, false, fmt.Errorf("unexpected empty resumable status %d", res.statusCode)
	}
	meta, err := decodeDriveFileBody(res.body)
	return meta, false, err
}

func (c *Client) uploadChunksResumable(
	ctx context.Context,
	sessionURI string,
	content io.ReadSeeker,
	totalSize int64,
	chunkSize int64,
	offset int64,
) (*FileMeta, bool, error) {
	if offset >= totalSize {
		_, doneMeta, expired, err := c.probeResumableSession(ctx, sessionURI, totalSize)
		if err != nil {
			return nil, false, err
		}
		if expired {
			return nil, true, nil
		}
		if doneMeta != nil {
			return doneMeta, false, nil
		}
		offset = 0
	}

	chunkTimeout := c.uploadChunkAttemptTimeout
	if chunkTimeout <= 0 {
		chunkTimeout = DefaultUploadChunkAttemptTimeout
	}

	highWaterOffset := offset
	attempt := 0
	for offset < totalSize {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		partLen := min(chunkSize, totalSize-offset)
		if _, err := content.Seek(offset, io.SeekStart); err != nil {
			return nil, false, fmt.Errorf("seek upload content to %d: %w", offset, err)
		}
		chunkBytes := make([]byte, partLen)
		if _, err := io.ReadFull(content, chunkBytes); err != nil {
			return nil, false, fmt.Errorf("read upload chunk [%d..%d): %w", offset, offset+partLen, err)
		}
		endByte := offset + partLen - 1

		res, retryable, retryAfter, err := c.doUploadHTTPOneAttempt(ctx, true, chunkTimeout, func(callCtx context.Context) (*http.Request, error) {
			httpReq, err := http.NewRequestWithContext(callCtx, http.MethodPut, sessionURI, bytes.NewReader(chunkBytes))
			if err != nil {
				return nil, err
			}
			httpReq.ContentLength = partLen
			httpReq.Header.Set("Content-Length", strconv.FormatInt(partLen, 10))
			httpReq.Header.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", offset, endByte, totalSize))
			return httpReq, nil
		})
		if err != nil {
			if !retryable || attempt >= c.pacer.maxRetries {
				return nil, false, wrapWriteDriveError("drive resumable upload", err)
			}
			delay := c.pacer.nextDelay(attempt, retryAfter)
			if sleepErr := c.pacer.sleep(ctx, delay); sleepErr != nil {
				return nil, false, sleepErr
			}
			attempt++

			probedOffset, doneMeta, expired, probeErr := c.probeResumableSession(ctx, sessionURI, totalSize)
			if probeErr != nil {
				return nil, false, probeErr
			}
			if expired {
				return nil, true, nil
			}
			if doneMeta != nil {
				return doneMeta, false, nil
			}
			if probedOffset < 0 || probedOffset >= totalSize {
				return nil, false, fmt.Errorf("resumable probe offset %d out of bounds [0..%d)", probedOffset, totalSize)
			}
			if probedOffset > highWaterOffset {
				attempt = 0
				highWaterOffset = probedOffset
			}
			offset = probedOffset
			continue
		}

		if res.statusCode == http.StatusNotFound || res.statusCode == http.StatusGone {
			return nil, true, nil
		}
		if res.statusCode == http.StatusOK || res.statusCode == http.StatusCreated {
			meta, decErr := decodeDriveFileBody(res.body)
			if decErr != nil {
				return nil, false, decErr
			}
			return &meta, false, nil
		}
		if res.statusCode != http.StatusPermanentRedirect {
			return nil, false, fmt.Errorf("unexpected resumable chunk status %d", res.statusCode)
		}
		acked, parseErr := parseUploadRangeHeader(res.header.Get("Range"))
		if parseErr != nil {
			return nil, false, parseErr
		}
		if acked <= offset {
			return nil, false, fmt.Errorf("resumable upload stalled at offset %d (server Range=%q)", offset, config.RedactString(res.header.Get("Range")))
		}
		if acked > highWaterOffset {
			attempt = 0
			highWaterOffset = acked
		}
		offset = acked
	}
	return nil, false, errors.New("resumable upload completed chunks without final 200/201 response")
}

func (c *Client) doUploadHTTP(
	ctx context.Context,
	allowSessionGone bool,
	attemptTimeout time.Duration,
	buildReq func(callCtx context.Context) (*http.Request, error),
) (uploadHTTPResult, error) {
	if c.httpClient == nil {
		return uploadHTTPResult{}, errors.New("drive upload: httpClient must not be nil")
	}
	if ctx == nil {
		return uploadHTTPResult{}, errors.New("drive upload: context must not be nil")
	}
	var out uploadHTTPResult
	if err := c.retryLoop(ctx, func() (bool, time.Duration, error) {
		res, retryable, retryAfter, attemptErr := c.doUploadHTTPOneAttempt(ctx, allowSessionGone, attemptTimeout, buildReq)
		if attemptErr == nil {
			out = res
		}
		return retryable, retryAfter, attemptErr
	}); err != nil {
		return uploadHTTPResult{}, wrapWriteDriveError("drive resumable upload", err)
	}
	return out, nil
}

func (c *Client) doUploadHTTPOneAttempt(
	ctx context.Context,
	allowSessionGone bool,
	attemptTimeout time.Duration,
	buildReq func(callCtx context.Context) (*http.Request, error),
) (uploadHTTPResult, bool, time.Duration, error) {
	if c.httpClient == nil {
		return uploadHTTPResult{}, false, 0, errors.New("drive upload: httpClient must not be nil")
	}
	if ctx == nil {
		return uploadHTTPResult{}, false, 0, errors.New("drive upload: context must not be nil")
	}
	uploadClient := *c.httpClient
	uploadClient.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}

	var out uploadHTTPResult
	retryable, retryAfter, err := c.doAPIAttemptWithTimeout(ctx, attemptTimeout, func(callCtx context.Context) error {
		httpReq, reqErr := buildReq(callCtx)
		if reqErr != nil {
			return reqErr
		}
		resp, doErr := uploadClient.Do(httpReq)
		if doErr != nil {
			return doErr
		}
		defer func() { _ = resp.Body.Close() }()

		if allowSessionGone && (resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusGone) {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxErrorBodyRead))
			out = uploadHTTPResult{statusCode: resp.StatusCode, header: resp.Header.Clone()}
			return nil
		}

		if resp.StatusCode >= 300 && resp.StatusCode < 400 && resp.StatusCode != http.StatusPermanentRedirect {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxErrorBodyRead))
			out = uploadHTTPResult{statusCode: resp.StatusCode, header: resp.Header.Clone()}
			return nil
		}

		if resp.StatusCode >= 400 {
			errBody, readErr := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyRead))
			if readErr != nil {
				return fmt.Errorf("read upload error response (%d): %w", resp.StatusCode, readErr)
			}
			return buildUploadGoogleAPIError(resp.StatusCode, resp.Header, errBody)
		}

		body, readErr := io.ReadAll(io.LimitReader(resp.Body, 4*1024*1024))
		if readErr != nil {
			return fmt.Errorf("read upload response (%d): %w", resp.StatusCode, readErr)
		}
		out = uploadHTTPResult{
			statusCode: resp.StatusCode,
			header:     resp.Header.Clone(),
			body:       body,
		}
		return nil
	})
	if err != nil {
		return uploadHTTPResult{}, retryable, retryAfter, err
	}
	if out.statusCode >= 300 && out.statusCode < 400 && out.statusCode != http.StatusPermanentRedirect {
		return uploadHTTPResult{}, false, 0, fmt.Errorf("%w: unexpected HTTP %d redirect", ErrUploadHostMismatch, out.statusCode)
	}
	return out, false, 0, nil
}

func buildUploadGoogleAPIError(statusCode int, hdr http.Header, body []byte) error {
	reasons, msg := ParseDriveErrorBody(body)
	items := make([]googleapi.ErrorItem, 0, len(reasons))
	for _, r := range reasons {
		items = append(items, googleapi.ErrorItem{Reason: r, Message: msg})
	}
	if msg == "" {
		msg = http.StatusText(statusCode)
	}
	gerr := &googleapi.Error{
		Code:    statusCode,
		Message: msg,
		Body:    string(body),
		Header:  hdr.Clone(),
		Errors:  items,
	}
	if statusCode == http.StatusForbidden {
		for _, r := range reasons {
			if strings.EqualFold(r, "storageQuotaExceeded") {
				return fmt.Errorf("%w: %w", ErrStorageQuotaExceeded, gerr)
			}
		}
	}
	return gerr
}

func decodeDriveFileBody(body []byte) (FileMeta, error) {
	if len(bytes.TrimSpace(body)) == 0 {
		return FileMeta{}, errors.New("resumable upload completed with empty JSON response")
	}
	var df drive.File
	if err := json.Unmarshal(body, &df); err != nil {
		return FileMeta{}, fmt.Errorf("decode Drive file response: %w", err)
	}
	return convertDriveFile(&df), nil
}

func parseUploadRangeHeader(hdr string) (int64, error) {
	trimmed := strings.TrimSpace(hdr)
	if trimmed == "" {
		return 0, nil
	}
	if !strings.HasPrefix(strings.ToLower(trimmed), "bytes=0-") {
		return 0, fmt.Errorf("invalid resumable Range header %q", config.RedactString(hdr))
	}
	endStr := strings.TrimSpace(trimmed[len("bytes=0-"):])
	endByte, err := strconv.ParseInt(endStr, 10, 64)
	if err != nil || endByte < 0 || endByte == math.MaxInt64 {
		return 0, fmt.Errorf("invalid resumable Range end %q", config.RedactString(hdr))
	}
	return endByte + 1, nil
}
