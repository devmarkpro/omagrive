package syncer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/devmarkpro/omagrive/daemon/internal/auth"
	"github.com/devmarkpro/omagrive/daemon/internal/cache"
	"github.com/devmarkpro/omagrive/daemon/internal/config"
	"github.com/devmarkpro/omagrive/daemon/internal/drive"
	"github.com/devmarkpro/omagrive/daemon/internal/store"
	"google.golang.org/api/googleapi"
)

const (
	defaultBatchLimit  = 16
	defaultBaseBackoff = 2 * time.Second
	defaultMaxBackoff  = 5 * time.Minute
)

// DriveWriter is the narrow Google Drive write API surface used by Uploader.
type DriveWriter interface {
	GenerateFileID(ctx context.Context) (string, error)
	CreateFolder(ctx context.Context, parentDriveID, name string, modifiedTimeNano int64, pregeneratedID string) (drive.FileMeta, error)
	CreateFileResumable(ctx context.Context, req drive.ResumableUploadRequest) (drive.FileMeta, error)
	UpdateFileResumable(ctx context.Context, req drive.ResumableUploadRequest) (drive.FileMeta, error)
	ProbeResumableUpload(ctx context.Context, sessionURI string, totalSize int64) (*drive.FileMeta, bool, error)
	PatchFileMetadata(ctx context.Context, driveID string, patch drive.MetadataPatch) (drive.FileMeta, error)
	GetFileMeta(ctx context.Context, driveID string) (drive.FileMeta, error)
	HasNonTrashedChildren(ctx context.Context, folderDriveID string) (bool, error)
	ListFolderChildrenPage(ctx context.Context, folderDriveID, pageToken string) (*drive.FileListPage, error)
}

// ConflictNotice describes a sync conflict resolved by keeping both copies.
type ConflictNotice struct {
	NodeID       int64
	DriveID      string
	OriginalName string
	ConflictName string
	Reason       string
	At           time.Time
}

// EvictTrigger notifies the sliding-window cache evictor after dirty files upload cleanly.
type EvictTrigger interface {
	Trigger(protect ...cache.ChunkRef)
}

// HydrationWaker wakes background pin hydration when conflict resolution
// invalidates cached chunks of a still-pinned original file.
type HydrationWaker interface {
	Wake()
}

// UploaderOptions configures the event-driven durable upload queue worker.
type UploaderOptions struct {
	Store            *store.Store
	Blobs            *store.BlobStore
	Drive            DriveWriter
	Evictor          EvictTrigger
	Hydrator         HydrationWaker
	Offline          *drive.OfflineTracker
	OnAuthError      func(err error)
	OnConflictNotice func(notice ConflictNotice)
	BatchLimit       int
	BaseBackoff      time.Duration
	MaxBackoff       time.Duration
	Now              func() time.Time
	Logger           *slog.Logger
}

// UploadStatus summarizes the uploader worker's current runtime state.
type UploadStatus struct {
	Running       bool
	Paused        bool
	AuthBlocked   bool
	CrawlBlocked  bool
	PendingCount  int
	ConflictCount int
	LastConflict  *ConflictNotice
	LastError     string
	LastSuccessAt time.Time
}

type utimensOpPayload struct {
	MTime *int64 `json:"mtime,omitempty"`
}

type createDirOpPayload struct {
	PregeneratedID string `json:"pregenerated_id,omitempty"`
}

type conflictUploadPayload struct {
	ConflictID           string `json:"conflict_id,omitempty"`
	ConflictName         string `json:"conflict_name,omitempty"`
	ConflictResumableURI string `json:"conflict_resumable_uri,omitempty"`
	ConflictCreatedID    string `json:"conflict_created_id,omitempty"`
	ConflictGen          int64  `json:"conflict_gen,omitempty"`
}

type metadataOpPayload struct {
	Name            *string  `json:"name,omitempty"`
	AddParents      []string `json:"add_parents,omitempty"`
	RemoveParents   []string `json:"remove_parents,omitempty"`
	NewParentNodeID *int64   `json:"new_parent_node_id,omitempty"`
	OldParentNodeID *int64   `json:"old_parent_node_id,omitempty"`
}

type trashOpPayload struct {
	CheckEmpty       bool   `json:"check_empty,omitempty"`
	ReplacedByNodeID int64  `json:"replaced_by_node_id,omitempty"`
	ParentNodeID     int64  `json:"parent_node_id,omitempty"`
	OrigName         string `json:"orig_name,omitempty"`
	DstNodeID        int64  `json:"dst_node_id,omitempty"`
	DstDirectPin     bool   `json:"dst_direct_pin,omitempty"`
	ConflictName     string `json:"conflict_name,omitempty"`
}

// Uploader drains SQLite's durable upload_queue in an event-driven background loop
// without polling and without holding node locks across remote Drive HTTP calls.
type Uploader struct {
	store            *store.Store
	blobs            *store.BlobStore
	drive            DriveWriter
	evictor          EvictTrigger
	hydrator         HydrationWaker
	offline          *drive.OfflineTracker
	onAuthError      func(err error)
	onConflictNotice func(notice ConflictNotice)
	batchLimit       int
	baseBackoff      time.Duration
	maxBackoff       time.Duration
	now              func() time.Time
	logger           *slog.Logger

	wakeCh chan struct{}

	mu                    sync.Mutex
	running               bool
	paused                bool
	authBlocked           bool
	crawlBlocked          bool
	conflictCount         int
	lastConflict          *ConflictNotice
	lastError             string
	lastSuccessAt         time.Time
	cancel                context.CancelFunc
	done                  chan struct{}
	onAfterEmptyListReady func()
}

// NewUploader validates required dependencies and constructs an Uploader.
func NewUploader(opts UploaderOptions) (*Uploader, error) {
	if opts.Store == nil {
		return nil, errors.New("syncer.NewUploader requires non-nil Store")
	}
	if opts.Blobs == nil {
		return nil, errors.New("syncer.NewUploader requires non-nil Blobs")
	}
	if opts.Drive == nil {
		return nil, errors.New("syncer.NewUploader requires non-nil Drive")
	}

	batchLimit := opts.BatchLimit
	if batchLimit <= 0 {
		batchLimit = defaultBatchLimit
	}
	baseBackoff := opts.BaseBackoff
	if baseBackoff <= 0 {
		baseBackoff = defaultBaseBackoff
	}
	maxBackoff := opts.MaxBackoff
	if maxBackoff <= 0 {
		maxBackoff = defaultMaxBackoff
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, config.NewLoggerOptions(slog.LevelInfo)))
	}

	return &Uploader{
		store:            opts.Store,
		blobs:            opts.Blobs,
		drive:            opts.Drive,
		evictor:          opts.Evictor,
		hydrator:         opts.Hydrator,
		offline:          opts.Offline,
		onAuthError:      opts.OnAuthError,
		onConflictNotice: opts.OnConflictNotice,
		batchLimit:       batchLimit,
		baseBackoff:      baseBackoff,
		maxBackoff:       maxBackoff,
		now:              nowFn,
		logger:           logger,
		wakeCh:           make(chan struct{}, 1),
	}, nil
}

// Start launches the event-driven upload worker loop bound to ctx.
func (u *Uploader) Start(ctx context.Context) error {
	if ctx == nil {
		return errors.New("uploader.Start: context must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	u.mu.Lock()
	if u.running {
		u.mu.Unlock()
		return errors.New("uploader already running")
	}
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	u.running = true
	u.cancel = cancel
	u.done = done
	u.mu.Unlock()

	go u.runLoop(runCtx, done)
	u.Notify()
	return nil
}

// Stop cancels the upload worker loop and waits for any in-flight upload step to finish.
func (u *Uploader) Stop() {
	u.mu.Lock()
	cancel := u.cancel
	done := u.done
	u.cancel = nil
	u.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
}

// Notify wakes the upload worker cleanly without blocking.
func (u *Uploader) Notify() {
	select {
	case u.wakeCh <- struct{}{}:
	default:
	}
}

// ScheduleNode coalesces/enqueues a content upload for nodeID after delay and wakes
// the upload worker so retry timers adjust without polling.
func (u *Uploader) ScheduleNode(ctx context.Context, nodeID int64, delay time.Duration) error {
	if _, err := u.store.EnqueueOrCoalesceContentUpload(ctx, nodeID, delay); err != nil {
		if errors.Is(err, store.ErrNotDirty) {
			return nil
		}
		return err
	}
	u.Notify()
	return nil
}

// SetPaused pauses or resumes upload processing. Resuming also clears authBlocked
// after a user re-authenticates and wakes the worker.
func (u *Uploader) SetPaused(paused bool) {
	u.mu.Lock()
	u.paused = paused
	if !paused {
		u.authBlocked = false
	}
	u.mu.Unlock()
	if !paused {
		u.Notify()
	}
}

// SetCrawlBlocked gates or ungates upload processing independently of user
// pause state while initial Drive crawl commits (CR thread 1).
func (u *Uploader) SetCrawlBlocked(blocked bool) {
	u.mu.Lock()
	u.crawlBlocked = blocked
	u.mu.Unlock()
	if !blocked {
		u.Notify()
	}
}

// Status returns a snapshot of worker state and pending upload queue count.
func (u *Uploader) Status(ctx context.Context) UploadStatus {
	u.mu.Lock()
	var lastConflictCopy *ConflictNotice
	if u.lastConflict != nil {
		cp := *u.lastConflict
		lastConflictCopy = &cp
	}
	st := UploadStatus{
		Running:       u.running,
		Paused:        u.paused,
		AuthBlocked:   u.authBlocked,
		CrawlBlocked:  u.crawlBlocked,
		ConflictCount: u.conflictCount,
		LastConflict:  lastConflictCopy,
		LastError:     u.lastError,
		LastSuccessAt: u.lastSuccessAt,
	}
	u.mu.Unlock()

	if ctx != nil {
		if count, err := u.store.CountPendingUploads(ctx); err == nil {
			st.PendingCount = count
		}
	}
	return st
}

func (u *Uploader) runLoop(ctx context.Context, done chan struct{}) {
	defer func() {
		u.mu.Lock()
		if u.done == done {
			u.running = false
			u.cancel = nil
			u.done = nil
		}
		u.mu.Unlock()
		close(done)
	}()

	var timer *time.Timer
	stopTimer := func() {
		if timer != nil {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer = nil
		}
	}
	defer stopTimer()

	for {
		if ctx.Err() != nil {
			return
		}

		waitDur, waitNeeded := u.step(ctx)
		if ctx.Err() != nil {
			return
		}
		if !waitNeeded {
			continue
		}

		var timerCh <-chan time.Time
		if waitDur > 0 {
			stopTimer()
			timer = time.NewTimer(waitDur)
			timerCh = timer.C
		} else {
			stopTimer()
		}

		select {
		case <-ctx.Done():
			return
		case <-u.wakeCh:
			stopTimer()
		case <-timerCh:
		}
	}
}

func (u *Uploader) isBlocked() bool {
	u.mu.Lock()
	blocked := u.paused || u.authBlocked || u.crawlBlocked
	u.mu.Unlock()
	return blocked
}

func (u *Uploader) step(ctx context.Context) (time.Duration, bool) {
	if u.isBlocked() {
		return 0, true
	}

	ops, err := u.store.ListReadyUploadOps(ctx, u.now().UnixNano(), u.batchLimit)
	if err != nil {
		if ctx.Err() != nil {
			return 0, true
		}
		u.setLastError(config.RedactString(err.Error()))
		return u.baseBackoff, true
	}

	if len(ops) == 0 {
		if u.onAfterEmptyListReady != nil {
			u.onAfterEmptyListReady()
		}
		nextAt, hasNext, nextErr := u.store.NextUploadRetryAt(ctx)
		if nextErr != nil {
			if ctx.Err() != nil {
				return 0, true
			}
			safeMsg := config.RedactString(nextErr.Error())
			u.setLastError(safeMsg)
			u.logger.Warn("lookup next upload retry time failed", "error", safeMsg)
			return u.baseBackoff, true
		}
		if !hasNext || nextAt == math.MaxInt64 {
			return 0, true
		}
		delay := time.Duration(nextAt - u.now().UnixNano())
		if delay <= 0 {
			delay = time.Millisecond
		}
		return delay, true
	}

	if u.offline != nil {
		if allow, retryIn := u.offline.Allow(); !allow {
			if retryIn <= 0 {
				retryIn = time.Millisecond
			}
			return retryIn, true
		}
	}

	for _, op := range ops {
		if ctx.Err() != nil || u.isBlocked() {
			return 0, true
		}
		if err := u.processOp(ctx, op); err != nil {
			stopBatch, waitDur := u.handleOpError(ctx, op, err)
			if stopBatch {
				return waitDur, true
			}
		} else {
			u.mu.Lock()
			u.lastError = ""
			u.lastSuccessAt = u.now()
			u.mu.Unlock()
		}
	}

	return 0, false
}

var errDirOverwriteBlocked = errors.New("directory overwrite trash check waiting on earlier ops")

func (u *Uploader) handleOpError(ctx context.Context, op store.UploadOp, err error) (bool, time.Duration) {
	if errors.Is(err, context.Canceled) && ctx.Err() != nil {
		return true, 0
	}
	if errors.Is(err, store.ErrUploadOpNotFound) {
		u.cleanupSnapshots(op.OpID)
		return false, 0
	}
	if errors.Is(err, errDirOverwriteBlocked) {
		deferDur := u.baseBackoff
		if deferDur <= 0 || deferDur > time.Second {
			deferDur = time.Second
		}
		nextRetry := u.now().Add(deferDur).UnixNano()
		cCtx, cancel := commitResultContext(ctx)
		defer cancel()
		if defErr := u.store.DeferUploadOp(cCtx, op.OpID, nextRetry); defErr != nil {
			if errors.Is(defErr, store.ErrUploadOpNotFound) {
				u.cleanupSnapshots(op.OpID)
				return false, 0
			}
			safeDefMsg := config.RedactString(defErr.Error())
			u.setLastError(safeDefMsg)
			u.logger.Warn("defer blocked dir overwrite check failed", "op_id", op.OpID, "error", safeDefMsg)
			return true, deferDur
		}
		return false, 0
	}
	safeMsg := config.RedactString(err.Error())
	u.setLastError(safeMsg)

	if errors.Is(err, auth.ErrAuthRequired) || errors.Is(err, auth.ErrAccountMismatch) {
		u.mu.Lock()
		u.authBlocked = true
		cb := u.onAuthError
		u.mu.Unlock()
		if cb != nil {
			cb(err)
		}
		u.logger.Warn("upload paused pending re-authentication", "op_id", op.OpID, "op_type", op.OpType, "error", safeMsg)
		return true, 0
	}

	if drive.IsTerminalDriveError(err) {
		if stopBatch, waitDur, done := u.persistUploadFailure(ctx, op, math.MaxInt64, safeMsg, true); done {
			return stopBatch, waitDur
		}
		u.logger.Error("terminal drive upload error", "op_id", op.OpID, "op_type", op.OpType, "error", safeMsg)
		return false, 0
	}

	backoff := u.retryBackoff(op.Attempts)
	nextRetry := u.now().Add(backoff).UnixNano()
	if stopBatch, waitDur, done := u.persistUploadFailure(ctx, op, nextRetry, safeMsg, false); done {
		return stopBatch, waitDur
	}
	u.logger.Warn("upload attempt failed, scheduling retry", "op_id", op.OpID, "op_type", op.OpType, "retry_in", backoff, "error", safeMsg)

	if errors.Is(err, drive.ErrOffline) && u.offline != nil {
		if allow, retryIn := u.offline.Allow(); !allow && retryIn > 0 {
			return true, retryIn
		}
		return true, backoff
	}
	return false, 0
}

func (u *Uploader) persistUploadFailure(ctx context.Context, op store.UploadOp, retryAt int64, safeMsg string, terminal bool) (bool, time.Duration, bool) {
	cCtx, cancel := commitResultContext(ctx)
	defer cancel()
	if recErr := u.store.RecordUploadFailure(cCtx, op.OpID, retryAt, safeMsg); recErr != nil {
		if errors.Is(recErr, store.ErrUploadOpNotFound) {
			u.cleanupSnapshots(op.OpID)
			return false, 0, true
		}
		recMsg := config.RedactString(recErr.Error())
		u.setLastError(recMsg)
		u.logger.Warn("record upload failure failed", "op_id", op.OpID, "op_type", op.OpType, "terminal", terminal, "error", recMsg)
		return true, u.baseBackoff, true
	}
	return false, 0, false
}

func (u *Uploader) retryBackoff(attempts int) time.Duration {
	shift := attempts
	if shift < 0 {
		shift = 0
	}
	if shift > 10 {
		shift = 10
	}
	d := u.baseBackoff << shift
	if d <= 0 || d > u.maxBackoff {
		return u.maxBackoff
	}
	return d
}

func (u *Uploader) setLastError(msg string) {
	u.mu.Lock()
	u.lastError = msg
	u.mu.Unlock()
}

func newDetachedTimeout(d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), d)
}

func commitResultContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx != nil {
		return context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	}
	return newDetachedTimeout(5 * time.Second)
}

func (u *Uploader) cleanupSnapshots(opID int64) {
	if u.blobs != nil {
		_ = u.blobs.RemoveUploadSnapshots(opID)
	}
}

func (u *Uploader) completeOpPostDrive(ctx context.Context, opID int64) error {
	cCtx, cancel := commitResultContext(ctx)
	defer cancel()
	if err := u.store.CompleteUploadOp(cCtx, opID); err != nil {
		return err
	}
	u.cleanupSnapshots(opID)
	return nil
}

func (u *Uploader) refreshOrCompleteStaleNodeOp(ctx context.Context, nodeID, opID int64) error {
	cCtx, cancel := commitResultContext(ctx)
	defer cancel()
	_, err := u.store.EnqueueOrCoalesceContentUpload(cCtx, nodeID, 0)
	if errors.Is(err, store.ErrNotFound) || errors.Is(err, store.ErrIsDir) || errors.Is(err, store.ErrPermission) || errors.Is(err, store.ErrNotDirty) || errors.Is(err, store.ErrIgnoredTemp) {
		err = u.store.CompleteUploadOp(cCtx, opID)
	}
	if err == nil {
		u.cleanupSnapshots(opID)
	}
	return err
}

func isConflictDriveError(err error) bool {
	if errors.Is(err, drive.ErrConflict) {
		return true
	}
	var gErr *googleapi.Error
	return errors.As(err, &gErr) && gErr.Code == http.StatusConflict
}

func isNotFoundDriveError(err error) bool {
	if errors.Is(err, drive.ErrNotFound) {
		return true
	}
	var gErr *googleapi.Error
	return errors.As(err, &gErr) && gErr.Code == http.StatusNotFound
}

func (u *Uploader) processOp(ctx context.Context, op store.UploadOp) error {
	endInFlight := u.store.BeginInFlightUploadOp(op.OpID)
	defer endInFlight()

	freshOp, node, opExists, nodeExists, err := u.store.LoadUploadOpWithNode(ctx, op.OpID)
	if err != nil {
		return err
	}
	if !opExists {
		u.cleanupSnapshots(op.OpID)
		return nil
	}
	op = freshOp

	switch op.OpType {
	case store.UploadOpCreate:
		return u.processCreateOp(ctx, op, node, nodeExists)
	case store.UploadOpUpdate:
		return u.processUpdateOp(ctx, op, node, nodeExists)
	case store.UploadOpUtimens:
		return u.processUtimensOp(ctx, op, node, nodeExists)
	case store.UploadOpTrash:
		return u.processTrashOp(ctx, op, node, nodeExists)
	case store.UploadOpRename:
		return u.processRenameOrMoveOp(ctx, op, node, nodeExists, true)
	case store.UploadOpMove:
		return u.processRenameOrMoveOp(ctx, op, node, nodeExists, false)
	default:
		return u.store.CompleteUploadOp(ctx, op.OpID)
	}
}

func (u *Uploader) ensureCreateDirPregeneratedID(ctx context.Context, op store.UploadOp) (string, error) {
	var payload createDirOpPayload
	if op.PayloadJSON != "" && op.PayloadJSON != "{}" {
		if err := json.Unmarshal([]byte(op.PayloadJSON), &payload); err == nil && payload.PregeneratedID != "" {
			return payload.PregeneratedID, nil
		}
	}
	id, err := u.drive.GenerateFileID(ctx)
	if err != nil {
		return "", err
	}
	if id == "" {
		return "", nil
	}
	raw, err := json.Marshal(createDirOpPayload{PregeneratedID: id})
	if err != nil {
		return "", fmt.Errorf("marshal create folder payload: %w", err)
	}
	if err := u.store.UpdateUploadPayloadJSON(ctx, op.OpID, string(raw)); err != nil {
		return "", err
	}
	return id, nil
}

func (u *Uploader) processCreateOp(ctx context.Context, op store.UploadOp, node store.Node, nodeExists bool) error {
	if op.NodeID == nil || !nodeExists || node.Trashed {
		return u.completeOpPostDrive(ctx, op.OpID)
	}
	if node.DriveID != nil && *node.DriveID != "" {
		return u.completeOpPostDrive(ctx, op.OpID)
	}
	if !node.IsDir && store.IsIgnoredEditorTempName(node.LocalName) {
		return u.completeOpPostDrive(ctx, op.OpID)
	}
	if !node.IsDir && !node.Dirty {
		return u.completeOpPostDrive(ctx, op.OpID)
	}
	if node.Generation != op.OpGeneration {
		if !node.IsDir {
			return u.refreshOrCompleteStaleNodeOp(ctx, node.NodeID, op.OpID)
		}
		if err := u.store.RefreshDirCreateOpGeneration(ctx, node.NodeID, op.OpID, node.Generation); err != nil {
			return err
		}
		op.OpGeneration = node.Generation
		op.PayloadJSON = "{}"
	}

	parentDriveID, parentMissing, err := u.resolveParentDriveID(ctx, node.ParentID, false)
	if err != nil {
		return err
	}
	if parentMissing {
		return u.completeOpPostDrive(ctx, op.OpID)
	}
	if parentDriveID == "" {
		return errors.New("parent folder missing remote drive_id")
	}

	name := effectiveNodeName(node)
	if node.IsDir {
		opMTime := node.MTime
		pregenID, idErr := u.ensureCreateDirPregeneratedID(ctx, op)
		if idErr != nil {
			return idErr
		}
		meta, createErr := u.drive.CreateFolder(ctx, parentDriveID, name, opMTime, pregenID)
		if createErr != nil {
			resolved, resErr := u.reconcilePregeneratedIDConflict(ctx, createErr, pregenID, true)
			if resErr != nil {
				return resErr
			}
			meta = resolved
		}
		cCtx, cancel := commitResultContext(ctx)
		defer cancel()
		_, err = u.store.ApplyUploadCreateResult(
			cCtx, node.NodeID, op.OpID, op.OpGeneration,
			meta.ID, meta.HeadRevisionID, meta.MD5Checksum, meta.WebViewLink,
			0, meta.ModifiedTimeUnixNano, 0, opMTime, true,
		)
		return err
	}

	return u.uploadContentOp(ctx, op, node, parentDriveID, name, true)
}

func (u *Uploader) processUpdateOp(ctx context.Context, op store.UploadOp, node store.Node, nodeExists bool) error {
	if op.NodeID == nil || !nodeExists || node.Trashed || node.IsDir {
		return u.completeOpPostDrive(ctx, op.OpID)
	}
	if !node.Dirty {
		return u.completeOpPostDrive(ctx, op.OpID)
	}
	if node.DriveID == nil || *node.DriveID == "" {
		return u.refreshOrCompleteStaleNodeOp(ctx, node.NodeID, op.OpID)
	}
	if node.Generation != op.OpGeneration {
		return u.refreshOrCompleteStaleNodeOp(ctx, node.NodeID, op.OpID)
	}
	return u.uploadContentOp(ctx, op, node, "", "", false)
}

func isRemoteConflict(node store.Node, remoteMeta drive.FileMeta) bool {
	if remoteMeta.Trashed {
		return true
	}
	if node.BaseRevisionID != "" && remoteMeta.HeadRevisionID != "" && remoteMeta.HeadRevisionID != node.BaseRevisionID {
		return true
	}
	if node.BaseMD5 != "" && remoteMeta.MD5Checksum != "" && !strings.EqualFold(remoteMeta.MD5Checksum, node.BaseMD5) {
		return true
	}
	return false
}

func buildConflictFileName(name string, now time.Time) string {
	stem := name
	ext := ""
	if idx := strings.LastIndexByte(name, '.'); idx > 0 {
		stem = name[:idx]
		ext = name[idx:]
	}
	return fmt.Sprintf("%s (conflict %s)%s", stem, now.Format("2006-01-02 1504"), ext)
}

func toStoreRemoteMeta(m drive.FileMeta) store.RemoteFileMeta {
	return store.RemoteFileMeta{
		ID:                   m.ID,
		Name:                 m.Name,
		MimeType:             m.MimeType,
		Size:                 m.Size,
		ModifiedTimeUnixNano: m.ModifiedTimeUnixNano,
		Trashed:              m.Trashed,
		WebViewLink:          m.WebViewLink,
		MD5Checksum:          m.MD5Checksum,
		HeadRevisionID:       m.HeadRevisionID,
		CanEdit:              m.CanEdit,
		CanDownload:          m.CanDownload,
		CanTrash:             m.CanTrash,
	}
}

func (u *Uploader) reconcilePregeneratedIDConflict(ctx context.Context, createErr error, pregenID string, expectFolder bool) (drive.FileMeta, error) {
	if pregenID == "" || !isConflictDriveError(createErr) {
		return drive.FileMeta{}, createErr
	}
	existing, getErr := u.drive.GetFileMeta(ctx, pregenID)
	if getErr != nil {
		return drive.FileMeta{}, getErr
	}
	if expectFolder {
		if existing.MimeType != drive.MimeTypeFolder || existing.Trashed {
			return drive.FileMeta{}, fmt.Errorf("%w: pregenerated folder id %s invalid (mime=%q trashed=%v)", createErr, pregenID, existing.MimeType, existing.Trashed)
		}
	} else if existing.Trashed || existing.MimeType == drive.MimeTypeFolder {
		return drive.FileMeta{}, fmt.Errorf("%w: pregenerated conflict id %s invalid (mime=%q trashed=%v)", createErr, pregenID, existing.MimeType, existing.Trashed)
	}
	if existing.ID == "" {
		existing.ID = pregenID
	}
	return existing, nil
}

func (u *Uploader) saveConflictUploadPayload(ctx context.Context, opID int64, payload conflictUploadPayload) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal conflict upload payload for op %d: %w", opID, err)
	}
	return u.store.UpdateUploadPayloadJSON(ctx, opID, string(raw))
}

func (u *Uploader) ensureConflictUploadPayload(ctx context.Context, op store.UploadOp, node store.Node) (conflictUploadPayload, error) {
	var payload conflictUploadPayload
	if op.PayloadJSON != "" && op.PayloadJSON != "{}" {
		if err := json.Unmarshal([]byte(op.PayloadJSON), &payload); err == nil &&
			payload.ConflictGen == op.OpGeneration &&
			payload.ConflictName != "" &&
			(payload.ConflictID != "" || payload.ConflictCreatedID != "" || payload.ConflictResumableURI != "") {
			return payload, nil
		}
	}
	id, err := u.drive.GenerateFileID(ctx)
	if err != nil {
		return conflictUploadPayload{}, err
	}
	payload = conflictUploadPayload{
		ConflictID:   strings.TrimSpace(id),
		ConflictName: buildConflictFileName(effectiveNodeName(node), u.now()),
		ConflictGen:  op.OpGeneration,
	}
	if err := u.saveConflictUploadPayload(ctx, op.OpID, payload); err != nil {
		return conflictUploadPayload{}, err
	}
	return payload, nil
}

func (u *Uploader) uploadConflictForkOp(
	ctx context.Context,
	op store.UploadOp,
	node store.Node,
	remoteMeta drive.FileMeta,
	snap *store.UploadSnapshot,
	size, opMTime int64,
) error {
	parentDriveID, parentMissing, err := u.resolveParentDriveID(ctx, node.ParentID, false)
	if err != nil {
		return err
	}
	if parentMissing {
		return u.completeOpPostDrive(ctx, op.OpID)
	}
	if parentDriveID == "" {
		return errors.New("conflict parent folder missing remote drive_id")
	}

	payload, err := u.ensureConflictUploadPayload(ctx, op, node)
	if err != nil {
		return err
	}

	var conflictMeta drive.FileMeta
	if payload.ConflictCreatedID != "" {
		existing, getErr := u.drive.GetFileMeta(ctx, payload.ConflictCreatedID)
		missingConflict := false
		if getErr != nil {
			if !isNotFoundDriveError(getErr) {
				return getErr
			}
			missingConflict = true
		}
		if !missingConflict && !existing.Trashed && existing.MimeType != drive.MimeTypeFolder {
			if existing.ID == "" {
				existing.ID = payload.ConflictCreatedID
			}
			conflictMeta = existing
		} else {
			payload = conflictUploadPayload{
				ConflictName: payload.ConflictName,
				ConflictGen:  op.OpGeneration,
			}
			if freshID, idErr := u.drive.GenerateFileID(ctx); idErr == nil {
				payload.ConflictID = strings.TrimSpace(freshID)
			} else {
				return idErr
			}
			if saveErr := u.saveConflictUploadPayload(ctx, op.OpID, payload); saveErr != nil {
				return saveErr
			}
		}
	}

	if conflictMeta.ID == "" {
		if _, seekErr := snap.Seek(0, io.SeekStart); seekErr != nil {
			return fmt.Errorf("seek snapshot for conflict fork on node %d: %w", node.NodeID, seekErr)
		}
		curURI := payload.ConflictResumableURI
		conflictMeta, err = u.drive.CreateFileResumable(ctx, drive.ResumableUploadRequest{
			ParentDriveID:  parentDriveID,
			PreGeneratedID: payload.ConflictID,
			Name:           payload.ConflictName,
			MimeType:       node.MimeType,
			ModifiedTime:   opMTime,
			Content:        snap,
			Size:           size,
			ExistingURI:    payload.ConflictResumableURI,
			OnURI: func(uri string) error {
				if uri == curURI {
					return nil
				}
				next := payload
				next.ConflictResumableURI = uri
				if saveErr := u.saveConflictUploadPayload(ctx, op.OpID, next); saveErr != nil {
					return saveErr
				}
				curURI = uri
				payload.ConflictResumableURI = uri
				return nil
			},
		})
		if err != nil {
			resolved, resErr := u.reconcilePregeneratedIDConflict(ctx, err, payload.ConflictID, false)
			if resErr != nil {
				return resErr
			}
			conflictMeta = resolved
		}
	}
	_ = snap.Close()

	cCtx, cancel := commitResultContext(ctx)
	defer cancel()
	if conflictMeta.ID != "" && payload.ConflictCreatedID != conflictMeta.ID {
		payload.ConflictCreatedID = conflictMeta.ID
		_ = u.saveConflictUploadPayload(cCtx, op.OpID, payload)
	}

	superseded, err := u.blobs.ApplyUploadConflictResult(
		cCtx,
		node.NodeID, op.OpID, op.OpGeneration,
		toStoreRemoteMeta(remoteMeta),
		toStoreRemoteMeta(conflictMeta),
		payload.ConflictName,
		opMTime,
	)
	if err != nil {
		return err
	}
	u.cleanupSnapshots(op.OpID)
	if !superseded {
		if u.evictor != nil {
			u.evictor.Trigger()
		}
		if !remoteMeta.Trashed && u.hydrator != nil {
			directPin, inheritedPin, pinErr := u.store.IsEffectivelyPinned(cCtx, node.NodeID)
			if pinErr == nil && (directPin || inheritedPin) {
				u.hydrator.Wake()
			}
		}
	}
	return nil
}

func (u *Uploader) uploadContentOp(
	ctx context.Context,
	op store.UploadOp,
	node store.Node,
	parentDriveID string,
	name string,
	isCreate bool,
) error {
	f, size, err := u.blobs.OpenLocalBlobForUpload(ctx, node.NodeID, op.OpID, op.OpGeneration)
	if err != nil {
		if errors.Is(err, store.ErrStaleNodeVersion) {
			return u.refreshOrCompleteStaleNodeOp(ctx, node.NodeID, op.OpID)
		}
		if errors.Is(err, store.ErrNotFound) {
			return u.completeOpPostDrive(ctx, op.OpID)
		}
		return err
	}
	defer func() { _ = f.Close() }()

	opMTime := node.MTime
	driveID := ""
	if node.DriveID != nil {
		driveID = *node.DriveID
	}

	var (
		meta             drive.FileMeta
		completedByProbe bool
	)
	if !isCreate && driveID != "" && strings.TrimSpace(op.ResumableURI) != "" {
		doneMeta, expired, probeErr := u.drive.ProbeResumableUpload(ctx, op.ResumableURI, size)
		if probeErr != nil {
			return probeErr
		}
		if doneMeta != nil {
			if doneMeta.ID != "" && doneMeta.ID != driveID {
				return fmt.Errorf("resumable upload session returned mismatched drive_id %q for node %d (want %q)", doneMeta.ID, node.NodeID, driveID)
			}
			meta = *doneMeta
			completedByProbe = true
		} else if expired {
			op.ResumableURI = ""
			_ = u.store.UpdateUploadResumableURI(ctx, op.OpID, "")
		}
	}

	if !completedByProbe {
		if !isCreate && driveID != "" && (node.RemoteChanged || node.BaseRevisionID != "" || node.BaseMD5 != "") {
			remoteMeta, getErr := u.drive.GetFileMeta(ctx, driveID)
			if getErr != nil {
				return getErr
			}
			if isRemoteConflict(node, remoteMeta) {
				return u.uploadConflictForkOp(ctx, op, node, remoteMeta, f, size, opMTime)
			}
		}

		req := drive.ResumableUploadRequest{
			ParentDriveID: parentDriveID,
			DriveID:       driveID,
			Name:          name,
			MimeType:      node.MimeType,
			ModifiedTime:  opMTime,
			Content:       f,
			Size:          size,
			ExistingURI:   op.ResumableURI,
			OnURI: func(uri string) error {
				return u.store.UpdateUploadResumableURI(ctx, op.OpID, uri)
			},
		}

		if isCreate {
			meta, err = u.drive.CreateFileResumable(ctx, req)
		} else {
			meta, err = u.drive.UpdateFileResumable(ctx, req)
		}
		if err != nil {
			return err
		}
	}
	_ = f.Close()

	cCtx, cancel := commitResultContext(ctx)
	defer cancel()
	var staleOrSuperseded bool
	if isCreate {
		staleOrSuperseded, err = u.store.ApplyUploadCreateResult(
			cCtx, node.NodeID, op.OpID, op.OpGeneration,
			meta.ID, meta.HeadRevisionID, meta.MD5Checksum, meta.WebViewLink,
			meta.Size, meta.ModifiedTimeUnixNano, size, opMTime, false,
		)
	} else {
		staleOrSuperseded, err = u.store.ApplyUploadUpdateResult(
			cCtx, node.NodeID, op.OpID, op.OpGeneration,
			driveID, meta.HeadRevisionID, meta.MD5Checksum, meta.Size, meta.ModifiedTimeUnixNano, size, opMTime,
		)
	}
	if err != nil {
		return err
	}
	u.cleanupSnapshots(op.OpID)
	if !staleOrSuperseded && u.evictor != nil {
		u.evictor.Trigger()
	}
	return nil
}

func (u *Uploader) processUtimensOp(ctx context.Context, op store.UploadOp, node store.Node, nodeExists bool) error {
	if op.NodeID == nil || !nodeExists || node.Trashed {
		return u.store.CompleteUploadOp(ctx, op.OpID)
	}
	if node.Dirty || node.DriveID == nil || *node.DriveID == "" {
		return u.store.CompleteUploadOp(ctx, op.OpID)
	}

	mtime := node.MTime
	if op.PayloadJSON != "" && op.PayloadJSON != "{}" {
		var payload utimensOpPayload
		if jsonErr := json.Unmarshal([]byte(op.PayloadJSON), &payload); jsonErr == nil && payload.MTime != nil {
			mtime = *payload.MTime
		}
	}
	if _, err := u.drive.PatchFileMetadata(ctx, *node.DriveID, drive.MetadataPatch{ModifiedTime: &mtime}); err != nil {
		return err
	}
	cCtx, cancel := commitResultContext(ctx)
	defer cancel()
	return u.store.ApplyUtimensResult(cCtx, op.OpID)
}

func (u *Uploader) processTrashOp(ctx context.Context, op store.UploadOp, node store.Node, nodeExists bool) error {
	targetID := ""
	if op.TargetDriveID != nil && *op.TargetDriveID != "" {
		targetID = *op.TargetDriveID
	} else if op.NodeID != nil {
		if !nodeExists {
			return u.store.CompleteUploadOp(ctx, op.OpID)
		}
		if node.DriveID != nil {
			targetID = *node.DriveID
		}
	}
	if targetID == "" {
		return u.store.CompleteUploadOp(ctx, op.OpID)
	}

	var payload trashOpPayload
	if strings.TrimSpace(op.PayloadJSON) != "" && strings.TrimSpace(op.PayloadJSON) != "{}" {
		if jErr := json.Unmarshal([]byte(op.PayloadJSON), &payload); jErr != nil {
			return fmt.Errorf("decode trash payload for op %d: %w", op.OpID, jErr)
		}
	}

	if payload.CheckEmpty {
		waiting, wErr := u.store.HasEarlierDirOverwriteBlockers(ctx, payload.ReplacedByNodeID, payload.DstNodeID, targetID, op.OpID)
		if wErr != nil {
			return wErr
		}
		if waiting {
			return fmt.Errorf("%w for %s", errDirOverwriteBlocked, targetID)
		}
		hasChildren, cErr := u.drive.HasNonTrashedChildren(ctx, targetID)
		if cErr != nil {
			if isNotFoundDriveError(cErr) {
				return u.completeOpPostDrive(ctx, op.OpID)
			}
			return cErr
		}
		if hasChildren {
			return u.resolveDirOverwriteConflict(ctx, op, targetID, payload)
		}
	}

	trashed := true
	if _, err := u.drive.PatchFileMetadata(ctx, targetID, drive.MetadataPatch{Trashed: &trashed}); err != nil {
		if isNotFoundDriveError(err) {
			return u.completeOpPostDrive(ctx, op.OpID)
		}
		return err
	}
	return u.completeOpPostDrive(ctx, op.OpID)
}

func (u *Uploader) resolveDirOverwriteConflict(ctx context.Context, op store.UploadOp, targetID string, payload trashOpPayload) error {
	dstMeta, err := u.drive.GetFileMeta(ctx, targetID)
	if err != nil {
		if isNotFoundDriveError(err) {
			return u.completeOpPostDrive(ctx, op.OpID)
		}
		return err
	}
	if dstMeta.Trashed {
		return u.completeOpPostDrive(ctx, op.OpID)
	}
	if dstMeta.ID == "" {
		dstMeta.ID = targetID
	}
	if dstMeta.MimeType == "" {
		dstMeta.MimeType = drive.MimeTypeFolder
	}

	origName := payload.OrigName
	if origName == "" {
		origName = dstMeta.Name
	}
	if origName == "" {
		origName = "folder"
	}

	conflictName := payload.ConflictName
	if conflictName == "" {
		conflictName = buildConflictFileName(origName, u.now())
		payload.OrigName = origName
		payload.ConflictName = conflictName
		if raw, mErr := json.Marshal(payload); mErr == nil {
			_ = u.store.UpdateUploadPayloadJSON(ctx, op.OpID, string(raw))
		}
	}

	if payload.ReplacedByNodeID > store.RootNodeID {
		src, sErr := u.store.GetNode(ctx, payload.ReplacedByNodeID)
		if sErr != nil && !errors.Is(sErr, store.ErrNotFound) {
			return sErr
		}
		if sErr == nil && !src.Trashed && src.DriveID != nil && *src.DriveID != "" &&
			src.ParentID != nil && *src.ParentID == payload.ParentNodeID &&
			(src.LocalName == origName || src.DriveName == origName) {
			if _, pErr := u.drive.PatchFileMetadata(ctx, *src.DriveID, drive.MetadataPatch{Name: &conflictName}); pErr != nil && !isNotFoundDriveError(pErr) {
				return pErr
			}
		}
	}

	entries, err := drive.CrawlSubtreeEntries(ctx, u.drive, targetID)
	if err != nil {
		return err
	}

	parentNodeID := payload.ParentNodeID
	if parentNodeID < store.RootNodeID {
		parentNodeID = store.RootNodeID
	}
	dstNode, err := drive.RemoteFileToStoreNode(dstMeta, parentNodeID)
	if err != nil {
		return err
	}
	dstNode.DirectPin = payload.DstDirectPin

	cCtx, cancel := commitResultContext(ctx)
	defer cancel()
	restoredID, err := u.store.ApplyDirOverwriteConflict(
		cCtx,
		op.OpID,
		payload.ReplacedByNodeID,
		parentNodeID,
		origName,
		conflictName,
		dstNode,
		entries,
	)
	if err != nil {
		return err
	}

	notice := ConflictNotice{
		NodeID:       restoredID,
		DriveID:      targetID,
		OriginalName: origName,
		ConflictName: conflictName,
		Reason:       "directory overwrite target had remote children",
		At:           u.now(),
	}
	u.recordConflictNotice(notice)

	if u.hydrator != nil && restoredID > store.RootNodeID {
		directPin, inheritedPin, pinErr := u.store.IsEffectivelyPinned(cCtx, restoredID)
		if pinErr == nil && (directPin || inheritedPin) {
			u.hydrator.Wake()
		}
	}
	return nil
}

func (u *Uploader) recordConflictNotice(notice ConflictNotice) {
	u.logger.Warn(
		"directory overwrite conflict resolved by restoring remote folder and renaming local folder",
		"node_id", notice.NodeID,
		"drive_id", notice.DriveID,
		"original_name", notice.OriginalName,
		"conflict_name", notice.ConflictName,
	)
	u.mu.Lock()
	u.conflictCount++
	cp := notice
	u.lastConflict = &cp
	cb := u.onConflictNotice
	u.mu.Unlock()
	if cb != nil {
		cb(notice)
	}
}

func (u *Uploader) processRenameOrMoveOp(ctx context.Context, op store.UploadOp, node store.Node, nodeExists, isRename bool) error {
	if op.NodeID == nil || !nodeExists || node.Trashed || node.DriveID == nil || *node.DriveID == "" {
		return u.store.CompleteUploadOp(ctx, op.OpID)
	}
	if op.TargetDriveID != nil && *op.TargetDriveID != "" && *node.DriveID != *op.TargetDriveID {
		return u.completeOpPostDrive(ctx, op.OpID)
	}

	var payload metadataOpPayload
	if op.PayloadJSON != "" && op.PayloadJSON != "{}" {
		if err := json.Unmarshal([]byte(op.PayloadJSON), &payload); err != nil {
			return fmt.Errorf("decode %s payload for op %d: %w", op.OpType, op.OpID, err)
		}
	}

	var patch drive.MetadataPatch
	if isRename {
		name := effectiveNodeName(node)
		if payload.Name != nil && *payload.Name != "" {
			name = *payload.Name
		}
		patch.Name = &name
	} else {
		if payload.Name != nil && *payload.Name != "" {
			patch.Name = payload.Name
		}
		patch.AddParents = payload.AddParents
		patch.RemoveParents = payload.RemoveParents
		if len(patch.AddParents) == 0 && payload.NewParentNodeID != nil {
			pDriveID, missing, pErr := u.resolveParentDriveID(ctx, payload.NewParentNodeID, false)
			if pErr != nil {
				return pErr
			}
			if missing {
				return u.store.CompleteUploadOp(ctx, op.OpID)
			}
			if pDriveID == "" {
				return errors.New("target move parent missing remote drive_id")
			}
			patch.AddParents = []string{pDriveID}
		}
		if len(patch.RemoveParents) == 0 && payload.OldParentNodeID != nil {
			pDriveID, missing, pErr := u.resolveParentDriveID(ctx, payload.OldParentNodeID, true)
			if pErr != nil {
				return pErr
			}
			if !missing && pDriveID != "" {
				patch.RemoveParents = []string{pDriveID}
			}
		}
	}

	if len(patch.AddParents) == 1 && len(patch.RemoveParents) == 1 && patch.AddParents[0] == patch.RemoveParents[0] {
		patch.AddParents = nil
		patch.RemoveParents = nil
		if patch.Name == nil {
			return u.completeOpPostDrive(ctx, op.OpID)
		}
	}

	if _, err := u.drive.PatchFileMetadata(ctx, *node.DriveID, patch); err != nil {
		return err
	}
	return u.completeOpPostDrive(ctx, op.OpID)
}

func (u *Uploader) resolveParentDriveID(ctx context.Context, parentID *int64, allowTrashed bool) (driveID string, missing bool, err error) {
	if parentID == nil || *parentID <= store.RootNodeID {
		rootNode, getErr := u.store.GetNode(ctx, store.RootNodeID)
		if getErr == nil && rootNode.DriveID != nil && *rootNode.DriveID != "" {
			return *rootNode.DriveID, false, nil
		}
		return "root", false, nil
	}
	parent, getErr := u.store.GetNode(ctx, *parentID)
	if errors.Is(getErr, store.ErrNotFound) || (getErr == nil && !allowTrashed && parent.Trashed) {
		return "", true, nil
	}
	if getErr != nil {
		return "", false, getErr
	}
	if parent.DriveID == nil || *parent.DriveID == "" {
		return "", false, nil
	}
	return *parent.DriveID, false, nil
}

func effectiveNodeName(n store.Node) string {
	if n.LocalName != "" {
		return n.LocalName
	}
	return n.DriveName
}
