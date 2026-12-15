package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"syscall"
	"time"
)

const maxRenameTrashRetries = 4

// RenameLocalRequest specifies an atomic FUSE Rename mutation in SQLite and blobs.
type RenameLocalRequest struct {
	OldParentID         int64
	OldName             string
	NewParentID         int64
	NewName             string
	NoReplace           bool
	SrcOpenWriteHandles bool
	Reattach            *ReattachMetadata
	NowNano             int64
}

// RenameLocalResult reports the surviving node and follow-up sync/pin actions
// produced by an atomic RenameLocal commit.
type RenameLocalResult struct {
	SurvivingNode        Node
	RetiredNodeID        int64
	WasEffectivelyPinned bool
	NowEffectivelyPinned bool
	StashedForReattach   *ReattachMetadata
	ConsumedReattach     bool
	QueuedUpload         bool
	QueuedContentUpload  bool
}

// TrashResult reports the outcome of unlinking/rmdir-ing a single active child.
type TrashResult struct {
	TrashedNode Node
	QueuedTrash bool
}

// TrashSubtreeResult reports the outcome of moving a file or subtree into
// virtual .Trash-$UID/files/.
type TrashSubtreeResult struct {
	Node        Node
	QueuedTrash bool
}

type metadataMovePayload struct {
	Name            *string  `json:"name,omitempty"`
	AddParents      []string `json:"add_parents,omitempty"`
	RemoveParents   []string `json:"remove_parents,omitempty"`
	NewParentNodeID *int64   `json:"new_parent_node_id,omitempty"`
	OldParentNodeID *int64   `json:"old_parent_node_id,omitempty"`
}

type dirOverwriteTrashPayload struct {
	CheckEmpty       bool   `json:"check_empty"`
	ReplacedByNodeID int64  `json:"replaced_by_node_id"`
	ParentNodeID     int64  `json:"parent_node_id"`
	OrigName         string `json:"orig_name"`
	DstNodeID        int64  `json:"dst_node_id,omitempty"`
	DstDirectPin     bool   `json:"dst_direct_pin,omitempty"`
}

func (b *BlobStore) isFullyHydratedLocked(ctx context.Context, tx *sql.Tx, node Node) bool {
	if node.Size < 0 || node.IsDir || node.IsWorkspaceStub {
		return false
	}
	if node.Size == 0 {
		return true
	}
	expectedChunks := (node.Size-1)/ChunkSize + 1
	var cachedCount, totalBytes int64
	if err := tx.QueryRowContext(
		ctx,
		`SELECT COUNT(*), COALESCE(SUM(byte_len), 0)
		FROM chunks
		WHERE node_id = ? AND chunk_index >= 0 AND chunk_index < ?`,
		node.NodeID, expectedChunks,
	).Scan(&cachedCount, &totalBytes); err != nil {
		return false
	}
	if cachedCount != expectedChunks || totalBytes != node.Size {
		return false
	}
	path, err := b.blobPath(node.NodeID)
	if err != nil {
		return false
	}
	info, exists, lErr := lstatRegularBlob(path)
	if lErr != nil || !exists {
		return false
	}
	return info.Size() >= node.Size
}

func (b *BlobStore) prepareCleanHydratedBlobForDirtyLocked(node Node) error {
	if node.NodeID <= RootNodeID || node.Dirty || node.DriveID == nil || *node.DriveID == "" {
		return nil
	}
	if err := b.ensureDirChainDurable(); err != nil {
		return err
	}
	path, err := b.blobPath(node.NodeID)
	if err != nil {
		return err
	}
	if node.Size <= 0 {
		_, f, newlyCreated, oErr := b.openLocalBlobLocked(node.NodeID, true)
		if oErr != nil {
			return oErr
		}
		committed := false
		defer b.cleanupUncommittedNewBlob(&f, path, node.NodeID, newlyCreated, &committed)
		if node.MTime != 0 {
			if mErr := setFileMTimeNoFollow(path, node.MTime); mErr != nil {
				return mErr
			}
		}
		if sErr := b.syncAndCloseLocalBlob(&f, node.NodeID, newlyCreated); sErr != nil {
			return sErr
		}
		committed = true
		return nil
	}
	info, exists, lErr := lstatRegularBlob(path)
	if lErr != nil {
		return lErr
	}
	if !exists || info.Size() < node.Size {
		return fmt.Errorf("%w: clean hydrated blob missing or short for node %d", ErrIncompleteHydration, node.NodeID)
	}
	if info.Size() == node.Size {
		if node.MTime != 0 {
			if mErr := setFileMTimeNoFollow(path, node.MTime); mErr != nil {
				return mErr
			}
		}
		return nil
	}
	_, f, newlyCreated, oErr := b.openLocalBlobLocked(node.NodeID, false)
	if oErr != nil {
		return oErr
	}
	committed := false
	defer b.cleanupUncommittedNewBlob(&f, path, node.NodeID, newlyCreated, &committed)
	if tErr := f.Truncate(node.Size); tErr != nil {
		return fmt.Errorf("truncate oversized clean blob for node %d to %d: %w", node.NodeID, node.Size, tErr)
	}
	if node.MTime != 0 {
		if mErr := setFileMTimeNoFollow(path, node.MTime); mErr != nil {
			return mErr
		}
	}
	if sErr := b.syncAndCloseLocalBlob(&f, node.NodeID, newlyCreated); sErr != nil {
		return sErr
	}
	committed = true
	return nil
}

func (b *BlobStore) ensureEmptyBlobBeforeDirtyCommitLocked(nodeID, mtimeNano int64) error {
	if nodeID <= RootNodeID {
		return nil
	}
	if err := b.ensureDirChainDurable(); err != nil {
		return err
	}
	path, err := b.blobPath(nodeID)
	if err != nil {
		return err
	}
	_, exists, lErr := lstatRegularBlob(path)
	if lErr != nil {
		return lErr
	}
	if exists {
		return nil
	}
	_, f, newlyCreated, err := b.openLocalBlobLocked(nodeID, true)
	if err != nil {
		return err
	}
	committed := false
	defer b.cleanupUncommittedNewBlob(&f, path, nodeID, newlyCreated, &committed)
	if mtimeNano != 0 {
		if err := setFileMTimeNoFollow(path, mtimeNano); err != nil {
			return err
		}
	}
	if err := b.syncAndCloseLocalBlob(&f, nodeID, newlyCreated); err != nil {
		return err
	}
	committed = true
	return nil
}

func (b *BlobStore) cleanupRetiredNonDirArtifacts(ctx context.Context, retiredIDs []int64, checkpointFirst bool) {
	if len(retiredIDs) == 0 {
		return
	}
	if checkpointFirst {
		if ctx == nil {
			return
		}
		cpCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		cpErr := checkpointWALFull(cpCtx, b.store.writer)
		cancel()
		if cpErr != nil {
			return
		}
	}
	removedBlob := false
	removedJournal := false
	for _, id := range retiredIDs {
		if id <= RootNodeID {
			continue
		}
		if path, err := b.blobPath(id); err == nil {
			if rmErr := os.Remove(path); rmErr == nil {
				removedBlob = true
			}
			b.clearBlobDurable(id)
		}
		jPath := b.undoJournalPath(id)
		if rmErr := os.Remove(jPath); rmErr == nil {
			removedJournal = true
		}
		oPath := b.undoOrigPath(id)
		if rmErr := os.Remove(oPath); rmErr == nil {
			removedJournal = true
		}
	}
	if removedBlob {
		_ = b.syncDir(b.dir)
	}
	if removedJournal {
		_ = b.syncDir(b.journalsDir())
	}
}

func lookupChildTx(ctx context.Context, tx *sql.Tx, parentID int64, localName string) (Node, bool, error) {
	n, err := scanNode(tx.QueryRowContext(
		ctx,
		`SELECT
			node_id, parent_id, drive_id, drive_name, local_name, mime_type,
			size, mtime, can_edit, can_download, can_trash,
			base_revision_id, base_md5, remote_revision_id, remote_md5, remote_changed,
			is_dir, is_workspace_stub, web_view_link, shortcut_target_id, direct_pin, dirty,
			generation, trashed, last_accessed
		FROM nodes
		WHERE parent_id = ? AND local_name = ? AND trashed = 0`,
		parentID, localName,
	))
	if errors.Is(err, sql.ErrNoRows) {
		return Node{}, false, nil
	}
	if err != nil {
		return Node{}, false, fmt.Errorf("lookup child (%d, %q): %w", parentID, localName, err)
	}
	return n, true, nil
}

func isNodeEffectivelyPinnedTx(ctx context.Context, tx *sql.Tx, nodeID int64) (bool, error) {
	if nodeID < RootNodeID {
		return false, nil
	}
	var res bool
	if err := tx.QueryRowContext(
		ctx,
		`WITH RECURSIVE ancestors(node_id, parent_id, direct_pin) AS (
			SELECT node_id, parent_id, direct_pin
			FROM nodes
			WHERE node_id = ? AND trashed = 0
			UNION
			SELECT p.node_id, p.parent_id, p.direct_pin
			FROM ancestors a
			JOIN nodes p ON p.node_id = a.parent_id
			WHERE p.trashed = 0
		)
		SELECT EXISTS(SELECT 1 FROM ancestors WHERE direct_pin = 1)`,
		nodeID,
	).Scan(&res); err != nil {
		return false, fmt.Errorf("check effective pin state for node %d: %w", nodeID, err)
	}
	return res, nil
}

func sameIDSet(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	m := make(map[int64]struct{}, len(a))
	for _, id := range a {
		if id > 0 {
			m[id] = struct{}{}
		}
	}
	if len(m) == 0 {
		for _, id := range b {
			if id > 0 {
				return false
			}
		}
		return true
	}
	seenB := make(map[int64]struct{}, len(b))
	for _, id := range b {
		if id <= 0 {
			continue
		}
		if _, ok := m[id]; !ok {
			return false
		}
		seenB[id] = struct{}{}
	}
	return len(seenB) == len(m)
}

func queueMetadataRenameOrMoveTx(
	ctx context.Context,
	tx *sql.Tx,
	nodeID, oldParentID, newParentID int64,
	newDriveName string,
	nowNano, inFlightOpID int64,
	targetDriveID string,
) error {
	rows, err := tx.QueryContext(
		ctx,
		`SELECT op_id, op_type, payload_json
		FROM upload_queue
		WHERE node_id = ? AND op_type IN ('rename', 'move') AND op_id != ?
		ORDER BY op_id ASC`,
		nodeID, inFlightOpID,
	)
	if err != nil {
		return fmt.Errorf("query existing rename/move ops for node %d: %w", nodeID, err)
	}
	var (
		hasPendingMove  bool
		origRemove      []string
		origOldParentID *int64
	)
	for rows.Next() {
		var (
			opID       int64
			opType     string
			payloadRaw string
		)
		if scanErr := rows.Scan(&opID, &opType, &payloadRaw); scanErr != nil {
			_ = rows.Close()
			return fmt.Errorf("scan rename/move op for node %d: %w", nodeID, scanErr)
		}
		if opType == UploadOpMove && !hasPendingMove {
			hasPendingMove = true
			var prev metadataMovePayload
			if strings.TrimSpace(payloadRaw) != "" && strings.TrimSpace(payloadRaw) != "{}" {
				if jErr := json.Unmarshal([]byte(payloadRaw), &prev); jErr == nil {
					origRemove = prev.RemoveParents
					origOldParentID = prev.OldParentNodeID
				}
			}
		}
	}
	if rErr := rows.Err(); rErr != nil {
		_ = rows.Close()
		return fmt.Errorf("iterate rename/move ops for node %d: %w", nodeID, rErr)
	}
	_ = rows.Close()

	if _, delErr := tx.ExecContext(
		ctx,
		`DELETE FROM upload_queue WHERE node_id = ? AND op_type IN ('rename', 'move') AND op_id != ?`,
		nodeID, inFlightOpID,
	); delErr != nil {
		return fmt.Errorf("coalesce rename/move ops for node %d: %w", nodeID, delErr)
	}

	isMove := oldParentID != newParentID || hasPendingMove
	if hasPendingMove && origOldParentID != nil && *origOldParentID == newParentID {
		isMove = false
	}
	opType := UploadOpRename
	nameCopy := newDriveName
	payload := metadataMovePayload{Name: &nameCopy}
	if isMove {
		opType = UploadOpMove
		newPIDCopy := newParentID
		payload.NewParentNodeID = &newPIDCopy
		if !hasPendingMove {
			oldPIDCopy := oldParentID
			origOldParentID = &oldPIDCopy
			if oldParent, oldErr := getNodeWith(ctx, tx, oldParentID); oldErr == nil && oldParent.DriveID != nil && *oldParent.DriveID != "" {
				origRemove = []string{*oldParent.DriveID}
			}
		}
		payload.OldParentNodeID = origOldParentID
		payload.RemoveParents = origRemove
	}

	raw, mErr := json.Marshal(payload)
	if mErr != nil {
		return fmt.Errorf("marshal %s payload for node %d: %w", opType, nodeID, mErr)
	}
	var tdPtr *string
	if targetDriveID != "" {
		td := targetDriveID
		tdPtr = &td
	}
	nid := nodeID
	_, insErr := insertUploadOpTx(ctx, tx, UploadOp{
		OpType:        opType,
		NodeID:        &nid,
		TargetDriveID: tdPtr,
		PayloadJSON:   string(raw),
		CreatedAt:     nowNano,
		RetryAfter:    nowNano,
	})
	return insErr
}

func validateWorkspaceStubRename(src, dst *Node, newName string) (newDriveName string, err error) {
	if dst != nil && dst.IsWorkspaceStub {
		return "", fmt.Errorf("%w: cannot overwrite workspace stub %q", ErrPermission, dst.LocalName)
	}
	if src.IsWorkspaceStub {
		ext := workspaceStubExtension(*src)
		if ext == "" || len(newName) <= len(ext) || !strings.HasSuffix(newName, ext) {
			return "", fmt.Errorf("%w: workspace stub %q must keep extension %s", ErrPermission, src.LocalName, ext)
		}
		return strings.TrimSuffix(newName, ext), nil
	}
	return newName, nil
}

// RenameLocal atomically performs FUSE Rename across SQLite and local blobs
// while enforcing INV-FUSE-04, INV-DATA-01, and INV-STORE-01.
func (b *BlobStore) RenameLocal(ctx context.Context, req RenameLocalRequest) (RenameLocalResult, error) {
	if ctx == nil {
		return RenameLocalResult{}, errors.New("RenameLocal: context must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return RenameLocalResult{}, err
	}
	if req.OldParentID < RootNodeID || req.NewParentID < RootNodeID {
		return RenameLocalResult{}, fmt.Errorf("RenameLocal requires parent_id >= %d", RootNodeID)
	}
	if !IsValidPOSIXName(req.OldName) || !IsValidPOSIXName(req.NewName) {
		return RenameLocalResult{}, syscall.EINVAL
	}
	nowNano := req.NowNano
	if nowNano == 0 {
		nowNano = time.Now().UnixNano()
	}

	var lockedIDs []int64
	if srcPreview, err := b.store.LookupChild(ctx, req.OldParentID, req.OldName); err == nil {
		lockedIDs = append(lockedIDs, srcPreview.NodeID)
	} else if !errors.Is(err, ErrNotFound) {
		return RenameLocalResult{}, err
	}
	if dstPreview, err := b.store.LookupChild(ctx, req.NewParentID, req.NewName); err == nil {
		lockedIDs = append(lockedIDs, dstPreview.NodeID)
	} else if !errors.Is(err, ErrNotFound) {
		return RenameLocalResult{}, err
	}

	for attempt := 0; attempt <= maxRenameTrashRetries; attempt++ {
		res, freshIDs, retry, err := b.renameLocalAttempt(ctx, req, nowNano, lockedIDs)
		if !retry {
			return res, err
		}
		lockedIDs = freshIDs
	}
	return RenameLocalResult{}, fmt.Errorf("RenameLocal conflicted after %d retries", maxRenameTrashRetries)
}

func (b *BlobStore) renameLocalAttempt(
	ctx context.Context,
	req RenameLocalRequest,
	nowNano int64,
	lockedIDs []int64,
) (RenameLocalResult, []int64, bool, error) {
	var (
		superseded        []uploadSnapKey
		retiredNonDirIDs  []int64
		needWALCheckpoint bool
		committed         bool
	)
	defer func() {
		if committed {
			b.cleanupRetiredNonDirArtifacts(ctx, retiredNonDirIDs, needWALCheckpoint)
			b.store.notifyUploadOpsSuperseded(superseded)
		}
	}()

	unlock := b.lockNodes(lockedIDs...)
	defer unlock()

	if err := b.store.pinGate.acquireExclusive(ctx); err != nil {
		return RenameLocalResult{}, nil, false, err
	}
	defer b.store.pinGate.releaseExclusive()

	for _, id := range lockedIDs {
		if id > RootNodeID {
			if err := b.resolveOutstandingUndoJournalLocked(ctx, id); err != nil {
				return RenameLocalResult{}, nil, false, err
			}
		}
	}

	tx, err := b.store.writer.BeginTx(ctx, nil)
	if err != nil {
		return RenameLocalResult{}, nil, false, fmt.Errorf("begin RenameLocal tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	oldParent, err := getNodeWith(ctx, tx, req.OldParentID)
	if err != nil {
		return RenameLocalResult{}, nil, false, err
	}
	if oldParent.Trashed {
		return RenameLocalResult{}, nil, false, fmt.Errorf("%w: parent %d trashed", ErrNotFound, req.OldParentID)
	}
	if !oldParent.IsDir {
		return RenameLocalResult{}, nil, false, fmt.Errorf("%w: parent %d", ErrNotDir, req.OldParentID)
	}
	if !oldParent.CanEdit {
		return RenameLocalResult{}, nil, false, fmt.Errorf("%w: parent %d read-only", ErrPermission, req.OldParentID)
	}

	newParent, err := getNodeWith(ctx, tx, req.NewParentID)
	if err != nil {
		return RenameLocalResult{}, nil, false, err
	}
	if newParent.Trashed {
		return RenameLocalResult{}, nil, false, fmt.Errorf("%w: new parent %d trashed", ErrNotFound, req.NewParentID)
	}
	if !newParent.IsDir {
		return RenameLocalResult{}, nil, false, fmt.Errorf("%w: new parent %d", ErrNotDir, req.NewParentID)
	}
	if !newParent.CanEdit {
		return RenameLocalResult{}, nil, false, fmt.Errorf("%w: new parent %d read-only", ErrPermission, req.NewParentID)
	}

	src, srcOK, err := lookupChildTx(ctx, tx, req.OldParentID, req.OldName)
	if err != nil {
		return RenameLocalResult{}, nil, false, err
	}
	if !srcOK {
		return RenameLocalResult{}, nil, false, fmt.Errorf("%w: %q under %d", ErrNotFound, req.OldName, req.OldParentID)
	}

	var (
		dst   Node
		dstOK bool
	)
	if req.OldParentID != req.NewParentID || req.OldName != req.NewName {
		dst, dstOK, err = lookupChildTx(ctx, tx, req.NewParentID, req.NewName)
		if err != nil {
			return RenameLocalResult{}, nil, false, err
		}
	}

	var freshIDs []int64
	freshIDs = append(freshIDs, src.NodeID)
	if dstOK {
		freshIDs = append(freshIDs, dst.NodeID)
	}
	if !sameIDSet(lockedIDs, freshIDs) {
		return RenameLocalResult{}, freshIDs, true, nil
	}

	if req.OldParentID == req.NewParentID && req.OldName == req.NewName {
		if req.NoReplace {
			return RenameLocalResult{}, nil, false, fmt.Errorf("%w: %q already exists", ErrAlreadyExists, req.NewName)
		}
		if !src.CanEdit {
			return RenameLocalResult{}, nil, false, fmt.Errorf("%w: %q is read-only", ErrPermission, req.OldName)
		}
		pinned, pErr := isNodeEffectivelyPinnedTx(ctx, tx, src.NodeID)
		if pErr != nil {
			return RenameLocalResult{}, nil, false, pErr
		}
		return RenameLocalResult{
			SurvivingNode:        src,
			WasEffectivelyPinned: pinned,
			NowEffectivelyPinned: pinned,
		}, nil, false, nil
	}

	if !src.CanEdit {
		return RenameLocalResult{}, nil, false, fmt.Errorf("%w: %q is not editable", ErrPermission, src.LocalName)
	}
	var dstPtr *Node
	if dstOK {
		dstPtr = &dst
	}
	newDriveName, stubErr := validateWorkspaceStubRename(&src, dstPtr, req.NewName)
	if stubErr != nil {
		return RenameLocalResult{}, nil, false, stubErr
	}

	if dstOK {
		if req.NoReplace {
			return RenameLocalResult{}, nil, false, fmt.Errorf("%w: %q already exists", ErrAlreadyExists, req.NewName)
		}
		if !dst.CanEdit {
			return RenameLocalResult{}, nil, false, fmt.Errorf("%w: target %q is read-only", ErrPermission, dst.LocalName)
		}
		if !src.IsDir && dst.IsDir {
			return RenameLocalResult{}, nil, false, fmt.Errorf("%w: target %q is a directory", ErrIsDir, dst.LocalName)
		}
		if src.IsDir && !dst.IsDir {
			return RenameLocalResult{}, nil, false, fmt.Errorf("%w: target %q is not a directory", ErrNotDir, dst.LocalName)
		}
	}

	if src.IsDir {
		if cycleErr := checkDirMoveCycleTx(ctx, tx, src.NodeID, req.NewParentID); cycleErr != nil {
			return RenameLocalResult{}, nil, false, fmt.Errorf("%w: %v", syscall.EINVAL, cycleErr)
		}
		if dstOK {
			var hasChildren bool
			if cErr := tx.QueryRowContext(
				ctx,
				`SELECT EXISTS(SELECT 1 FROM nodes WHERE parent_id = ? AND trashed = 0)`,
				dst.NodeID,
			).Scan(&hasChildren); cErr != nil {
				return RenameLocalResult{}, nil, false, fmt.Errorf("check local children of %d: %w", dst.NodeID, cErr)
			}
			if hasChildren {
				return RenameLocalResult{}, nil, false, fmt.Errorf("%w: destination directory %q not empty", ErrNotEmpty, dst.LocalName)
			}
		}
	}

	wasPinned, err := isNodeEffectivelyPinnedTx(ctx, tx, src.NodeID)
	if err != nil {
		return RenameLocalResult{}, nil, false, err
	}
	newParentPinned, err := isNodeEffectivelyPinnedTx(ctx, tx, req.NewParentID)
	if err != nil {
		return RenameLocalResult{}, nil, false, err
	}

	inFlightOpID := b.store.inFlightUploadOpID.Load()
	srcCompleteLocal := src.DriveID == nil || *src.DriveID == "" || src.Dirty || (!src.IsWorkspaceStub && b.isFullyHydratedLocked(ctx, tx, src))

	res := RenameLocalResult{
		WasEffectivelyPinned: wasPinned,
	}

	switch {
	// Outcome A: Rename-away of a fully local regular Drive-backed file to an ignored backup (e.g. target.txt -> target.txt~).
	case !src.IsDir && !src.IsWorkspaceStub && src.DriveID != nil && *src.DriveID != "" && IsIgnoredEditorTempName(req.NewName) && src.CanTrash && srcCompleteLocal:
		if dstOK {
			keys, qt, rErr := retireReplacedNonDirDstTx(ctx, tx, dst, nowNano, dst.DriveID != nil && *dst.DriveID != "", false)
			if rErr != nil {
				return RenameLocalResult{}, nil, false, rErr
			}
			superseded = append(superseded, keys...)
			retiredNonDirIDs = append(retiredNonDirIDs, dst.NodeID)
			needWALCheckpoint = true
			res.RetiredNodeID = dst.NodeID
			if qt {
				res.QueuedUpload = true
			}
		}
		if !src.Dirty {
			if err := b.prepareCleanHydratedBlobForDirtyLocked(src); err != nil {
				return RenameLocalResult{}, nil, false, err
			}
		} else if src.Size == 0 {
			if err := b.ensureEmptyBlobBeforeDirtyCommitLocked(src.NodeID, src.MTime); err != nil {
				return RenameLocalResult{}, nil, false, err
			}
		}
		var pendingMetaType, pendingMetaPayload string
		mErr := tx.QueryRowContext(
			ctx,
			`SELECT op_type, payload_json
			FROM upload_queue
			WHERE node_id = ? AND op_type IN ('rename', 'move')
			ORDER BY op_id DESC LIMIT 1`,
			src.NodeID,
		).Scan(&pendingMetaType, &pendingMetaPayload)
		if mErr != nil && !errors.Is(mErr, sql.ErrNoRows) {
			return RenameLocalResult{}, nil, false, fmt.Errorf("load pending meta op on rename-away node %d: %w", src.NodeID, mErr)
		}
		res.StashedForReattach = &ReattachMetadata{
			DriveID:                *src.DriveID,
			DriveName:              src.DriveName,
			MimeType:               src.MimeType,
			BaseRevisionID:         src.BaseRevisionID,
			BaseMD5:                src.BaseMD5,
			RemoteRevisionID:       src.RemoteRevisionID,
			RemoteMD5:              src.RemoteMD5,
			RemoteChanged:          src.RemoteChanged,
			DirectPin:              src.DirectPin,
			WebViewLink:            src.WebViewLink,
			CanEdit:                src.CanEdit,
			CanDownload:            src.CanDownload,
			CanTrash:               src.CanTrash,
			Generation:             src.Generation,
			PendingMetaOpType:      pendingMetaType,
			PendingMetaPayloadJSON: pendingMetaPayload,
		}
		keys, qt, cErr := cancelNonTrashOpsTx(ctx, tx, src.NodeID, nowNano)
		if cErr != nil {
			return RenameLocalResult{}, nil, false, cErr
		}
		superseded = append(superseded, keys...)
		if qt {
			res.QueuedUpload = true
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM chunks WHERE node_id = ?`, src.NodeID); err != nil {
			return RenameLocalResult{}, nil, false, fmt.Errorf("clear chunks on rename-away node %d: %w", src.NodeID, err)
		}
		needWALCheckpoint = true
		if _, err := tx.ExecContext(
			ctx,
			`UPDATE nodes SET
				parent_id = ?, local_name = ?, drive_name = ?, drive_id = NULL,
				base_revision_id = '', base_md5 = '', remote_revision_id = '', remote_md5 = '',
				remote_changed = 0, web_view_link = '', direct_pin = 0, dirty = 1, generation = generation + 1
			WHERE node_id = ?`,
			req.NewParentID, req.NewName, req.NewName, src.NodeID,
		); err != nil {
			return RenameLocalResult{}, nil, false, fmt.Errorf("strip drive identity on rename-away node %d: %w", src.NodeID, err)
		}

	// Outcome B: Non-directory overwrite of an existing Drive-backed dst.
	case !src.IsDir && dstOK && dst.DriveID != nil && *dst.DriveID != "":
		if srcCompleteLocal {
			if src.DriveID != nil && *src.DriveID != "" && !src.CanTrash {
				return RenameLocalResult{}, nil, false, fmt.Errorf("%w: replaced source %q cannot be trashed", ErrPermission, src.LocalName)
			}
			if !src.Dirty && src.DriveID != nil && *src.DriveID != "" {
				if err := b.prepareCleanHydratedBlobForDirtyLocked(src); err != nil {
					return RenameLocalResult{}, nil, false, err
				}
			} else if src.Size == 0 {
				if err := b.ensureEmptyBlobBeforeDirtyCommitLocked(src.NodeID, src.MTime); err != nil {
					return RenameLocalResult{}, nil, false, err
				}
			}
			liveSize := src.Size
			liveMTime := src.MTime
			if src.Dirty || src.DriveID == nil || *src.DriveID == "" {
				sz, mt, exists, sErr := b.statLocalBlobUnlocked(src.NodeID)
				if sErr != nil {
					return RenameLocalResult{}, nil, false, sErr
				}
				if exists {
					liveSize = sz
					liveMTime = mt
				}
			}
			keysDst, qtDst, rErr := retireReplacedNonDirDstTx(ctx, tx, dst, nowNano, false, true)
			if rErr != nil {
				return RenameLocalResult{}, nil, false, rErr
			}
			superseded = append(superseded, keysDst...)
			retiredNonDirIDs = append(retiredNonDirIDs, dst.NodeID)
			needWALCheckpoint = true
			res.RetiredNodeID = dst.NodeID
			if qtDst {
				res.QueuedUpload = true
			}

			keysSrc, qtSrc, cErr := cancelNonTrashOpsTx(ctx, tx, src.NodeID, nowNano)
			if cErr != nil {
				return RenameLocalResult{}, nil, false, cErr
			}
			superseded = append(superseded, keysSrc...)
			if qtSrc {
				res.QueuedUpload = true
			}
			mvRes, mvErr := tx.ExecContext(
				ctx,
				`UPDATE upload_queue SET node_id = ? WHERE node_id = ? AND op_type IN ('rename', 'move')`,
				src.NodeID, dst.NodeID,
			)
			if mvErr != nil {
				return RenameLocalResult{}, nil, false, fmt.Errorf("reparent pending rename/move ops %d -> %d: %w", dst.NodeID, src.NodeID, mvErr)
			}
			if ra, raErr := mvRes.RowsAffected(); raErr == nil && ra > 0 {
				res.QueuedUpload = true
			}
			if _, err := tx.ExecContext(ctx, `DELETE FROM chunks WHERE node_id = ?`, src.NodeID); err != nil {
				return RenameLocalResult{}, nil, false, fmt.Errorf("clear chunks on overwrite survivor %d: %w", src.NodeID, err)
			}
			if src.DriveID != nil && *src.DriveID != "" {
				if tErr := enqueueDetachedTrashTx(ctx, tx, *src.DriveID, nowNano); tErr != nil {
					return RenameLocalResult{}, nil, false, tErr
				}
				res.QueuedUpload = true
			}
			survDriveName := dst.DriveName
			if survDriveName == "" {
				survDriveName = req.NewName
			}
			newGen := src.Generation + 1
			combinedPin := src.DirectPin || dst.DirectPin
			if _, err := tx.ExecContext(
				ctx,
				`UPDATE nodes SET
					parent_id = ?, local_name = ?, drive_name = ?, mime_type = ?,
					drive_id = ?, base_revision_id = ?, base_md5 = ?,
					remote_revision_id = ?, remote_md5 = ?, remote_changed = ?,
					direct_pin = ?, web_view_link = ?,
					can_edit = ?, can_download = ?, can_trash = ?,
					size = ?, mtime = ?, dirty = 1, generation = ?
				WHERE node_id = ?`,
				req.NewParentID, req.NewName, survDriveName, dst.MimeType,
				*dst.DriveID, dst.BaseRevisionID, dst.BaseMD5,
				dst.RemoteRevisionID, dst.RemoteMD5, boolToInt(dst.RemoteChanged),
				boolToInt(combinedPin), dst.WebViewLink,
				boolToInt(dst.CanEdit), boolToInt(dst.CanDownload), boolToInt(dst.CanTrash),
				liveSize, liveMTime, newGen, src.NodeID,
			); err != nil {
				return RenameLocalResult{}, nil, false, fmt.Errorf("transfer drive identity to survivor %d: %w", src.NodeID, err)
			}
			if !req.SrcOpenWriteHandles && !IsIgnoredEditorTempName(req.NewName) {
				nid := src.NodeID
				if _, insErr := insertUploadOpTx(ctx, tx, UploadOp{
					OpType:       UploadOpUpdate,
					NodeID:       &nid,
					OpGeneration: newGen,
					PayloadJSON:  "{}",
					CreatedAt:    nowNano,
					RetryAfter:   nowNano,
				}); insErr != nil {
					return RenameLocalResult{}, nil, false, insErr
				}
				res.QueuedUpload = true
				res.QueuedContentUpload = true
			}
		} else {
			// Clean uncached/partially-cached Drive-backed src: keep src's drive_id and queue detached trash for dst (INV-FUSE-04).
			keysDst, _, rErr := retireReplacedNonDirDstTx(ctx, tx, dst, nowNano, true, false)
			if rErr != nil {
				return RenameLocalResult{}, nil, false, rErr
			}
			superseded = append(superseded, keysDst...)
			retiredNonDirIDs = append(retiredNonDirIDs, dst.NodeID)
			needWALCheckpoint = true
			res.RetiredNodeID = dst.NodeID

			combinedPin := src.DirectPin || dst.DirectPin
			if _, err := tx.ExecContext(
				ctx,
				`UPDATE nodes SET parent_id = ?, local_name = ?, drive_name = ?, direct_pin = ? WHERE node_id = ?`,
				req.NewParentID, req.NewName, newDriveName, boolToInt(combinedPin), src.NodeID,
			); err != nil {
				return RenameLocalResult{}, nil, false, fmt.Errorf("move incomplete clean survivor %d: %w", src.NodeID, err)
			}
			if qErr := queueMetadataRenameOrMoveTx(ctx, tx, src.NodeID, req.OldParentID, req.NewParentID, newDriveName, nowNano, inFlightOpID, *src.DriveID); qErr != nil {
				return RenameLocalResult{}, nil, false, qErr
			}
			res.QueuedUpload = true
		}

	// Outcome C: Directory overwrite (empty dst).
	case src.IsDir && dstOK && dst.IsDir:
		hasDstDriveID := dst.DriveID != nil && *dst.DriveID != ""
		if hasDstDriveID && !dst.CanTrash {
			return RenameLocalResult{}, nil, false, fmt.Errorf("%w: target directory %q cannot be trashed", ErrPermission, dst.LocalName)
		}
		keysDst, qtDst, cErr := cancelNonTrashOpsTx(ctx, tx, dst.NodeID, nowNano)
		if cErr != nil {
			return RenameLocalResult{}, nil, false, cErr
		}
		superseded = append(superseded, keysDst...)
		if qtDst {
			res.QueuedUpload = true
		}
		// Keep dst.drive_id on the trashed row so ApplyDirOverwriteConflict can restore dst_node_id if remote children appeared.
		if _, err := tx.ExecContext(ctx, `UPDATE nodes SET trashed = 1, direct_pin = 0 WHERE node_id = ?`, dst.NodeID); err != nil {
			return RenameLocalResult{}, nil, false, fmt.Errorf("mark overwritten dir %d trashed: %w", dst.NodeID, err)
		}
		res.RetiredNodeID = dst.NodeID

		combinedPin := src.DirectPin || dst.DirectPin
		hasSrcDriveID := src.DriveID != nil && *src.DriveID != ""
		nextDirGen := src.Generation
		if !hasSrcDriveID {
			nextDirGen = src.Generation + 1
		}
		if _, err := tx.ExecContext(
			ctx,
			`UPDATE nodes SET parent_id = ?, local_name = ?, drive_name = ?, direct_pin = ?, generation = ? WHERE node_id = ?`,
			req.NewParentID, req.NewName, newDriveName, boolToInt(combinedPin), nextDirGen, src.NodeID,
		); err != nil {
			return RenameLocalResult{}, nil, false, fmt.Errorf("move overwriting dir %d: %w", src.NodeID, err)
		}
		if hasSrcDriveID {
			if qErr := queueMetadataRenameOrMoveTx(ctx, tx, src.NodeID, req.OldParentID, req.NewParentID, newDriveName, nowNano, inFlightOpID, *src.DriveID); qErr != nil {
				return RenameLocalResult{}, nil, false, qErr
			}
			res.QueuedUpload = true
		} else {
			if ensureErr := ensureLocalDirCreateOpTx(ctx, tx, src.NodeID, nextDirGen, nowNano, inFlightOpID); ensureErr != nil {
				return RenameLocalResult{}, nil, false, ensureErr
			}
			res.QueuedUpload = true
		}
		if hasDstDriveID {
			payloadBytes, mErr := json.Marshal(dirOverwriteTrashPayload{
				CheckEmpty:       true,
				ReplacedByNodeID: src.NodeID,
				ParentNodeID:     req.NewParentID,
				OrigName:         req.NewName,
				DstNodeID:        dst.NodeID,
				DstDirectPin:     dst.DirectPin,
			})
			if mErr != nil {
				return RenameLocalResult{}, nil, false, fmt.Errorf("marshal dir overwrite trash payload: %w", mErr)
			}
			td := *dst.DriveID
			if _, insErr := insertUploadOpTx(ctx, tx, UploadOp{
				OpType:        UploadOpTrash,
				NodeID:        nil,
				TargetDriveID: &td,
				PayloadJSON:   string(payloadBytes),
				CreatedAt:     nowNano,
				RetryAfter:    nowNano,
			}); insErr != nil {
				return RenameLocalResult{}, nil, false, insErr
			}
			res.QueuedUpload = true
		}

	// Outcome D + E: Non-overwrite rename/move OR non-dir overwrite of local-only dst.
	default:
		inheritedDstPin := false
		if dstOK {
			inheritedDstPin = dst.DirectPin
			keysDst, qtDst, rErr := retireReplacedNonDirDstTx(ctx, tx, dst, nowNano, false, false)
			if rErr != nil {
				return RenameLocalResult{}, nil, false, rErr
			}
			superseded = append(superseded, keysDst...)
			retiredNonDirIDs = append(retiredNonDirIDs, dst.NodeID)
			needWALCheckpoint = true
			res.RetiredNodeID = dst.NodeID
			if qtDst {
				res.QueuedUpload = true
			}
		}
		combinedPin := src.DirectPin || inheritedDstPin

		switch {
		case src.IsDir && (src.DriveID == nil || *src.DriveID == ""):
			nextDirGen := src.Generation + 1
			if _, err := tx.ExecContext(
				ctx,
				`UPDATE nodes SET parent_id = ?, local_name = ?, drive_name = ?, direct_pin = ?, generation = ? WHERE node_id = ?`,
				req.NewParentID, req.NewName, newDriveName, boolToInt(combinedPin), nextDirGen, src.NodeID,
			); err != nil {
				return RenameLocalResult{}, nil, false, fmt.Errorf("rename local dir %d: %w", src.NodeID, err)
			}
			if ensureErr := ensureLocalDirCreateOpTx(ctx, tx, src.NodeID, nextDirGen, nowNano, inFlightOpID); ensureErr != nil {
				return RenameLocalResult{}, nil, false, ensureErr
			}
			res.QueuedUpload = true

		case !src.IsDir && (src.DriveID == nil || *src.DriveID == ""):
			if req.Reattach != nil && req.Reattach.DriveID != "" && IsIgnoredEditorTempName(src.LocalName) && !IsIgnoredEditorTempName(req.NewName) {
				keysSrc, qtSrc, cErr := cancelNonTrashOpsTx(ctx, tx, src.NodeID, nowNano)
				if cErr != nil {
					return RenameLocalResult{}, nil, false, cErr
				}
				superseded = append(superseded, keysSrc...)
				if qtSrc {
					res.QueuedUpload = true
				}
				newGen := max(src.Generation+1, req.Reattach.Generation+1)
				reattachPin := combinedPin || req.Reattach.DirectPin
				driveName := req.Reattach.DriveName
				if driveName == "" {
					driveName = req.NewName
				}
				if _, err := tx.ExecContext(
					ctx,
					`UPDATE nodes SET
						parent_id = ?, local_name = ?, drive_name = ?, drive_id = ?, mime_type = ?,
						base_revision_id = ?, base_md5 = ?, remote_revision_id = ?, remote_md5 = ?,
						remote_changed = ?, direct_pin = ?, web_view_link = ?,
						can_edit = ?, can_download = ?, can_trash = ?, dirty = 1, generation = ?
					WHERE node_id = ?`,
					req.NewParentID, req.NewName, driveName, req.Reattach.DriveID, req.Reattach.MimeType,
					req.Reattach.BaseRevisionID, req.Reattach.BaseMD5, req.Reattach.RemoteRevisionID, req.Reattach.RemoteMD5,
					boolToInt(req.Reattach.RemoteChanged), boolToInt(reattachPin), req.Reattach.WebViewLink,
					boolToInt(req.Reattach.CanEdit), boolToInt(req.Reattach.CanDownload), boolToInt(req.Reattach.CanTrash),
					newGen, src.NodeID,
				); err != nil {
					return RenameLocalResult{}, nil, false, fmt.Errorf("reattach rename node %d: %w", src.NodeID, err)
				}
				res.ConsumedReattach = true
				nid := src.NodeID
				if req.Reattach.PendingMetaOpType == UploadOpRename || req.Reattach.PendingMetaOpType == UploadOpMove {
					td := req.Reattach.DriveID
					if _, insErr := insertUploadOpTx(ctx, tx, UploadOp{
						OpType:        req.Reattach.PendingMetaOpType,
						NodeID:        &nid,
						TargetDriveID: &td,
						PayloadJSON:   req.Reattach.PendingMetaPayloadJSON,
						CreatedAt:     nowNano,
						RetryAfter:    nowNano,
					}); insErr != nil {
						return RenameLocalResult{}, nil, false, insErr
					}
					res.QueuedUpload = true
				}
				if !req.SrcOpenWriteHandles {
					if _, insErr := insertUploadOpTx(ctx, tx, UploadOp{
						OpType:       UploadOpUpdate,
						NodeID:       &nid,
						OpGeneration: newGen,
						PayloadJSON:  "{}",
						CreatedAt:    nowNano,
						RetryAfter:   nowNano,
					}); insErr != nil {
						return RenameLocalResult{}, nil, false, insErr
					}
					res.QueuedUpload = true
					res.QueuedContentUpload = true
				}
			} else if IsIgnoredEditorTempName(req.NewName) {
				keysSrc, qtSrc, cErr := cancelNonTrashOpsTx(ctx, tx, src.NodeID, nowNano)
				if cErr != nil {
					return RenameLocalResult{}, nil, false, cErr
				}
				superseded = append(superseded, keysSrc...)
				if qtSrc {
					res.QueuedUpload = true
				}
				if _, err := tx.ExecContext(
					ctx,
					`UPDATE nodes SET parent_id = ?, local_name = ?, drive_name = ?, direct_pin = ?, generation = generation + 1 WHERE node_id = ?`,
					req.NewParentID, req.NewName, req.NewName, boolToInt(combinedPin), src.NodeID,
				); err != nil {
					return RenameLocalResult{}, nil, false, fmt.Errorf("rename local file %d to ignored: %w", src.NodeID, err)
				}
			} else {
				keysSrc, _, qtSrc, cErr := cancelNodeOpsTx(ctx, tx, src.NodeID, nowNano, UploadOpCreate, UploadOpUpdate, UploadOpUtimens)
				if cErr != nil {
					return RenameLocalResult{}, nil, false, cErr
				}
				superseded = append(superseded, keysSrc...)
				if qtSrc {
					res.QueuedUpload = true
				}
				newGen := src.Generation + 1
				if _, err := tx.ExecContext(
					ctx,
					`UPDATE nodes SET parent_id = ?, local_name = ?, drive_name = ?, direct_pin = ?, dirty = 1, generation = ? WHERE node_id = ?`,
					req.NewParentID, req.NewName, req.NewName, boolToInt(combinedPin), newGen, src.NodeID,
				); err != nil {
					return RenameLocalResult{}, nil, false, fmt.Errorf("promote local temp file %d: %w", src.NodeID, err)
				}
				if !req.SrcOpenWriteHandles {
					nid := src.NodeID
					if _, insErr := insertUploadOpTx(ctx, tx, UploadOp{
						OpType:       UploadOpCreate,
						NodeID:       &nid,
						OpGeneration: newGen,
						PayloadJSON:  "{}",
						CreatedAt:    nowNano,
						RetryAfter:   nowNano,
					}); insErr != nil {
						return RenameLocalResult{}, nil, false, insErr
					}
					res.QueuedUpload = true
					res.QueuedContentUpload = true
				}
			}

		default:
			if _, err := tx.ExecContext(
				ctx,
				`UPDATE nodes SET parent_id = ?, local_name = ?, drive_name = ?, direct_pin = ? WHERE node_id = ?`,
				req.NewParentID, req.NewName, newDriveName, boolToInt(combinedPin), src.NodeID,
			); err != nil {
				return RenameLocalResult{}, nil, false, fmt.Errorf("rename drive node %d: %w", src.NodeID, err)
			}
			driveID := ""
			if src.DriveID != nil {
				driveID = *src.DriveID
			}
			if qErr := queueMetadataRenameOrMoveTx(ctx, tx, src.NodeID, req.OldParentID, req.NewParentID, newDriveName, nowNano, inFlightOpID, driveID); qErr != nil {
				return RenameLocalResult{}, nil, false, qErr
			}
			res.QueuedUpload = true
			if !src.IsDir && src.Dirty && !req.SrcOpenWriteHandles {
				staleRows, qErr := tx.QueryContext(
					ctx,
					`SELECT op_id, op_type, op_generation, payload_json
					FROM upload_queue
					WHERE node_id = ? AND op_type = 'update' AND op_generation != ?`,
					src.NodeID, src.Generation,
				)
				if qErr != nil {
					return RenameLocalResult{}, nil, false, fmt.Errorf("query stale update ops on dirty rename %d: %w", src.NodeID, qErr)
				}
				staleKeys, conflictIDs, scanErr := scanCancelOpsRowsTx(staleRows, fmt.Sprintf("stale update ops for node %d", src.NodeID))
				if scanErr != nil {
					return RenameLocalResult{}, nil, false, scanErr
				}
				superseded = append(superseded, staleKeys...)
				if _, delErr := tx.ExecContext(ctx, `DELETE FROM upload_queue WHERE node_id = ? AND op_type = 'update' AND op_generation != ?`, src.NodeID, src.Generation); delErr != nil {
					return RenameLocalResult{}, nil, false, fmt.Errorf("prune stale update ops on dirty rename %d: %w", src.NodeID, delErr)
				}
				for _, cid := range conflictIDs {
					if tErr := enqueueDetachedTrashTx(ctx, tx, cid, nowNano); tErr != nil {
						return RenameLocalResult{}, nil, false, tErr
					}
					res.QueuedUpload = true
				}
				if uErr := expediteDirtyUpdateTx(ctx, tx, src.NodeID, src.Generation, nowNano); uErr != nil {
					return RenameLocalResult{}, nil, false, uErr
				}
				res.QueuedContentUpload = true
			}
		}
	}

	updatedSrc, err := getNodeWith(ctx, tx, src.NodeID)
	if err != nil {
		return RenameLocalResult{}, nil, false, err
	}
	res.SurvivingNode = updatedSrc
	res.NowEffectivelyPinned = updatedSrc.DirectPin || newParentPinned

	if err := tx.Commit(); err != nil {
		return RenameLocalResult{}, nil, false, fmt.Errorf("commit RenameLocal: %w", err)
	}
	committed = true
	return res, nil, false, nil
}

func retireReplacedNonDirDstTx(ctx context.Context, tx *sql.Tx, dst Node, nowNano int64, queueDstTrash, preserveRenameMove bool) ([]uploadSnapKey, bool, error) {
	if queueDstTrash && !dst.CanTrash {
		return nil, false, fmt.Errorf("%w: target %q cannot be trashed", ErrPermission, dst.LocalName)
	}
	var (
		keys        []uploadSnapKey
		queuedTrash bool
		err         error
	)
	if preserveRenameMove {
		keys, _, queuedTrash, err = cancelNodeOpsTx(ctx, tx, dst.NodeID, nowNano, UploadOpCreate, UploadOpUpdate, UploadOpUtimens)
	} else {
		keys, queuedTrash, err = cancelNonTrashOpsTx(ctx, tx, dst.NodeID, nowNano)
	}
	if err != nil {
		return nil, false, err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM chunks WHERE node_id = ?`, dst.NodeID); err != nil {
		return nil, false, fmt.Errorf("clear chunks on replaced node %d: %w", dst.NodeID, err)
	}
	if _, err := tx.ExecContext(
		ctx,
		`UPDATE nodes SET trashed = 1, direct_pin = 0, dirty = 0, drive_id = NULL, generation = generation + 1 WHERE node_id = ?`,
		dst.NodeID,
	); err != nil {
		return nil, false, fmt.Errorf("retire replaced node %d: %w", dst.NodeID, err)
	}
	if queueDstTrash && dst.DriveID != nil && *dst.DriveID != "" {
		if tErr := enqueueDetachedTrashTx(ctx, tx, *dst.DriveID, nowNano); tErr != nil {
			return nil, false, tErr
		}
		queuedTrash = true
	}
	return keys, queuedTrash, nil
}

func ensureLocalDirCreateOpTx(ctx context.Context, tx *sql.Tx, nodeID, newGen, nowNano, inFlightOpID int64) error {
	rows, err := tx.QueryContext(
		ctx,
		`SELECT op_id, payload_json FROM upload_queue WHERE node_id = ? AND op_type = 'create' ORDER BY op_id ASC`,
		nodeID,
	)
	if err != nil {
		return fmt.Errorf("check dir create op for %d: %w", nodeID, err)
	}
	type pendingDirCreate struct {
		opID       int64
		payloadRaw string
	}
	var (
		hasInFlight bool
		pendingOps  []pendingDirCreate
	)
	for rows.Next() {
		var (
			opID       int64
			payloadRaw string
		)
		if scanErr := rows.Scan(&opID, &payloadRaw); scanErr != nil {
			_ = rows.Close()
			return fmt.Errorf("scan dir create op for %d: %w", nodeID, scanErr)
		}
		if opID == inFlightOpID && inFlightOpID > 0 {
			hasInFlight = true
			continue
		}
		pendingOps = append(pendingOps, pendingDirCreate{opID: opID, payloadRaw: payloadRaw})
	}
	if rErr := rows.Err(); rErr != nil {
		_ = rows.Close()
		return fmt.Errorf("iterate dir create ops for %d: %w", nodeID, rErr)
	}
	_ = rows.Close()

	if len(pendingOps) > 0 {
		for _, item := range pendingOps {
			if trimmed := strings.TrimSpace(item.payloadRaw); trimmed != "" && trimmed != "{}" {
				var p struct {
					PregeneratedID string `json:"pregenerated_id"`
				}
				if jErr := json.Unmarshal([]byte(trimmed), &p); jErr == nil {
					if pregenID := strings.TrimSpace(p.PregeneratedID); pregenID != "" {
						if tErr := enqueueDetachedTrashTx(ctx, tx, pregenID, nowNano); tErr != nil {
							return tErr
						}
					}
				}
			}
			if _, updErr := tx.ExecContext(
				ctx,
				`UPDATE upload_queue SET op_generation = ?, payload_json = '{}' WHERE op_id = ?`,
				newGen, item.opID,
			); updErr != nil {
				return fmt.Errorf("update dir create op %d generation for %d: %w", item.opID, nodeID, updErr)
			}
		}
		return nil
	}
	if hasInFlight {
		return nil
	}
	nid := nodeID
	_, insErr := insertUploadOpTx(ctx, tx, UploadOp{
		OpType:       UploadOpCreate,
		NodeID:       &nid,
		OpGeneration: newGen,
		PayloadJSON:  "{}",
		CreatedAt:    nowNano,
		RetryAfter:   nowNano,
	})
	return insErr
}

func expediteDirtyUpdateTx(ctx context.Context, tx *sql.Tx, nodeID, gen, nowNano int64) error {
	res, err := tx.ExecContext(
		ctx,
		`UPDATE upload_queue SET retry_after = MIN(retry_after, ?) WHERE node_id = ? AND op_type = 'update' AND op_generation = ?`,
		nowNano, nodeID, gen,
	)
	if err != nil {
		return fmt.Errorf("expedite update op for node %d: %w", nodeID, err)
	}
	if rows, raErr := res.RowsAffected(); raErr == nil && rows > 0 {
		return nil
	}
	nid := nodeID
	_, insErr := insertUploadOpTx(ctx, tx, UploadOp{
		OpType:       UploadOpUpdate,
		NodeID:       &nid,
		OpGeneration: gen,
		PayloadJSON:  "{}",
		CreatedAt:    nowNano,
		RetryAfter:   nowNano,
	})
	return insErr
}

func (b *BlobStore) statLocalBlobUnlocked(nodeID int64) (size int64, mtimeNano int64, exists bool, err error) {
	path, err := b.blobPath(nodeID)
	if err != nil {
		return 0, 0, false, err
	}
	info, exists, lErr := lstatRegularBlob(path)
	if lErr != nil || !exists {
		return 0, 0, exists, lErr
	}
	return info.Size(), info.ModTime().UnixNano(), true, nil
}

// TrashOrDeleteLocalChild atomically removes a local-only child or marks a
// Drive-backed child trashed (INV-DATA-01: trashed=true only), enforcing
// can_trash and reclaiming local blobs without downloading remote content.
func (b *BlobStore) TrashOrDeleteLocalChild(ctx context.Context, parentID int64, name string, expectDir bool) (TrashResult, error) {
	if ctx == nil {
		return TrashResult{}, errors.New("TrashOrDeleteLocalChild: context must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return TrashResult{}, err
	}
	if parentID < RootNodeID {
		return TrashResult{}, fmt.Errorf("TrashOrDeleteLocalChild requires parent_id >= %d", RootNodeID)
	}
	if !IsValidPOSIXName(name) {
		return TrashResult{}, syscall.EINVAL
	}

	var lockedIDs []int64
	if childPreview, err := b.store.LookupChild(ctx, parentID, name); err == nil {
		lockedIDs = append(lockedIDs, childPreview.NodeID)
	} else if !errors.Is(err, ErrNotFound) {
		return TrashResult{}, err
	}

	for attempt := 0; attempt <= maxRenameTrashRetries; attempt++ {
		res, freshIDs, retry, err := b.trashOrDeleteAttempt(ctx, parentID, name, expectDir, lockedIDs)
		if !retry {
			return res, err
		}
		lockedIDs = freshIDs
	}
	return TrashResult{}, fmt.Errorf("TrashOrDeleteLocalChild conflicted after %d retries", maxRenameTrashRetries)
}

func (b *BlobStore) trashOrDeleteAttempt(
	ctx context.Context,
	parentID int64,
	name string,
	expectDir bool,
	lockedIDs []int64,
) (TrashResult, []int64, bool, error) {
	var (
		superseded        []uploadSnapKey
		retiredNonDirIDs  []int64
		needWALCheckpoint bool
		committed         bool
	)
	defer func() {
		if committed {
			b.cleanupRetiredNonDirArtifacts(ctx, retiredNonDirIDs, needWALCheckpoint)
			b.store.notifyUploadOpsSuperseded(superseded)
		}
	}()

	unlock := b.lockNodes(lockedIDs...)
	defer unlock()

	if err := b.store.pinGate.acquireExclusive(ctx); err != nil {
		return TrashResult{}, nil, false, err
	}
	defer b.store.pinGate.releaseExclusive()

	for _, id := range lockedIDs {
		if id > RootNodeID {
			if err := b.resolveOutstandingUndoJournalLocked(ctx, id); err != nil {
				return TrashResult{}, nil, false, err
			}
		}
	}

	tx, err := b.store.writer.BeginTx(ctx, nil)
	if err != nil {
		return TrashResult{}, nil, false, fmt.Errorf("begin TrashOrDeleteLocalChild tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	parent, err := getNodeWith(ctx, tx, parentID)
	if err != nil {
		return TrashResult{}, nil, false, err
	}
	if parent.Trashed {
		return TrashResult{}, nil, false, fmt.Errorf("%w: parent %d trashed", ErrNotFound, parentID)
	}
	if !parent.IsDir {
		return TrashResult{}, nil, false, fmt.Errorf("%w: parent %d", ErrNotDir, parentID)
	}
	if !parent.CanEdit {
		return TrashResult{}, nil, false, fmt.Errorf("%w: parent %d read-only", ErrPermission, parentID)
	}

	child, childOK, err := lookupChildTx(ctx, tx, parentID, name)
	if err != nil {
		return TrashResult{}, nil, false, err
	}
	if !childOK {
		return TrashResult{}, nil, false, fmt.Errorf("%w: %q under %d", ErrNotFound, name, parentID)
	}
	if !sameIDSet(lockedIDs, []int64{child.NodeID}) {
		return TrashResult{}, []int64{child.NodeID}, true, nil
	}

	if expectDir && !child.IsDir {
		return TrashResult{}, nil, false, fmt.Errorf("%w: %q", ErrNotDir, name)
	}
	if !expectDir && child.IsDir {
		return TrashResult{}, nil, false, fmt.Errorf("%w: %q", ErrIsDir, name)
	}
	if !child.CanTrash {
		return TrashResult{}, nil, false, fmt.Errorf("%w: %q has can_trash=false", ErrPermission, name)
	}
	if expectDir {
		var hasChildren bool
		if cErr := tx.QueryRowContext(
			ctx,
			`SELECT EXISTS(SELECT 1 FROM nodes WHERE parent_id = ? AND trashed = 0)`,
			child.NodeID,
		).Scan(&hasChildren); cErr != nil {
			return TrashResult{}, nil, false, fmt.Errorf("check children of dir %d: %w", child.NodeID, cErr)
		}
		if hasChildren {
			return TrashResult{}, nil, false, fmt.Errorf("%w: %q", ErrNotEmpty, name)
		}
	}

	nowNano := time.Now().UnixNano()
	keys, queuedTrash, cErr := cancelNonTrashOpsTx(ctx, tx, child.NodeID, nowNano)
	if cErr != nil {
		return TrashResult{}, nil, false, cErr
	}
	superseded = append(superseded, keys...)

	if !child.IsDir {
		if _, err := tx.ExecContext(ctx, `DELETE FROM chunks WHERE node_id = ?`, child.NodeID); err != nil {
			return TrashResult{}, nil, false, fmt.Errorf("delete chunks for trashed node %d: %w", child.NodeID, err)
		}
		retiredNonDirIDs = append(retiredNonDirIDs, child.NodeID)
		needWALCheckpoint = true
	}

	if child.DriveID == nil || *child.DriveID == "" {
		if child.IsDir {
			// Prune only leaf local-only trashed children so FK references stay valid and Drive tombstones stay intact.
			if _, err := tx.ExecContext(
				ctx,
				`DELETE FROM nodes
				WHERE parent_id = ? AND trashed = 1 AND drive_id IS NULL
				  AND NOT EXISTS (SELECT 1 FROM nodes gc WHERE gc.parent_id = nodes.node_id)`,
				child.NodeID,
			); err != nil {
				return TrashResult{}, nil, false, fmt.Errorf("prune trashed children of local dir %d: %w", child.NodeID, err)
			}
			var refChild bool
			if rErr := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM nodes WHERE parent_id = ?)`, child.NodeID).Scan(&refChild); rErr != nil {
				return TrashResult{}, nil, false, fmt.Errorf("check child references of local dir %d: %w", child.NodeID, rErr)
			}
			if refChild {
				if _, uErr := tx.ExecContext(
					ctx,
					`UPDATE nodes SET trashed = 1, direct_pin = 0, dirty = 0, generation = generation + 1 WHERE node_id = ?`,
					child.NodeID,
				); uErr != nil {
					return TrashResult{}, nil, false, fmt.Errorf("mark local dir %d trashed: %w", child.NodeID, uErr)
				}
			} else if _, dErr := tx.ExecContext(ctx, `DELETE FROM nodes WHERE node_id = ? AND drive_id IS NULL`, child.NodeID); dErr != nil {
				return TrashResult{}, nil, false, fmt.Errorf("delete local node %d: %w", child.NodeID, dErr)
			}
		} else if _, err := tx.ExecContext(ctx, `DELETE FROM nodes WHERE node_id = ? AND drive_id IS NULL`, child.NodeID); err != nil {
			return TrashResult{}, nil, false, fmt.Errorf("delete local node %d: %w", child.NodeID, err)
		}
	} else {
		if _, err := tx.ExecContext(
			ctx,
			`UPDATE nodes SET trashed = 1, direct_pin = 0, dirty = 0, generation = generation + 1 WHERE node_id = ?`,
			child.NodeID,
		); err != nil {
			return TrashResult{}, nil, false, fmt.Errorf("mark node %d trashed: %w", child.NodeID, err)
		}
		if tErr := enqueueDetachedTrashTx(ctx, tx, *child.DriveID, nowNano); tErr != nil {
			return TrashResult{}, nil, false, tErr
		}
		queuedTrash = true
	}

	if err := tx.Commit(); err != nil {
		return TrashResult{}, nil, false, fmt.Errorf("commit TrashOrDeleteLocalChild: %w", err)
	}
	committed = true
	return TrashResult{
		TrashedNode: child,
		QueuedTrash: queuedTrash,
	}, nil, false, nil
}

// TrashSubtree atomically trashes an active file or non-empty folder subtree when
// moving into virtual .Trash-$UID/files/, reclaiming local blobs with zero downloads.
func (b *BlobStore) TrashSubtree(ctx context.Context, parentID int64, name string) (TrashSubtreeResult, error) {
	if ctx == nil {
		return TrashSubtreeResult{}, errors.New("TrashSubtree: context must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return TrashSubtreeResult{}, err
	}
	if parentID < RootNodeID {
		return TrashSubtreeResult{}, fmt.Errorf("TrashSubtree requires parent_id >= %d", RootNodeID)
	}
	if !IsValidPOSIXName(name) {
		return TrashSubtreeResult{}, syscall.EINVAL
	}

	var lockedIDs []int64
	if srcPreview, err := b.store.LookupChild(ctx, parentID, name); err == nil {
		if subNodes, sErr := b.store.ListSubtreeNodes(ctx, srcPreview.NodeID); sErr == nil {
			for _, sn := range subNodes {
				lockedIDs = append(lockedIDs, sn.NodeID)
			}
		} else {
			lockedIDs = append(lockedIDs, srcPreview.NodeID)
		}
	} else if !errors.Is(err, ErrNotFound) {
		return TrashSubtreeResult{}, err
	}

	for attempt := 0; attempt <= maxRenameTrashRetries; attempt++ {
		res, freshIDs, retry, err := b.trashSubtreeAttempt(ctx, parentID, name, lockedIDs)
		if !retry {
			return res, err
		}
		lockedIDs = freshIDs
	}
	return TrashSubtreeResult{}, fmt.Errorf("TrashSubtree conflicted after %d retries", maxRenameTrashRetries)
}

func (b *BlobStore) trashSubtreeAttempt(
	ctx context.Context,
	parentID int64,
	name string,
	lockedIDs []int64,
) (TrashSubtreeResult, []int64, bool, error) {
	var (
		superseded        []uploadSnapKey
		retiredNonDirIDs  []int64
		needWALCheckpoint bool
		committed         bool
	)
	defer func() {
		if committed {
			b.cleanupRetiredNonDirArtifacts(ctx, retiredNonDirIDs, needWALCheckpoint)
			b.store.notifyUploadOpsSuperseded(superseded)
		}
	}()

	unlock := b.lockNodes(lockedIDs...)
	defer unlock()

	if err := b.store.pinGate.acquireExclusive(ctx); err != nil {
		return TrashSubtreeResult{}, nil, false, err
	}
	defer b.store.pinGate.releaseExclusive()

	for _, id := range lockedIDs {
		if id > RootNodeID {
			if err := b.resolveOutstandingUndoJournalLocked(ctx, id); err != nil {
				return TrashSubtreeResult{}, nil, false, err
			}
		}
	}

	tx, err := b.store.writer.BeginTx(ctx, nil)
	if err != nil {
		return TrashSubtreeResult{}, nil, false, fmt.Errorf("begin TrashSubtree tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	parent, err := getNodeWith(ctx, tx, parentID)
	if err != nil {
		return TrashSubtreeResult{}, nil, false, err
	}
	if parent.Trashed {
		return TrashSubtreeResult{}, nil, false, fmt.Errorf("%w: parent %d trashed", ErrNotFound, parentID)
	}
	if !parent.IsDir {
		return TrashSubtreeResult{}, nil, false, fmt.Errorf("%w: parent %d", ErrNotDir, parentID)
	}
	if !parent.CanEdit {
		return TrashSubtreeResult{}, nil, false, fmt.Errorf("%w: parent %d read-only", ErrPermission, parentID)
	}

	src, srcOK, err := lookupChildTx(ctx, tx, parentID, name)
	if err != nil {
		return TrashSubtreeResult{}, nil, false, err
	}
	if !srcOK {
		return TrashSubtreeResult{}, nil, false, fmt.Errorf("%w: %q under %d", ErrNotFound, name, parentID)
	}

	subNodes, err := queryRows(ctx, tx, "list subtree tx", listSubtreeNodesSQL, scanNode, src.NodeID)
	if err != nil {
		return TrashSubtreeResult{}, nil, false, err
	}
	freshIDs := make([]int64, 0, len(subNodes))
	for _, sn := range subNodes {
		freshIDs = append(freshIDs, sn.NodeID)
	}
	if !sameIDSet(lockedIDs, freshIDs) {
		return TrashSubtreeResult{}, freshIDs, true, nil
	}

	if !src.CanTrash {
		return TrashSubtreeResult{}, nil, false, fmt.Errorf("%w: %q has can_trash=false", ErrPermission, name)
	}

	nowNano := time.Now().UnixNano()
	queuedTrash := false
	srcHasDriveID := src.DriveID != nil && *src.DriveID != ""

	needsDetached := make(map[int64]bool, len(subNodes))
	for _, sn := range subNodes {
		if sn.NodeID == src.NodeID || sn.DriveID == nil || *sn.DriveID == "" {
			continue
		}
		hasPendingMove := false
		if mErr := tx.QueryRowContext(
			ctx,
			`SELECT EXISTS(SELECT 1 FROM upload_queue WHERE node_id = ? AND op_type = 'move')`,
			sn.NodeID,
		).Scan(&hasPendingMove); mErr != nil {
			return TrashSubtreeResult{}, nil, false, fmt.Errorf("check pending move on descendant %d: %w", sn.NodeID, mErr)
		}
		if !srcHasDriveID || hasPendingMove {
			if !sn.CanTrash {
				return TrashSubtreeResult{}, nil, false, fmt.Errorf("%w: descendant %q has can_trash=false", ErrPermission, sn.LocalName)
			}
			needsDetached[sn.NodeID] = true
		}
	}

	for _, sn := range subNodes {
		keys, qt, cErr := cancelNonTrashOpsTx(ctx, tx, sn.NodeID, nowNano)
		if cErr != nil {
			return TrashSubtreeResult{}, nil, false, cErr
		}
		superseded = append(superseded, keys...)
		if qt {
			queuedTrash = true
		}

		if needsDetached[sn.NodeID] {
			if tErr := enqueueDetachedTrashTx(ctx, tx, *sn.DriveID, nowNano); tErr != nil {
				return TrashSubtreeResult{}, nil, false, tErr
			}
			queuedTrash = true
		}

		if !sn.IsDir {
			if _, err := tx.ExecContext(ctx, `DELETE FROM chunks WHERE node_id = ?`, sn.NodeID); err != nil {
				return TrashSubtreeResult{}, nil, false, fmt.Errorf("delete chunks for trashed subtree node %d: %w", sn.NodeID, err)
			}
			retiredNonDirIDs = append(retiredNonDirIDs, sn.NodeID)
			needWALCheckpoint = true
		}

		if _, err := tx.ExecContext(
			ctx,
			`UPDATE nodes SET trashed = 1, direct_pin = 0, dirty = 0, generation = generation + 1 WHERE node_id = ?`,
			sn.NodeID,
		); err != nil {
			return TrashSubtreeResult{}, nil, false, fmt.Errorf("mark subtree node %d trashed: %w", sn.NodeID, err)
		}
	}

	if srcHasDriveID {
		if tErr := enqueueDetachedTrashTx(ctx, tx, *src.DriveID, nowNano); tErr != nil {
			return TrashSubtreeResult{}, nil, false, tErr
		}
		queuedTrash = true
	}

	if err := tx.Commit(); err != nil {
		return TrashSubtreeResult{}, nil, false, fmt.Errorf("commit TrashSubtree: %w", err)
	}
	committed = true
	return TrashSubtreeResult{
		Node:        src,
		QueuedTrash: queuedTrash,
	}, nil, false, nil
}

// ApplyDirOverwriteConflict resolves a directory-overwrite conflict where
// target dst still had remote children: renames surviving src locally to
// conflictName, restores dst (reactivating its existing node_id), upserts dst's
// remote subtree children topologically, and deletes opID in one tx.
func (s *Store) ApplyDirOverwriteConflict(
	ctx context.Context,
	opID, replacedByNodeID, parentNodeID int64,
	origName, conflictName string,
	dstNode Node,
	subtreeEntries []CrawlEntry,
) (dstRestoredNodeID int64, err error) {
	if ctx == nil {
		return 0, errors.New("ApplyDirOverwriteConflict: context must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if opID <= 0 || parentNodeID < RootNodeID || dstNode.DriveID == nil || *dstNode.DriveID == "" {
		return 0, errors.New("ApplyDirOverwriteConflict requires valid opID, parentNodeID, and dst DriveID")
	}

	if replacedByNodeID > RootNodeID {
		unlock := s.LockNode(replacedByNodeID)
		defer unlock()
	}

	if err := s.pinGate.acquireExclusive(ctx); err != nil {
		return 0, err
	}
	defer s.pinGate.releaseExclusive()

	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("begin ApplyDirOverwriteConflict tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if replacedByNodeID > RootNodeID {
		src, sErr := getNodeWith(ctx, tx, replacedByNodeID)
		if sErr != nil && !errors.Is(sErr, ErrNotFound) {
			return 0, sErr
		}
		if sErr == nil && !src.Trashed && src.ParentID != nil && *src.ParentID == parentNodeID &&
			(src.LocalName == origName || src.DriveName == origName) {
			allocName, allocErr := AllocateUniqueLocalNameTx(ctx, tx, parentNodeID, conflictName, src.NodeID)
			if allocErr != nil {
				return 0, allocErr
			}
			if _, updErr := tx.ExecContext(
				ctx,
				`UPDATE nodes SET local_name = ?, drive_name = ? WHERE node_id = ?`,
				allocName, conflictName, src.NodeID,
			); updErr != nil {
				return 0, fmt.Errorf("rename conflicted overwriting dir %d: %w", src.NodeID, updErr)
			}
		}
	}

	effectiveParentID := parentNodeID
	if effectiveParentID != RootNodeID {
		pNode, pErr := getNodeWith(ctx, tx, effectiveParentID)
		if errors.Is(pErr, ErrNotFound) || (pErr == nil && (pNode.Trashed || !pNode.IsDir)) {
			effectiveParentID = RootNodeID
		} else if pErr != nil {
			return 0, fmt.Errorf("check parent %d for conflicted dir: %w", parentNodeID, pErr)
		}
	}

	var existingDstID int64
	if dErr := tx.QueryRowContext(ctx, `SELECT node_id FROM nodes WHERE drive_id = ? LIMIT 1`, *dstNode.DriveID).Scan(&existingDstID); dErr != nil && !errors.Is(dErr, sql.ErrNoRows) {
		return 0, fmt.Errorf("lookup existing conflicted dst %q: %w", *dstNode.DriveID, dErr)
	}
	restoredLocalName, allocErr := AllocateUniqueLocalNameTx(ctx, tx, effectiveParentID, origName, existingDstID)
	if allocErr != nil {
		return 0, allocErr
	}

	pid := effectiveParentID
	dstNode.ParentID = &pid
	dstNode.LocalName = restoredLocalName
	dstNode.Trashed = false
	dstNode.IsDir = true
	if dstNode.DriveName == "" {
		dstNode.DriveName = origName
	}

	restoredDst, totalChunksDeleted, _, err := upsertNodeWithMetaTx(ctx, tx, dstNode)
	if err != nil {
		return 0, fmt.Errorf("restore conflicted target dir %q: %w", *dstNode.DriveID, err)
	}
	if dstNode.DirectPin {
		if _, pErr := tx.ExecContext(ctx, `UPDATE nodes SET direct_pin = 1 WHERE node_id = ?`, restoredDst.NodeID); pErr != nil {
			return 0, fmt.Errorf("restore direct_pin on conflicted target dir %d: %w", restoredDst.NodeID, pErr)
		}
	}

	driveToNodeID := map[string]int64{*dstNode.DriveID: restoredDst.NodeID}
	for _, entry := range subtreeEntries {
		pNodeID, ok := driveToNodeID[entry.ParentDriveID]
		if !ok {
			continue
		}
		n := entry.Node
		childPID := pNodeID
		n.ParentID = &childPID
		upserted, delChunks, _, upErr := upsertNodeWithMetaTx(ctx, tx, n)
		if upErr != nil {
			return 0, fmt.Errorf("restore conflicted child %q: %w", *n.DriveID, upErr)
		}
		totalChunksDeleted += delChunks
		if upserted.IsDir && upserted.DriveID != nil {
			driveToNodeID[*upserted.DriveID] = upserted.NodeID
		}
	}

	if _, err := tx.ExecContext(ctx, `DELETE FROM upload_queue WHERE op_id = ?`, opID); err != nil {
		return 0, fmt.Errorf("delete resolved dir conflict op %d: %w", opID, err)
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("commit ApplyDirOverwriteConflict: %w", err)
	}
	if totalChunksDeleted > 0 {
		_ = checkpointWALFull(ctx, s.writer)
	}
	return restoredDst.NodeID, nil
}

// RollbackReattachedNode deletes an unexposed reattached node row and cleans
// up any uncommitted local blob file and durability cache entry under lockNode.
func (b *BlobStore) RollbackReattachedNode(ctx context.Context, nodeID int64) error {
	if ctx == nil {
		return errors.New("BlobStore.RollbackReattachedNode: context must not be nil")
	}
	if nodeID <= RootNodeID {
		return nil
	}
	path, err := b.blobPath(nodeID)
	if err != nil {
		return err
	}

	unlock := b.lockNode(nodeID)
	defer unlock()

	if err := b.store.rollbackReattachedNodeLocked(ctx, nodeID); err != nil {
		return err
	}
	b.clearBlobDurable(nodeID)
	if rmErr := os.Remove(path); rmErr == nil {
		_ = b.syncDir(b.dir)
	} else if !os.IsNotExist(rmErr) {
		return fmt.Errorf("remove rollback reattached blob %d: %w", nodeID, rmErr)
	}
	return nil
}
