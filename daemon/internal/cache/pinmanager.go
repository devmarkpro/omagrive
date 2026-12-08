package cache

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"

	"github.com/devmarkpro/omagrive/daemon/internal/store"
)

var (
	// ErrPinnedByAncestor indicates Remove Local Copy was refused because an active ancestor folder is pinned.
	ErrPinnedByAncestor = store.ErrPinnedByAncestor
	// ErrUnsyncedChanges indicates Remove Local Copy was refused because unsynced local edits exist.
	ErrUnsyncedChanges = store.ErrUnsyncedChanges
)

// PinnedByAncestorError describes a Remove Local Copy refusal caused by an active pinned ancestor folder.
type PinnedByAncestorError = store.PinnedByAncestorError

// PinResult describes the outcome of Pin ("Keep Downloaded").
type PinResult struct {
	NodeID          int64
	EstimatedBytes  int64
	AlreadyPinned   bool
	NoOp            bool
	QueuedHydration bool
}

// UnpinResult describes the outcome of Unpin ("Remove Local Copy").
type UnpinResult struct {
	NodeID          int64
	RemovedCount    int
	FreedBytes      int64
	KeptDirtyCount  int
	KeptPinnedCount int
	KeptOpenCount   int
}

// MoveEffect describes pin/cache side effects evaluated after moving a node.
type MoveEffect struct {
	NodeID               int64
	EffectivelyPinned    bool
	QueuedHydration      bool
	DemotedToNormalCache bool
	RemainedPinned       bool
}

// PinManagerOptions configures PinManager dependencies.
type PinManagerOptions struct {
	Store     *store.Store
	Blobs     *store.BlobStore
	Hydrator  *Hydrator
	Evictor   *Evictor
	DiskGuard *DiskGuard
	BlobsDir  string
	Logger    *slog.Logger
}

// PinManager coordinates "Keep Downloaded", "Remove Local Copy", and move-driven
// pin/eviction transitions while maintaining lock ordering strictly outside
// store.pinGate, BlobStore.lockNode, and Evictor.evictMu (INV-DATA-02, INV-DATA-04).
type PinManager struct {
	cacheDeps
	hydrator  *Hydrator
	evictor   *Evictor
	diskGuard *DiskGuard
	blobsDir  string

	pinMu sync.Mutex
}

// NewPinManager validates dependencies and constructs a PinManager.
func NewPinManager(opts PinManagerOptions) (*PinManager, error) {
	deps, err := validateCacheDeps("cache.NewPinManager", opts.Store, opts.Blobs, opts.Logger)
	if err != nil {
		return nil, err
	}
	blobsDir := strings.TrimSpace(opts.BlobsDir)
	if blobsDir == "" {
		return nil, errors.New("cache.NewPinManager requires non-empty BlobsDir")
	}
	dg := opts.DiskGuard
	if dg == nil {
		dg = NewDiskGuard(DiskGuardOptions{})
	}
	return &PinManager{
		cacheDeps: deps,
		hydrator:  opts.Hydrator,
		evictor:   opts.Evictor,
		diskGuard: dg,
		blobsDir:  blobsDir,
	}, nil
}

func validatePinTarget(ctx context.Context, op string, nodeID int64) error {
	if ctx == nil {
		return fmt.Errorf("%s: context must not be nil", op)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if nodeID < store.RootNodeID {
		return fmt.Errorf("%s: invalid node_id %d", op, nodeID)
	}
	return nil
}

func (m *PinManager) notifyHydrator() {
	if m.hydrator != nil {
		m.hydrator.Notify()
	}
}

func (m *PinManager) wakeHydrator() {
	if m.hydrator != nil {
		m.hydrator.Wake()
	}
}

func (m *PinManager) triggerEvictor() {
	if m.evictor != nil {
		m.evictor.Trigger()
	}
}

func (m *PinManager) cancelDeferredRemovalForPin(ctx context.Context, node store.Node) {
	if m.evictor == nil {
		return
	}
	if !node.IsDir {
		m.evictor.cancelDeferredRemoval(node.NodeID)
		return
	}
	if !m.evictor.hasDeferredRemovals() {
		return
	}
	nodes, err := m.store.ListSubtreeNodes(ctx, node.NodeID)
	if err != nil {
		return
	}
	for _, n := range nodes {
		m.evictor.cancelDeferredRemoval(n.NodeID)
	}
}

// Pin marks nodeID as directly pinned ("Keep Downloaded") after checking free
// disk space minus the 2 GiB reserve across all pending pinned downloads plus
// the target subtree (INV-DATA-04) and wakes background hydration. Pinning a
// Workspace stub or an already-pinned hydrated file is a safe no-op.
func (m *PinManager) Pin(ctx context.Context, nodeID int64) (PinResult, error) {
	if err := validatePinTarget(ctx, "pin", nodeID); err != nil {
		return PinResult{}, err
	}

	m.pinMu.Lock()
	defer m.pinMu.Unlock()

	node, err := m.store.GetNode(ctx, nodeID)
	if err != nil {
		return PinResult{}, err
	}
	if node.Trashed {
		return PinResult{}, fmt.Errorf("cannot pin trashed node %d", nodeID)
	}
	if node.IsWorkspaceStub {
		return PinResult{NodeID: nodeID, NoOp: true}, nil
	}

	targetRemaining, totalRemaining, err := m.store.EstimatePendingPinBytesWithTarget(ctx, nodeID)
	if err != nil {
		return PinResult{}, err
	}

	if node.DirectPin {
		m.cancelDeferredRemovalForPin(ctx, node)
		if !node.IsDir && targetRemaining == 0 {
			return PinResult{
				NodeID:        nodeID,
				AlreadyPinned: true,
				NoOp:          true,
			}, nil
		}
		m.notifyHydrator()
		return PinResult{
			NodeID:          nodeID,
			EstimatedBytes:  targetRemaining,
			AlreadyPinned:   true,
			QueuedHydration: true,
		}, nil
	}

	_, inherited, err := m.store.IsEffectivelyPinned(ctx, nodeID)
	if err != nil {
		return PinResult{}, err
	}
	if !inherited || targetRemaining > 0 {
		if _, err := m.diskGuard.CheckPinSpace(m.blobsDir, totalRemaining); err != nil {
			return PinResult{}, err
		}
	}
	if err := m.store.SetDirectPin(ctx, nodeID, true); err != nil {
		return PinResult{}, err
	}
	m.cancelDeferredRemovalForPin(ctx, node)
	if !node.IsDir && inherited && targetRemaining == 0 {
		return PinResult{
			NodeID:        nodeID,
			AlreadyPinned: true,
		}, nil
	}
	m.notifyHydrator()
	return PinResult{
		NodeID:          nodeID,
		EstimatedBytes:  targetRemaining,
		AlreadyPinned:   inherited,
		QueuedHydration: true,
	}, nil
}

// Unpin performs "Remove Local Copy" on a file or folder, refusing when blocked
// by a pinned ancestor or single-file unsynced edits, deferring local blob
// removal until release for open FUSE handles, and preserving dirty descendants
// and any subtree under directly pinned child items (INV-DATA-02).
func (m *PinManager) Unpin(ctx context.Context, nodeID int64) (UnpinResult, error) {
	if err := validatePinTarget(ctx, "unpin", nodeID); err != nil {
		return UnpinResult{}, err
	}

	m.pinMu.Lock()
	defer m.pinMu.Unlock()

	node, err := m.store.GetNode(ctx, nodeID)
	if err != nil {
		return UnpinResult{}, err
	}
	if node.IsDir {
		return m.unpinFolderLocked(ctx, nodeID)
	}
	return m.unpinFileLocked(ctx, nodeID)
}

func (m *PinManager) interruptHydratorPass(ctx context.Context) error {
	if m.hydrator == nil {
		return nil
	}
	return m.hydrator.InterruptPassAndWait(ctx)
}

func (m *PinManager) evictCleanBlobIfClosed(ctx context.Context, nodeID int64) (freed int64, evicted bool, deferredOpen bool, err error) {
	if m.evictor == nil {
		freed, evicted, err = m.blobs.EvictCleanBlob(ctx, nodeID)
		return freed, evicted, false, err
	}
	for range 3 {
		epoch, open := m.evictor.snapshotOrDeferIfOpen(nodeID)
		if open {
			return 0, false, true, nil
		}
		deniedByCallback := false
		freed, evicted, err = m.blobs.EvictCleanBlobIf(ctx, nodeID, func() bool {
			ok := m.evictor.confirmClosedOrDefer(nodeID, epoch)
			if !ok {
				deniedByCallback = true
			}
			return ok
		})
		if err != nil {
			return 0, false, false, err
		}
		if evicted {
			return freed, true, false, nil
		}
		if !deniedByCallback {
			return 0, false, false, nil
		}
		if m.evictor.isOpenOrDeferred(nodeID) {
			return 0, false, true, nil
		}
	}
	m.evictor.deferRemoval(nodeID)
	m.evictor.Trigger()
	return 0, false, true, nil
}

func (m *PinManager) unpinFileLocked(ctx context.Context, nodeID int64) (UnpinResult, error) {
	node, hasChunks, err := m.store.PrepareSingleFileUnpin(ctx, nodeID)
	if err != nil {
		return UnpinResult{}, err
	}
	res := UnpinResult{NodeID: nodeID}
	if node.IsWorkspaceStub {
		return res, nil
	}
	defer m.wakeHydrator()

	if err := m.interruptHydratorPass(ctx); err != nil {
		return UnpinResult{}, err
	}

	allocBytes, err := m.blobs.AllocatedBytes(nodeID)
	if err != nil {
		return UnpinResult{}, err
	}
	if !hasChunks && allocBytes <= 0 {
		return res, nil
	}

	freed, evicted, deferredOpen, evErr := m.evictCleanBlobIfClosed(ctx, nodeID)
	if evErr != nil {
		return UnpinResult{}, evErr
	}
	if deferredOpen {
		res.KeptOpenCount = 1
		return res, nil
	}
	if evicted {
		res.RemovedCount = 1
		res.FreedBytes = freed
		return res, nil
	}

	dirtyOrPending, ancErr, pinned, checkErr := m.inspectConcurrentEvictBlock(ctx, nodeID)
	if checkErr != nil {
		return res, checkErr
	}
	if dirtyOrPending {
		res.KeptDirtyCount = 1
		return res, fmt.Errorf("%w: node_id %d has unsynced local changes", ErrUnsyncedChanges, nodeID)
	}
	if ancErr != nil {
		res.KeptPinnedCount = 1
		return res, ancErr
	}
	if pinned {
		res.KeptPinnedCount = 1
		return res, fmt.Errorf("node_id %d remained pinned concurrently", nodeID)
	}
	return res, nil
}

func (m *PinManager) unpinFolderLocked(ctx context.Context, folderID int64) (UnpinResult, error) {
	descs, err := m.store.PrepareFolderUnpin(ctx, folderID)
	if err != nil {
		return UnpinResult{}, err
	}
	defer m.wakeHydrator()

	if err := m.interruptHydratorPass(ctx); err != nil {
		return UnpinResult{}, err
	}
	allocSizes, err := m.blobs.AllocatedBlobSizes()
	if err != nil {
		return UnpinResult{}, err
	}

	res := UnpinResult{NodeID: folderID}
	for _, d := range descs {
		if d.DirtyOrPending {
			res.KeptDirtyCount++
			continue
		}
		if d.StillPinned {
			res.KeptPinnedCount++
			continue
		}
		if !d.HasChunks && allocSizes[d.NodeID] <= 0 {
			continue
		}

		freed, evicted, deferredOpen, evErr := m.evictCleanBlobIfClosed(ctx, d.NodeID)
		if evErr != nil {
			return res, evErr
		}
		if deferredOpen {
			res.KeptOpenCount++
			continue
		}
		if evicted {
			res.RemovedCount++
			res.FreedBytes += freed
			continue
		}

		dirtyOrPending, ancErr, pinned, checkErr := m.inspectConcurrentEvictBlock(ctx, d.NodeID)
		if checkErr != nil {
			return res, checkErr
		}
		if dirtyOrPending {
			res.KeptDirtyCount++
		} else if ancErr != nil || pinned {
			res.KeptPinnedCount++
		}
	}
	return res, nil
}

func (m *PinManager) inspectConcurrentEvictBlock(ctx context.Context, nodeID int64) (dirtyOrPending bool, ancErr error, pinned bool, err error) {
	n, getErr := m.store.GetNode(ctx, nodeID)
	if getErr != nil {
		if errors.Is(getErr, store.ErrNotFound) {
			return false, nil, false, nil
		}
		return false, nil, false, getErr
	}
	if n.Trashed {
		return false, nil, false, nil
	}
	pending, pendErr := m.store.HasPendingNonTrashUpload(ctx, nodeID)
	if pendErr != nil {
		return false, nil, false, pendErr
	}
	if n.Dirty || pending {
		return true, nil, false, nil
	}
	anc, hasAnc, fErr := m.store.FindNearestPinnedAncestor(ctx, nodeID)
	if fErr != nil {
		return false, nil, false, fErr
	}
	if hasAnc {
		return false, &PinnedByAncestorError{
			NodeID:       nodeID,
			AncestorID:   anc.NodeID,
			AncestorName: anc.LocalName,
		}, true, nil
	}
	direct, inherited, pErr := m.store.IsEffectivelyPinned(ctx, nodeID)
	if pErr != nil {
		return false, nil, false, pErr
	}
	return false, nil, direct || inherited, nil
}

// MoveNode moves nodeID under newParentID and reconciles post-move hydration
// or LRU eviction demotion effects.
func (m *PinManager) MoveNode(ctx context.Context, nodeID, newParentID int64) (MoveEffect, error) {
	if err := validatePinTarget(ctx, "move node", nodeID); err != nil {
		return MoveEffect{}, err
	}
	if newParentID < store.RootNodeID {
		return MoveEffect{}, fmt.Errorf("move node: invalid new_parent_id %d", newParentID)
	}

	m.pinMu.Lock()
	defer m.pinMu.Unlock()

	moved, wasPinned, err := m.store.MoveNodeParent(ctx, nodeID, newParentID)
	if err != nil {
		return MoveEffect{}, err
	}
	return m.handleNodeMovedLocked(ctx, moved, wasPinned)
}

// HandleNodeMoved evaluates pin state changes after nodeID was reparented
// (e.g., via remote changes.list sync) and triggers hydration or eviction.
func (m *PinManager) HandleNodeMoved(ctx context.Context, nodeID int64, wasEffectivelyPinned bool) (MoveEffect, error) {
	if err := validatePinTarget(ctx, "handle node moved", nodeID); err != nil {
		return MoveEffect{}, err
	}

	m.pinMu.Lock()
	defer m.pinMu.Unlock()

	node, err := m.store.GetNode(ctx, nodeID)
	if err != nil {
		return MoveEffect{}, err
	}
	if node.Trashed {
		return MoveEffect{}, fmt.Errorf("cannot evaluate move for trashed node %d", nodeID)
	}
	return m.handleNodeMovedLocked(ctx, node, wasEffectivelyPinned)
}

func (m *PinManager) handleNodeMovedLocked(ctx context.Context, node store.Node, wasEffectivelyPinned bool) (MoveEffect, error) {
	direct, inherited, err := m.store.IsEffectivelyPinned(ctx, node.NodeID)
	if err != nil {
		return MoveEffect{}, err
	}
	nowPinned := direct || inherited
	effect := MoveEffect{
		NodeID:            node.NodeID,
		EffectivelyPinned: nowPinned,
	}

	if node.IsDir {
		return m.evaluateMovedDirLocked(ctx, node, wasEffectivelyPinned, effect)
	}
	return m.evaluateMovedFileLocked(ctx, node, wasEffectivelyPinned, effect)
}

func (m *PinManager) evaluateMovedFileLocked(ctx context.Context, node store.Node, wasEffectivelyPinned bool, effect MoveEffect) (MoveEffect, error) {
	if !wasEffectivelyPinned && effect.EffectivelyPinned {
		m.cancelDeferredRemovalForPin(ctx, node)
		if !node.IsWorkspaceStub {
			m.notifyHydrator()
			effect.QueuedHydration = true
		}
		return effect, nil
	}
	if wasEffectivelyPinned && !effect.EffectivelyPinned {
		defer func() {
			m.wakeHydrator()
			m.triggerEvictor()
		}()
		if err := m.interruptHydratorPass(ctx); err != nil {
			return MoveEffect{}, err
		}
		effect.DemotedToNormalCache = true
		return effect, nil
	}
	if effect.EffectivelyPinned {
		effect.RemainedPinned = true
	}
	return effect, nil
}

func (m *PinManager) evaluateMovedDirLocked(ctx context.Context, dir store.Node, wasEffectivelyPinned bool, effect MoveEffect) (MoveEffect, error) {
	demoting := wasEffectivelyPinned && !effect.EffectivelyPinned
	wakeDemoted := demoting
	if demoting {
		defer func() {
			if wakeDemoted {
				m.wakeHydrator()
				m.triggerEvictor()
			}
		}()
	}

	summary, err := m.store.InspectSubtreePinState(ctx, dir.NodeID)
	if err != nil {
		return MoveEffect{}, err
	}
	hasDirectPinnedDescendant := summary.DirectPinnedDescendants > 0
	hasPinnedDescendant := summary.PinnedNonStubFiles > 0 || summary.PinnedSubdirs > 0

	if !wasEffectivelyPinned && effect.EffectivelyPinned {
		m.cancelDeferredRemovalForPin(ctx, dir)
		if summary.NonStubFiles > 0 {
			m.notifyHydrator()
			effect.QueuedHydration = true
		}
		if hasDirectPinnedDescendant {
			effect.RemainedPinned = true
		}
		return effect, nil
	}
	if demoting {
		if summary.UnpinnedFiles > 0 || !hasPinnedDescendant {
			if summary.UnpinnedFiles > 0 {
				if err := m.interruptHydratorPass(ctx); err != nil {
					return MoveEffect{}, err
				}
			}
			effect.DemotedToNormalCache = true
		} else {
			wakeDemoted = false
		}
		if hasDirectPinnedDescendant {
			effect.RemainedPinned = true
		}
		return effect, nil
	}
	if effect.EffectivelyPinned || hasDirectPinnedDescendant {
		effect.RemainedPinned = true
	}
	return effect, nil
}
