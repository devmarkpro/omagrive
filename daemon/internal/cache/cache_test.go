package cache

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/devmarkpro/omagrive/daemon/internal/auth"
	"github.com/devmarkpro/omagrive/daemon/internal/drive"
	"github.com/devmarkpro/omagrive/daemon/internal/fetch"
	"github.com/devmarkpro/omagrive/daemon/internal/store"
)

type cacheStubDownloader struct {
	mu         sync.Mutex
	files      map[string][]byte
	calls      []string
	onDownload func(ctx context.Context, driveID string, start, end int64) ([]byte, error)
	onVerify   func(ctx context.Context, driveID, revID, md5Hex string, size int64) error
}

func newCacheStubDownloader() *cacheStubDownloader {
	return &cacheStubDownloader{files: make(map[string][]byte)}
}

func (d *cacheStubDownloader) DownloadRange(ctx context.Context, driveID string, start, end int64) ([]byte, error) {
	d.mu.Lock()
	d.calls = append(d.calls, driveID)
	hook := d.onDownload
	data, ok := d.files[driveID]
	d.mu.Unlock()

	if hook != nil {
		out, err := hook(ctx, driveID, start, end)
		if err != nil || out != nil {
			return out, err
		}
	}
	if !ok {
		return nil, fmt.Errorf("unexpected download for %q", driveID)
	}
	if end >= int64(len(data)) {
		end = int64(len(data)) - 1
	}
	out := make([]byte, end-start+1)
	copy(out, data[start:end+1])
	return out, nil
}

func (d *cacheStubDownloader) VerifyFileVersion(ctx context.Context, driveID, revID, md5Hex string, size int64) error {
	d.mu.Lock()
	hook := d.onVerify
	d.mu.Unlock()
	if hook != nil {
		return hook(ctx, driveID, revID, md5Hex, size)
	}
	return ctx.Err()
}

func (d *cacheStubDownloader) Calls() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]string, len(d.calls))
	copy(out, d.calls)
	return out
}

type cacheFixture struct {
	st       *store.Store
	blobs    *store.BlobStore
	blobsDir string
	dl       *cacheStubDownloader
}

func newCacheFixture(t *testing.T, optFns ...func(*fetch.Options)) (*cacheFixture, *fetch.Fetcher) {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	blobsDir := filepath.Join(t.TempDir(), "blobs")
	blobs, err := store.NewBlobStore(blobsDir, st)
	if err != nil {
		t.Fatalf("NewBlobStore: %v", err)
	}

	dl := newCacheStubDownloader()
	opts := fetch.Options{
		Store:      st,
		Blobs:      blobs,
		Downloader: dl,
	}
	for _, fn := range optFns {
		if fn != nil {
			fn(&opts)
		}
	}
	fetcher, err := fetch.NewFetcher(opts)
	if err != nil {
		t.Fatalf("NewFetcher: %v", err)
	}
	t.Cleanup(fetcher.Close)

	return &cacheFixture{
		st:       st,
		blobs:    blobs,
		blobsDir: blobsDir,
		dl:       dl,
	}, fetcher
}

func deterministicPayload(size int, seed byte) []byte {
	buf := make([]byte, size)
	for i := range buf {
		buf[i] = byte((i*31 + int(seed)) % 251)
	}
	return buf
}

func md5Hex(data []byte) string {
	sum := md5.Sum(data) // #nosec G401 -- matches Google Drive v3 md5Checksum verification
	return hex.EncodeToString(sum[:])
}

func (f *cacheFixture) seedNode(t *testing.T, ctx context.Context, n store.Node, pinned bool) store.Node {
	t.Helper()
	created, err := f.st.UpsertNode(ctx, n)
	if err != nil {
		t.Fatalf("UpsertNode(%q): %v", n.DriveName, err)
	}
	if pinned {
		if err := f.st.SetDirectPin(ctx, created.NodeID, true); err != nil {
			t.Fatalf("SetDirectPin(%q): %v", n.DriveName, err)
		}
		created.DirectPin = true
	}
	return created
}

func (f *cacheFixture) seedDir(t *testing.T, ctx context.Context, parentID int64, name string, pinned bool) store.Node {
	t.Helper()
	driveID := "dir-" + name
	return f.seedNode(t, ctx, store.Node{
		ParentID:    &parentID,
		DriveID:     &driveID,
		DriveName:   name,
		LocalName:   name,
		MimeType:    drive.MimeTypeFolder,
		IsDir:       true,
		CanDownload: true,
		Generation:  1,
	}, pinned)
}

func (f *cacheFixture) seedRemoteFile(t *testing.T, ctx context.Context, parentID int64, name string, payload []byte, pinned, canDownload bool) store.Node {
	t.Helper()
	driveID := "drv-" + name
	f.dl.mu.Lock()
	f.dl.files[driveID] = payload
	f.dl.mu.Unlock()
	return f.seedNode(t, ctx, store.Node{
		ParentID:         &parentID,
		DriveID:          &driveID,
		DriveName:        name,
		LocalName:        name,
		MimeType:         "application/octet-stream",
		Size:             int64(len(payload)),
		CanDownload:      canDownload,
		RemoteRevisionID: "rev-" + name,
		RemoteMD5:        md5Hex(payload),
		Generation:       1,
	}, pinned)
}

func (f *cacheFixture) writeChunksWithOrder(t *testing.T, ctx context.Context, node store.Node, payload []byte, baseTS int64, startOrder int) {
	t.Helper()
	for chunkIdx := int64(0); chunkIdx*store.ChunkSize < int64(len(payload)); chunkIdx++ {
		start := int(chunkIdx * store.ChunkSize)
		end := start + int(store.ChunkSize)
		if end > len(payload) {
			end = len(payload)
		}
		if err := f.blobs.WriteChunk(ctx, node.NodeID, chunkIdx, payload[start:end]); err != nil {
			t.Fatalf("WriteChunk(%d, %d): %v", node.NodeID, chunkIdx, err)
		}
		ts := baseTS + int64(startOrder+int(chunkIdx))*int64(time.Second)
		f.st.TouchAccess(node.NodeID, ts)
		f.st.TouchChunkAccess(node.NodeID, chunkIdx, ts)
	}
	if err := f.st.FlushAccessTimes(ctx); err != nil {
		t.Fatalf("FlushAccessTimes: %v", err)
	}
}

func assertHasChunks(t *testing.T, ctx context.Context, blobs *store.BlobStore, nodeID int64, want []bool) {
	t.Helper()
	for idx, expected := range want {
		got, err := blobs.HasChunk(ctx, nodeID, int64(idx))
		if err != nil {
			t.Fatalf("HasChunk(%d, %d): %v", nodeID, idx, err)
		}
		if got != expected {
			t.Fatalf("HasChunk(%d, %d) = %v, want %v", nodeID, idx, got, expected)
		}
	}
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func startTestHydrator(t *testing.T, ctx context.Context, fx *cacheFixture, fetcher *fetch.Fetcher, dg *DiskGuard) *Hydrator {
	t.Helper()
	h, err := NewHydrator(HydratorOptions{
		Store:                fx.st,
		Blobs:                fx.blobs,
		Fetcher:              fetcher,
		BlobsDir:             fx.blobsDir,
		DiskGuard:            dg,
		OfflineRetryBase:     15 * time.Millisecond,
		OfflineRetryMax:      30 * time.Millisecond,
		LowDiskRetryInterval: 15 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewHydrator: %v", err)
	}
	if err := h.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(h.Stop)
	return h
}

func TestINV_DATA_02_PinnedAndDirtyNeverEvicted(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	fx, _ := newCacheFixture(t)
	chunkLen := int(store.ChunkSize)
	baseTS := time.Now().Add(time.Minute).UnixNano()

	if _, err := NewEvictor(EvictorOptions{}); err == nil {
		t.Fatal("expected NewEvictor to reject nil store")
	}
	if _, err := NewEvictor(EvictorOptions{Store: fx.st}); err == nil {
		t.Fatal("expected NewEvictor to reject nil blobs")
	}
	if _, err := NewEvictor(EvictorOptions{Store: fx.st, Blobs: fx.blobs, LimitBytes: -1}); err == nil {
		t.Fatal("expected NewEvictor to reject negative LimitBytes")
	}

	pinnedDir := fx.seedDir(t, ctx, store.RootNodeID, "pinned-dir", true)
	ancPinned := fx.seedRemoteFile(t, ctx, pinnedDir.NodeID, "anc-pinned.bin", deterministicPayload(chunkLen, 1), false, true)
	directPinned := fx.seedRemoteFile(t, ctx, store.RootNodeID, "direct-pinned.bin", deterministicPayload(chunkLen, 2), true, true)
	dirtyNode := fx.seedRemoteFile(t, ctx, store.RootNodeID, "dirty.bin", deterministicPayload(chunkLen, 3), false, true)
	queuedNode := fx.seedRemoteFile(t, ctx, store.RootNodeID, "queued.bin", deterministicPayload(chunkLen, 4), false, true)
	oldClean := fx.seedRemoteFile(t, ctx, store.RootNodeID, "old-clean.bin", deterministicPayload(chunkLen, 5), false, true)
	newClean := fx.seedRemoteFile(t, ctx, store.RootNodeID, "new-clean.bin", deterministicPayload(chunkLen, 6), false, true)

	// Protected nodes get the oldest access timestamps to prove priority/dirty checks win over LRU order.
	for i, n := range []store.Node{ancPinned, directPinned, dirtyNode, queuedNode} {
		fx.writeChunksWithOrder(t, ctx, n, deterministicPayload(chunkLen, byte(i+1)), baseTS, i+1)
	}
	if err := fx.st.SetDirty(ctx, dirtyNode.NodeID, true); err != nil {
		t.Fatalf("SetDirty: %v", err)
	}
	if _, err := fx.st.Writer().ExecContext(ctx,
		`INSERT INTO upload_queue (node_id, op_type, created_at) VALUES (?, 'update', ?)`,
		queuedNode.NodeID, baseTS,
	); err != nil {
		t.Fatalf("insert upload_queue: %v", err)
	}

	fx.writeChunksWithOrder(t, ctx, oldClean, deterministicPayload(chunkLen, 5), baseTS, 10)
	fx.writeChunksWithOrder(t, ctx, newClean, deterministicPayload(chunkLen, 6), baseTS, 20)

	queuedAlloc, err := fx.blobs.AllocatedBytes(queuedNode.NodeID)
	if err != nil {
		t.Fatalf("AllocatedBytes(queued): %v", err)
	}
	oldAlloc, err := fx.blobs.AllocatedBytes(oldClean.NodeID)
	if err != nil {
		t.Fatalf("AllocatedBytes(oldClean): %v", err)
	}
	newAlloc, err := fx.blobs.AllocatedBytes(newClean.NodeID)
	if err != nil {
		t.Fatalf("AllocatedBytes(newClean): %v", err)
	}

	ev, err := NewEvictor(EvictorOptions{
		Store:      fx.st,
		Blobs:      fx.blobs,
		LimitBytes: queuedAlloc + newAlloc,
	})
	if err != nil {
		t.Fatalf("NewEvictor: %v", err)
	}
	var nilCtx context.Context
	if _, err := ev.Evict(nilCtx); err == nil {
		t.Fatal("expected Evict(nil) error")
	}

	gotCleanBytes, err := ev.CleanUnpinnedAllocatedBytes(ctx)
	if err != nil {
		t.Fatalf("CleanUnpinnedAllocatedBytes: %v", err)
	}
	if gotCleanBytes != queuedAlloc+oldAlloc+newAlloc {
		t.Fatalf("CleanUnpinnedAllocatedBytes = %d, want %d (must exclude pinned and dirty)", gotCleanBytes, queuedAlloc+oldAlloc+newAlloc)
	}

	stats, err := ev.Evict(ctx)
	if err != nil {
		t.Fatalf("Evict(limit=%d): %v", ev.LimitBytes(), err)
	}
	if stats.EvictedBlobs != 1 || stats.AfterBytes > ev.LimitBytes() {
		t.Fatalf("unexpected eviction stats keeping newest clean + queued: %+v", stats)
	}
	assertHasChunks(t, ctx, fx.blobs, oldClean.NodeID, []bool{false})
	assertHasChunks(t, ctx, fx.blobs, newClean.NodeID, []bool{true})

	// Lowering the cap to 0 via the async worker must evict the remaining clean unpinned closed file,
	// while never evicting pinned, dirty, or pending-upload blobs.
	if err := ev.Start(ctx); err != nil {
		t.Fatalf("ev.Start: %v", err)
	}
	defer ev.Stop()
	ev.SetLimitBytes(0)
	waitUntil(t, 5*time.Second, "async evictor evicts newClean", func() bool {
		ok, err := fx.blobs.HasChunk(ctx, newClean.NodeID, 0)
		return err == nil && !ok
	})
	for _, protectedID := range []int64{ancPinned.NodeID, directPinned.NodeID, dirtyNode.NodeID, queuedNode.NodeID} {
		assertHasChunks(t, ctx, fx.blobs, protectedID, []bool{true})
		alloc, allocErr := fx.blobs.AllocatedBytes(protectedID)
		if allocErr != nil || alloc <= 0 {
			t.Fatalf("protected node %d allocated=(%d, %v), want >0", protectedID, alloc, allocErr)
		}
	}
}

func TestINV_DATA_02_SingleAndMultiOpenFileSlidingWindow(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	t.Run("single oversized open file uses sliding window and keeps remainder after close", func(t *testing.T) {
		fx, _ := newCacheFixture(t)
		bigData := deterministicPayload(5*int(store.ChunkSize), 11)
		nodeA := fx.seedRemoteFile(t, ctx, store.RootNodeID, "big.bin", bigData, false, true)
		baseTS := time.Now().Add(time.Minute).UnixNano()
		fx.writeChunksWithOrder(t, ctx, nodeA, bigData, baseTS, 1)

		totalAlloc, err := fx.blobs.AllocatedBytes(nodeA.NodeID)
		if err != nil {
			t.Fatalf("AllocatedBytes: %v", err)
		}
		perChunk := totalAlloc / 5
		limit := perChunk*2 + perChunk/4

		ev, err := NewEvictor(EvictorOptions{Store: fx.st, Blobs: fx.blobs, LimitBytes: limit})
		if err != nil {
			t.Fatalf("NewEvictor: %v", err)
		}
		ev.OnOpen(nodeA.NodeID)
		if ev.OpenCount(nodeA.NodeID) != 1 {
			t.Fatalf("OpenCount = %d, want 1", ev.OpenCount(nodeA.NodeID))
		}

		// Protect chunk 4 and also ensure hole punching evicts chunks 0,1,2 in LRU order.
		stats, err := ev.Evict(ctx, ChunkRef{NodeID: nodeA.NodeID, ChunkIndex: 4})
		if err != nil {
			t.Fatalf("Evict(open file): %v", err)
		}
		if stats.EvictedBlobs != 0 || stats.PunchedChunks < 3 || stats.AfterBytes > limit {
			t.Fatalf("unexpected open-file sliding window stats: %+v (limit=%d)", stats, limit)
		}
		assertHasChunks(t, ctx, fx.blobs, nodeA.NodeID, []bool{false, false, false, true, true})

		// Closing the handle keeps remaining chunks intact while within limit.
		ev.OnRelease(nodeA.NodeID)
		if ev.OpenCount(nodeA.NodeID) != 0 {
			t.Fatalf("OpenCount after release = %d, want 0", ev.OpenCount(nodeA.NodeID))
		}
		afterClose, err := ev.Evict(ctx)
		if err != nil {
			t.Fatalf("Evict after close: %v", err)
		}
		if afterClose.EvictedBlobs != 0 || afterClose.PunchedChunks != 0 {
			t.Fatalf("in-limit chunks dropped unnecessarily after close: %+v", afterClose)
		}
		assertHasChunks(t, ctx, fx.blobs, nodeA.NodeID, []bool{false, false, false, true, true})
	})

	t.Run("multiple concurrent open files bounded cleanly across aggregate limit", func(t *testing.T) {
		fx, _ := newCacheFixture(t)
		dataB := deterministicPayload(3*int(store.ChunkSize), 21)
		dataC := deterministicPayload(3*int(store.ChunkSize), 22)
		nodeB := fx.seedRemoteFile(t, ctx, store.RootNodeID, "openB.bin", dataB, false, true)
		nodeC := fx.seedRemoteFile(t, ctx, store.RootNodeID, "openC.bin", dataC, false, true)
		baseTS := time.Now().Add(time.Minute).UnixNano()

		// Interleaved timestamps: B.0(1) < C.0(2) < B.1(3) < C.1(4) < B.2(5) < C.2(6).
		orderSeq := []struct {
			node store.Node
			data []byte
			idx  int64
			ord  int
		}{
			{nodeB, dataB, 0, 1},
			{nodeC, dataC, 0, 2},
			{nodeB, dataB, 1, 3},
			{nodeC, dataC, 1, 4},
			{nodeB, dataB, 2, 5},
			{nodeC, dataC, 2, 6},
		}
		for _, item := range orderSeq {
			start := int(item.idx * store.ChunkSize)
			if err := fx.blobs.WriteChunk(ctx, item.node.NodeID, item.idx, item.data[start:start+int(store.ChunkSize)]); err != nil {
				t.Fatalf("WriteChunk: %v", err)
			}
			ts := baseTS + int64(item.ord)*int64(time.Second)
			fx.st.TouchAccess(item.node.NodeID, ts)
			fx.st.TouchChunkAccess(item.node.NodeID, item.idx, ts)
		}
		if err := fx.st.FlushAccessTimes(ctx); err != nil {
			t.Fatalf("FlushAccessTimes: %v", err)
		}

		allocB, _ := fx.blobs.AllocatedBytes(nodeB.NodeID)
		perChunk := allocB / 3
		limit := perChunk*3 + perChunk/4

		ev, err := NewEvictor(EvictorOptions{Store: fx.st, Blobs: fx.blobs, LimitBytes: limit})
		if err != nil {
			t.Fatalf("NewEvictor: %v", err)
		}
		ev.OnOpen(nodeB.NodeID)
		ev.OnOpen(nodeC.NodeID)

		stats, err := ev.Evict(ctx, ChunkRef{NodeID: nodeC.NodeID, ChunkIndex: 2})
		if err != nil {
			t.Fatalf("Evict multi-open: %v", err)
		}
		if stats.EvictedBlobs != 0 || stats.PunchedChunks < 3 || stats.AfterBytes > limit {
			t.Fatalf("unexpected multi-open stats: %+v (limit=%d)", stats, limit)
		}
		assertHasChunks(t, ctx, fx.blobs, nodeB.NodeID, []bool{false, false, true})
		assertHasChunks(t, ctx, fx.blobs, nodeC.NodeID, []bool{false, true, true})

		// Adding an older closed file pushes usage over limit; Evict reclaims closed file first.
		closedData := deterministicPayload(int(store.ChunkSize), 23)
		closedNode := fx.seedRemoteFile(t, ctx, store.RootNodeID, "closedD.bin", closedData, false, true)
		fx.writeChunksWithOrder(t, ctx, closedNode, closedData, baseTS, 0)

		stats2, err := ev.Evict(ctx)
		if err != nil {
			t.Fatalf("Evict with closed spillover: %v", err)
		}
		if stats2.EvictedBlobs != 1 || stats2.AfterBytes > limit {
			t.Fatalf("expected closed spillover evicted first, got %+v", stats2)
		}
		assertHasChunks(t, ctx, fx.blobs, closedNode.NodeID, []bool{false})
		assertHasChunks(t, ctx, fx.blobs, nodeB.NodeID, []bool{false, false, true})

		// Lower the limit below remaining allocated bytes so protect-all eviction actively exercises punchOpenFileChunksLocked.
		allocNow, err := ev.CleanUnpinnedAllocatedBytes(ctx)
		if err != nil || allocNow <= 4096 {
			t.Fatalf("CleanUnpinnedAllocatedBytes before tight-limit protect-all = (%d, %v), want > 4096", allocNow, err)
		}
		tightLimit := allocNow - 4096
		ev.SetLimitBytes(tightLimit)

		protectedRefs := []ChunkRef{
			{NodeID: nodeB.NodeID, ChunkIndex: 2},
			{NodeID: nodeC.NodeID, ChunkIndex: 1},
			{NodeID: nodeC.NodeID, ChunkIndex: 2},
		}
		protectAllStats, err := ev.Evict(ctx, protectedRefs...)
		if err != nil || protectAllStats.PunchedChunks != 0 || protectAllStats.EvictedBlobs != 0 ||
			protectAllStats.SkippedProtected != len(protectedRefs) || protectAllStats.AfterBytes != allocNow {
			t.Fatalf("Evict with all chunks protected under tight limit %d = (%+v, %v), want 0 punched/evicted, SkippedProtected=%d, AfterBytes=%d",
				tightLimit, protectAllStats, err, len(protectedRefs), allocNow)
		}
		for _, ref := range protectedRefs {
			ok, chunkErr := fx.blobs.HasChunk(ctx, ref.NodeID, ref.ChunkIndex)
			if chunkErr != nil || !ok {
				t.Fatalf("protected chunk %+v cached = (%v, %v), want true", ref, ok, chunkErr)
			}
		}

		unprotectedStats, err := ev.Evict(ctx)
		if err != nil || unprotectedStats.PunchedChunks < 1 || unprotectedStats.AfterBytes > tightLimit {
			t.Fatalf("unprotected Evict under tight limit %d = (%+v, %v), want PunchedChunks >= 1 and AfterBytes <= %d",
				tightLimit, unprotectedStats, err, tightLimit)
		}
	})
}

func TestINV_STORE_03_EvictorUsesAllocatedBlocks(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	fx, _ := newCacheFixture(t)
	// Logical size is 16 MiB, but only 1 MiB of chunk 3 is materialized on disk.
	logicalData := deterministicPayload(3*int(store.ChunkSize)+1024*1024, 31)
	sparseNode := fx.seedRemoteFile(t, ctx, store.RootNodeID, "sparse.bin", logicalData, false, true)
	baseTS := time.Now().Add(time.Minute).UnixNano()

	chunk3Start := int(3 * store.ChunkSize)
	if err := fx.blobs.WriteChunk(ctx, sparseNode.NodeID, 3, logicalData[chunk3Start:]); err != nil {
		t.Fatalf("WriteChunk(3): %v", err)
	}
	fx.st.TouchAccess(sparseNode.NodeID, baseTS+int64(2*time.Second))
	fx.st.TouchChunkAccess(sparseNode.NodeID, 3, baseTS+int64(2*time.Second))
	if err := fx.st.FlushAccessTimes(ctx); err != nil {
		t.Fatalf("FlushAccessTimes: %v", err)
	}

	allocOne, err := fx.blobs.AllocatedBytes(sparseNode.NodeID)
	if err != nil {
		t.Fatalf("AllocatedBytes: %v", err)
	}
	if allocOne <= 0 || allocOne >= 2*1024*1024 {
		t.Fatalf("sparse AllocatedBytes = %d, expected ~1 MiB (far below 16 MiB logical size)", allocOne)
	}

	// Limit = 2 MiB: well below 16 MiB logical size, above ~1 MiB st_blocks*512.
	ev, err := NewEvictor(EvictorOptions{
		Store:      fx.st,
		Blobs:      fx.blobs,
		LimitBytes: 2 * 1024 * 1024,
	})
	if err != nil {
		t.Fatalf("NewEvictor: %v", err)
	}
	stats, err := ev.Evict(ctx)
	if err != nil {
		t.Fatalf("Evict sparse in-limit: %v", err)
	}
	if stats.BeforeBytes != allocOne || stats.EvictedBlobs != 0 || stats.PunchedChunks != 0 {
		t.Fatalf("Evictor used logical size instead of st_blocks*512: %+v", stats)
	}

	// Materialize chunk 0 (4 MiB) -> allocated blocks now exceed 2 MiB limit -> evicted.
	if err := fx.blobs.WriteChunk(ctx, sparseNode.NodeID, 0, logicalData[:store.ChunkSize]); err != nil {
		t.Fatalf("WriteChunk(0): %v", err)
	}
	fx.st.TouchChunkAccess(sparseNode.NodeID, 0, baseTS+int64(time.Second))
	if err := fx.st.FlushAccessTimes(ctx); err != nil {
		t.Fatalf("FlushAccessTimes: %v", err)
	}

	stats2, err := ev.Evict(ctx)
	if err != nil {
		t.Fatalf("Evict sparse over-limit: %v", err)
	}
	if stats2.AfterBytes > ev.LimitBytes() || stats2.EvictedBlobs != 1 {
		t.Fatalf("expected sparse blob evicted once allocated blocks exceeded limit: %+v", stats2)
	}
}

func TestINV_DATA_04_DiskGuardAndHydrationENOSPC(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Table-driven DiskGuard boundary checks.
	const giB = int64(1024 * 1024 * 1024)
	cases := []struct {
		name         string
		avail        int64
		statfsErr    error
		estimate     int64
		wantPinErr   error
		wantLowWater bool
	}{
		{name: "exact reserve boundary allowed", avail: 2*giB + 4096, estimate: 4096, wantLowWater: true},
		{name: "one byte short of reserve denied", avail: 2*giB + 4095, estimate: 4096, wantPinErr: ErrLowDiskSpace, wantLowWater: true},
		{name: "exact low-water allowed for hydration", avail: 1 * giB, estimate: 0, wantPinErr: ErrLowDiskSpace, wantLowWater: true},
		{name: "below low-water pauses hydration", avail: 1*giB - 1, estimate: 0, wantPinErr: ErrLowDiskSpace, wantLowWater: false},
		{name: "statfs failure propagated", statfsErr: syscall.EIO, estimate: 0, wantPinErr: syscall.EIO},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dg := NewDiskGuard(DiskGuardOptions{
				StatfsFn: func(string) (int64, error) {
					return tc.avail, tc.statfsErr
				},
			})
			_, pinErr := dg.CheckPinSpace("/unused", tc.estimate)
			if tc.wantPinErr == nil && pinErr != nil {
				t.Fatalf("CheckPinSpace unexpected err: %v", pinErr)
			}
			if tc.wantPinErr != nil && !errors.Is(pinErr, tc.wantPinErr) {
				t.Fatalf("CheckPinSpace err = %v, want %v", pinErr, tc.wantPinErr)
			}
			_, lowOK, lowErr := dg.CheckLowWater("/unused")
			if tc.statfsErr == nil && (lowErr != nil || lowOK != tc.wantLowWater) {
				t.Fatalf("CheckLowWater = (ok=%v, err=%v), want ok=%v", lowOK, lowErr, tc.wantLowWater)
			}
		})
	}
	realDG := NewDiskGuard(DiskGuardOptions{})
	if realAvail, err := realDG.AvailableBytes(t.TempDir()); err != nil || realAvail <= 0 {
		t.Fatalf("real AvailableBytes = (%d, %v), want >0", realAvail, err)
	}
	if _, err := realDG.AvailableBytes(""); err == nil {
		t.Fatal("expected error for empty path")
	}
	if _, err := realDG.CheckPinSpace(t.TempDir(), -1); err == nil {
		t.Fatal("expected error for negative pin estimate")
	}

	t.Run("hydrator pauses on low-water and resumes when space recovers", func(t *testing.T) {
		fx, fetcher := newCacheFixture(t)
		payload := deterministicPayload(2*int(store.ChunkSize), 41)
		node := fx.seedRemoteFile(t, ctx, store.RootNodeID, "lowwater.bin", payload, true, true)

		var avail atomic.Int64
		avail.Store(512 * 1024 * 1024)
		dg := NewDiskGuard(DiskGuardOptions{
			StatfsFn: func(string) (int64, error) { return avail.Load(), nil },
		})
		h := startTestHydrator(t, ctx, fx, fetcher, dg)

		waitUntil(t, 5*time.Second, "HydrationLowDiskSpace", func() bool {
			st := h.Status()
			return st.State == HydrationLowDiskSpace && st.ErrorCode == "LOW_DISK_SPACE"
		})
		if len(fx.dl.Calls()) != 0 {
			t.Fatalf("expected 0 downloads under low disk space, got %v", fx.dl.Calls())
		}

		avail.Store(4 * giB)
		h.Notify()
		waitUntil(t, 5*time.Second, "HydrationIdle after space recovery", func() bool {
			st := h.Status()
			return st.State == HydrationIdle && st.HydratedFiles == 1 && st.PendingFiles == 0
		})
		if err := fx.blobs.VerifyFullHydrationMD5(ctx, node.NodeID, node.RemoteMD5); err != nil {
			t.Fatalf("VerifyFullHydrationMD5: %v", err)
		}
	})

	t.Run("hydrator catches ENOSPC write error without corrupting SQLite", func(t *testing.T) {
		fx, fetcher := newCacheFixture(t)
		payload := deterministicPayload(2*int(store.ChunkSize), 42)
		node := fx.seedRemoteFile(t, ctx, store.RootNodeID, "enospc.bin", payload, true, true)

		fx.blobs.SetWriteFailureHookForTest(func(nodeID, chunkIdx int64) error {
			if nodeID == node.NodeID && chunkIdx == 1 {
				return syscall.ENOSPC
			}
			return nil
		})
		dg := NewDiskGuard(DiskGuardOptions{
			StatfsFn: func(string) (int64, error) { return 4 * giB, nil },
		})
		h := startTestHydrator(t, ctx, fx, fetcher, dg)

		waitUntil(t, 5*time.Second, "HydrationLowDiskSpace on ENOSPC", func() bool {
			st := h.Status()
			return st.State == HydrationLowDiskSpace && st.ErrorCode == "LOW_DISK_SPACE"
		})
		assertHasChunks(t, ctx, fx.blobs, node.NodeID, []bool{true, false})
		if _, err := fx.st.GetNode(ctx, node.NodeID); err != nil {
			t.Fatalf("SQLite GetNode after ENOSPC: %v", err)
		}

		fx.blobs.SetWriteFailureHookForTest(nil)
		h.Notify()
		waitUntil(t, 5*time.Second, "HydrationIdle after ENOSPC clears", func() bool {
			st := h.Status()
			return st.State == HydrationIdle && st.HydratedFiles == 1 && st.PendingFiles == 0
		})
		if err := fx.blobs.VerifyFullHydrationMD5(ctx, node.NodeID, node.RemoteMD5); err != nil {
			t.Fatalf("VerifyFullHydrationMD5: %v", err)
		}
	})
}

func TestHydrator_PreemptedByInteractiveReadsAndPausedMode(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	fx, fetcher := newCacheFixture(t, func(opts *fetch.Options) {
		opts.MaxConcurrentDownloads = 2
		opts.MaxBackgroundDownloads = 1
	})
	interNode := fx.seedRemoteFile(t, ctx, store.RootNodeID, "interactive.bin", deterministicPayload(4096, 52), false, true)
	pinnedNode := fx.seedRemoteFile(t, ctx, store.RootNodeID, "pinned.bin", deterministicPayload(2*int(store.ChunkSize), 53), true, true)
	// Seed a non-downloadable pinned file to ensure Hydrator does not loop or fail on it.
	_ = fx.seedRemoteFile(t, ctx, store.RootNodeID, "no-dl.bin", deterministicPayload(4096, 54), true, false)

	chunk0Entered := make(chan struct{})
	releaseChunk0 := make(chan struct{})
	chunk1Entered := make(chan struct{})
	releaseChunk1 := make(chan struct{})
	var chunk0Once, chunk1Once sync.Once
	var modeMu sync.Mutex
	var modeErr error

	fx.dl.mu.Lock()
	fx.dl.onDownload = func(dCtx context.Context, driveID string, start, end int64) ([]byte, error) {
		modeMu.Lock()
		injected := modeErr
		modeMu.Unlock()
		if injected != nil {
			return nil, injected
		}
		if driveID == *pinnedNode.DriveID && start == 0 {
			chunk0Once.Do(func() { close(chunk0Entered) })
			select {
			case <-releaseChunk0:
			case <-dCtx.Done():
				return nil, dCtx.Err()
			}
		}
		if driveID == *pinnedNode.DriveID && start == store.ChunkSize {
			chunk1Once.Do(func() { close(chunk1Entered) })
			select {
			case <-releaseChunk1:
			case <-dCtx.Done():
				return nil, dCtx.Err()
			}
		}
		return nil, nil
	}
	fx.dl.mu.Unlock()

	dg := NewDiskGuard(DiskGuardOptions{
		StatfsFn: func(string) (int64, error) { return 4 * 1024 * 1024 * 1024, nil },
	})
	h := startTestHydrator(t, ctx, fx, fetcher, dg)

	awaitSignal := func(ch <-chan struct{}, desc string) {
		t.Helper()
		select {
		case <-ch:
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s: %v", desc, ctx.Err())
		}
	}

	// Step 1: while background hydration occupies the background slot on chunk 0,
	// interactive reads still execute and finish immediately using reserved headroom.
	awaitSignal(chunk0Entered, "chunk0Entered")
	buf := make([]byte, 4096)
	if n, err := fetcher.ReadAt(ctx, interNode, buf, 0); err != nil || n != 4096 {
		t.Fatalf("interactive ReadAt during saturated background = (%d, %v)", n, err)
	}
	close(releaseChunk0)

	// Step 2: pause mid-hydration on chunk 1; interactive reads must still succeed, then resume.
	awaitSignal(chunk1Entered, "chunk1Entered")
	h.SetPaused(true)
	waitUntil(t, 5*time.Second, "HydrationPaused", func() bool {
		return h.Status().State == HydrationPaused
	})

	inter2 := fx.seedRemoteFile(t, ctx, store.RootNodeID, "inter-while-paused.bin", deterministicPayload(4096, 55), false, true)
	if n, err := fetcher.ReadAt(ctx, inter2, buf, 0); err != nil || n != 4096 {
		t.Fatalf("interactive ReadAt while paused = (%d bytes, %v)", n, err)
	}

	close(releaseChunk1)
	h.SetPaused(false)
	waitUntil(t, 5*time.Second, "HydrationIdle after unpause", func() bool {
		st := h.Status()
		return st.State == HydrationIdle && st.HydratedFiles == 1 && st.PendingFiles == 0
	})

	// Step 3: verify offline and auth_required observable states on new pinned file.
	setInjectedErr := func(injected error) {
		modeMu.Lock()
		modeErr = injected
		modeMu.Unlock()
	}
	failNode := fx.seedRemoteFile(t, ctx, store.RootNodeID, "state-check.bin", deterministicPayload(4096, 56), true, true)
	setInjectedErr(drive.ErrOffline)
	h.Notify()
	waitUntil(t, 5*time.Second, "HydrationOffline", func() bool {
		st := h.Status()
		return st.State == HydrationOffline && st.ErrorCode == "OFFLINE"
	})

	setInjectedErr(auth.ErrAuthRequired)
	h.Notify()
	waitUntil(t, 5*time.Second, "HydrationAuthRequired", func() bool {
		st := h.Status()
		return st.State == HydrationAuthRequired && st.ErrorCode == "AUTH_REQUIRED"
	})

	setInjectedErr(nil)
	h.Notify()
	waitUntil(t, 5*time.Second, "HydrationIdle after auth recovery", func() bool {
		st := h.Status()
		return st.State == HydrationIdle && st.HydratedFiles == 2
	})
	assertHasChunks(t, ctx, fx.blobs, failNode.NodeID, []bool{true})
}

func TestHydrator_SkipsDirtyAndLocalAndPreservesPausedOnError(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	allowDG := NewDiskGuard(DiskGuardOptions{
		StatfsFn: func(string) (int64, error) { return 4 * 1024 * 1024 * 1024, nil },
	})

	t.Run("skips dirty and locally authored nodes inside pinned folder", func(t *testing.T) {
		fx, fetcher := newCacheFixture(t)
		pinDir := fx.seedDir(t, ctx, store.RootNodeID, "pin-dirty-dir", true)
		cleanNode := fx.seedRemoteFile(t, ctx, pinDir.NodeID, "clean.bin", deterministicPayload(4096, 61), false, true)
		dirtyRemote := fx.seedRemoteFile(t, ctx, pinDir.NodeID, "dirty-remote.bin", deterministicPayload(4096, 62), false, true)
		if err := fx.st.SetDirty(ctx, dirtyRemote.NodeID, true); err != nil {
			t.Fatalf("SetDirty: %v", err)
		}
		if _, err := fx.st.InsertLocalNode(ctx, store.Node{
			ParentID:    &pinDir.NodeID,
			LocalName:   "unsynced-local.bin",
			MimeType:    "application/octet-stream",
			Size:        4096,
			CanDownload: true,
			Dirty:       true,
			Generation:  1,
		}); err != nil {
			t.Fatalf("InsertLocalNode: %v", err)
		}

		h := startTestHydrator(t, ctx, fx, fetcher, allowDG)
		waitUntil(t, 5*time.Second, "HydrationIdle skipping dirty/local files", func() bool {
			st := h.Status()
			return st.State == HydrationIdle && st.HydratedFiles == 1 && st.PendingFiles == 0
		})
		for _, id := range fx.dl.Calls() {
			if id == *dirtyRemote.DriveID {
				t.Fatalf("hydrator attempted remote download for dirty node %q", id)
			}
		}
		assertHasChunks(t, ctx, fx.blobs, cleanNode.NodeID, []bool{true})
	})

	t.Run("preserves paused status on concurrent error and never loses Notify after auth/offline", func(t *testing.T) {
		fx, fetcher := newCacheFixture(t)
		node := fx.seedRemoteFile(t, ctx, store.RootNodeID, "race-wake.bin", deterministicPayload(4096, 63), true, true)

		var attempt atomic.Int32
		offlineEntered := make(chan struct{})
		releaseOffline := make(chan struct{})
		authEntered := make(chan struct{})
		releaseAuth := make(chan struct{})

		fx.dl.mu.Lock()
		fx.dl.onDownload = func(dCtx context.Context, _ string, _, _ int64) ([]byte, error) {
			switch attempt.Add(1) {
			case 1:
				close(offlineEntered)
				select {
				case <-releaseOffline:
				case <-dCtx.Done():
					return nil, dCtx.Err()
				}
				return nil, drive.ErrOffline
			case 2:
				close(authEntered)
				select {
				case <-releaseAuth:
				case <-dCtx.Done():
					return nil, dCtx.Err()
				}
				return nil, auth.ErrAuthRequired
			default:
				return nil, nil
			}
		}
		fx.dl.mu.Unlock()

		h := startTestHydrator(t, ctx, fx, fetcher, allowDG)

		awaitCh := func(ch <-chan struct{}, desc string) {
			t.Helper()
			select {
			case <-ch:
			case <-ctx.Done():
				t.Fatalf("timed out waiting for %s: %v", desc, ctx.Err())
			}
		}

		// Pause while attempt 1 is inside DownloadRange; returning ErrOffline must NOT clobber HydrationPaused.
		awaitCh(offlineEntered, "offlineEntered")
		h.SetPaused(true)
		close(releaseOffline)
		waitUntil(t, 5*time.Second, "HydrationPaused retained despite concurrent ErrOffline", func() bool {
			return h.Status().State == HydrationPaused
		})

		// Resume -> attempt 2 returns ErrAuthRequired, while Notify() arrives concurrently before error parking:
		// monotonic wakeSeq ensures attempt 3 still runs immediately with zero lost wakeup!
		h.SetPaused(false)
		awaitCh(authEntered, "authEntered")
		h.Notify()
		close(releaseAuth)

		waitUntil(t, 5*time.Second, "HydrationIdle via non-lost wakeup after ErrAuthRequired", func() bool {
			st := h.Status()
			return st.State == HydrationIdle && st.HydratedFiles == 1 && st.PendingFiles == 0
		})
		assertHasChunks(t, ctx, fx.blobs, node.NodeID, []bool{true})
	})
}

func TestHydrator_FileLocalDeferralContinuesBatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	fx, fetcher := newCacheFixture(t)
	badPayload := deterministicPayload(4096, 71)
	goodPayload := deterministicPayload(4096, 72)
	badNode := fx.seedRemoteFile(t, ctx, store.RootNodeID, "bad.bin", badPayload, true, true)
	goodNode := fx.seedRemoteFile(t, ctx, store.RootNodeID, "good.bin", goodPayload, true, true)

	fx.dl.mu.Lock()
	fx.dl.onVerify = func(_ context.Context, driveID, revID, _ string, _ int64) error {
		if driveID == *badNode.DriveID && revID == "rev-bad.bin" {
			return drive.ErrRevisionMismatch
		}
		return nil
	}
	fx.dl.mu.Unlock()

	dg := NewDiskGuard(DiskGuardOptions{
		StatfsFn: func(string) (int64, error) { return 4 * 1024 * 1024 * 1024, nil },
	})
	h, err := NewHydrator(HydratorOptions{
		Store:                fx.st,
		Blobs:                fx.blobs,
		Fetcher:              fetcher,
		BlobsDir:             fx.blobsDir,
		DiskGuard:            dg,
		OfflineRetryBase:     10 * time.Minute,
		OfflineRetryMax:      10 * time.Minute,
		LowDiskRetryInterval: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewHydrator: %v", err)
	}
	if err := h.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(h.Stop)

	// bad.bin fails with ErrRevisionMismatch and is deferred while good.bin hydrates immediately.
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("Hydrator failure snapshot: status=%+v calls=%v", h.Status(), fx.dl.Calls())
		}
	})
	waitUntil(t, 5*time.Second, "good.bin hydrated and bad.bin deferred", func() bool {
		st := h.Status()
		return st.State == HydrationIdle && st.HydratedFiles == 1 && st.PendingFiles == 1
	})
	assertHasChunks(t, ctx, fx.blobs, goodNode.NodeID, []bool{true})
	assertHasChunks(t, ctx, fx.blobs, badNode.NodeID, []bool{false})

	// Updating bad.bin's metadata revision + waking Hydrator clears the deferral immediately despite 10m backoff.
	badNode.RemoteRevisionID = "rev-bad-v2"
	if _, err := fx.st.UpsertNode(ctx, badNode); err != nil {
		t.Fatalf("UpsertNode(bad rev-v2): %v", err)
	}
	h.worker.wake()

	waitUntil(t, 5*time.Second, "bad.bin hydrated after metadata refresh", func() bool {
		st := h.Status()
		return st.State == HydrationIdle && st.HydratedFiles == 2 && st.PendingFiles == 0
	})
	assertHasChunks(t, ctx, fx.blobs, badNode.NodeID, []bool{true})
}

func triggerLeftoverZeroChunkBlob(t *testing.T, ctx context.Context, fx *cacheFixture, ev *Evictor, node store.Node) int64 {
	t.Helper()
	alloc, err := fx.blobs.AllocatedBytes(node.NodeID)
	if err != nil || alloc <= 0 {
		t.Fatalf("AllocatedBytes(%d) = (%d, %v)", node.NodeID, alloc, err)
	}
	simErr := errors.New("simulated checkpoint failure")
	fx.blobs.SetEvictCheckpointHookForTest(func(id int64) error {
		if id == node.NodeID {
			return simErr
		}
		return nil
	})
	if _, evErr := ev.Evict(ctx); !errors.Is(evErr, simErr) {
		t.Fatalf("Evict(hook) err = %v, want simErr", evErr)
	}
	fx.blobs.SetEvictCheckpointHookForTest(nil)
	assertHasChunks(t, ctx, fx.blobs, node.NodeID, []bool{false})
	return alloc
}

func TestEvictor_LeftoverBlobAfterCheckpointFailureAndProtectedResweep(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	t.Run("leftover zero-chunk blob after failed checkpoint is counted and reclaimed", func(t *testing.T) {
		fx, _ := newCacheFixture(t)
		baseTS := time.Now().Add(time.Minute).UnixNano()

		failEvict := fx.seedRemoteFile(t, ctx, store.RootNodeID, "leftover.bin", deterministicPayload(4096, 81), false, true)
		fx.writeChunksWithOrder(t, ctx, failEvict, deterministicPayload(4096, 81), baseTS, 1)
		_ = fx.seedRemoteFile(t, ctx, store.RootNodeID, "no-blob.bin", deterministicPayload(4096, 82), false, true)
		pinned := fx.seedRemoteFile(t, ctx, store.RootNodeID, "pinned.bin", deterministicPayload(4096, 83), true, true)
		fx.writeChunksWithOrder(t, ctx, pinned, deterministicPayload(4096, 83), baseTS, 2)

		ev, err := NewEvictor(EvictorOptions{Store: fx.st, Blobs: fx.blobs, LimitBytes: 0})
		if err != nil {
			t.Fatalf("NewEvictor: %v", err)
		}
		failAlloc := triggerLeftoverZeroChunkBlob(t, ctx, fx, ev, failEvict)

		// Zero chunks remain in SQLite, yet leftover blob on disk is still accounted and evicted on retry.
		gotBytes, err := ev.CleanUnpinnedAllocatedBytes(ctx)
		if err != nil || gotBytes != failAlloc {
			t.Fatalf("CleanUnpinnedAllocatedBytes = (%d, %v), want %d", gotBytes, err, failAlloc)
		}

		stats, err := ev.Evict(ctx)
		if err != nil || stats.EvictedBlobs != 1 || stats.AfterBytes != 0 {
			t.Fatalf("retry Evict(leftover) = (%+v, %v), want EvictedBlobs=1 AfterBytes=0", stats, err)
		}
		assertHasChunks(t, ctx, fx.blobs, pinned.NodeID, []bool{true})
	})

	t.Run("background worker re-sweeps when protected triggers leave usage above limit", func(t *testing.T) {
		fx, _ := newCacheFixture(t)
		data := deterministicPayload(2*int(store.ChunkSize), 84)
		node := fx.seedRemoteFile(t, ctx, store.RootNodeID, "resweep.bin", data, false, true)
		baseTS := time.Now().Add(time.Minute).UnixNano()
		fx.writeChunksWithOrder(t, ctx, node, data, baseTS, 1)

		totalAlloc, err := fx.blobs.AllocatedBytes(node.NodeID)
		if err != nil {
			t.Fatalf("AllocatedBytes: %v", err)
		}
		limit := totalAlloc/2 + 4096
		ev, err := NewEvictor(EvictorOptions{Store: fx.st, Blobs: fx.blobs, LimitBytes: limit})
		if err != nil {
			t.Fatalf("NewEvictor: %v", err)
		}
		ev.OnOpen(node.NodeID)
		ev.Trigger(
			ChunkRef{NodeID: node.NodeID, ChunkIndex: 0},
			ChunkRef{NodeID: node.NodeID, ChunkIndex: 1},
		)
		if err := ev.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer ev.Stop()

		waitUntil(t, 5*time.Second, "background evictor settles <= limit after protected pass", func() bool {
			cur, cErr := ev.CleanUnpinnedAllocatedBytes(ctx)
			return cErr == nil && cur > 0 && cur <= limit
		})
		assertHasChunks(t, ctx, fx.blobs, node.NodeID, []bool{false, true})
	})
}

func TestEvictor_LeftoverZeroChunkBlobReclaimedWhileOpen(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	fx, _ := newCacheFixture(t)
	baseTS := time.Now().Add(time.Minute).UnixNano()

	leftover := fx.seedRemoteFile(t, ctx, store.RootNodeID, "open-leftover.bin", deterministicPayload(4096, 85), false, true)
	fx.writeChunksWithOrder(t, ctx, leftover, deterministicPayload(4096, 85), baseTS, 1)

	ev, err := NewEvictor(EvictorOptions{Store: fx.st, Blobs: fx.blobs, LimitBytes: 0})
	if err != nil {
		t.Fatalf("NewEvictor: %v", err)
	}
	failAlloc := triggerLeftoverZeroChunkBlob(t, ctx, fx, ev, leftover)

	// Open leftover node before retry, alongside open pinned and dirty files (INV-DATA-02).
	pinnedPayload := deterministicPayload(4096, 86)
	pinned := fx.seedRemoteFile(t, ctx, store.RootNodeID, "open-pinned.bin", pinnedPayload, true, true)
	fx.writeChunksWithOrder(t, ctx, pinned, pinnedPayload, baseTS, 2)
	dirtyPayload := deterministicPayload(4096, 87)
	dirty := fx.seedRemoteFile(t, ctx, store.RootNodeID, "open-dirty.bin", dirtyPayload, false, true)
	fx.writeChunksWithOrder(t, ctx, dirty, dirtyPayload, baseTS, 3)
	if err := fx.st.SetDirty(ctx, dirty.NodeID, true); err != nil {
		t.Fatalf("SetDirty: %v", err)
	}

	pinnedAllocBefore, _ := fx.blobs.AllocatedBytes(pinned.NodeID)
	dirtyAllocBefore, _ := fx.blobs.AllocatedBytes(dirty.NodeID)

	ev.OnOpen(leftover.NodeID)
	ev.OnOpen(pinned.NodeID)
	ev.OnOpen(dirty.NodeID)

	// Reclaim succeeds without closing any open handle while leaving pinned and dirty data intact.
	stats, err := ev.Evict(ctx)
	if err != nil || stats.BeforeBytes != failAlloc || stats.FreedBytes != failAlloc || stats.EvictedBlobs != 1 || stats.AfterBytes != 0 {
		t.Fatalf("open Evict(leftover) = (%+v, %v), want Before/Freed=%d EvictedBlobs=1 AfterBytes=0", stats, err, failAlloc)
	}
	if leftAfter, aErr := fx.blobs.AllocatedBytes(leftover.NodeID); aErr != nil || leftAfter != 0 {
		t.Fatalf("AllocatedBytes(open leftover after Evict) = (%d, %v), want 0", leftAfter, aErr)
	}
	if cleanAfter, cErr := ev.CleanUnpinnedAllocatedBytes(ctx); cErr != nil || cleanAfter != 0 {
		t.Fatalf("CleanUnpinnedAllocatedBytes(after open Evict) = (%d, %v), want 0", cleanAfter, cErr)
	}
	for _, tc := range []struct {
		name      string
		node      store.Node
		wantAlloc int64
		wantData  []byte
	}{
		{name: "pinned", node: pinned, wantAlloc: pinnedAllocBefore, wantData: pinnedPayload},
		{name: "dirty", node: dirty, wantAlloc: dirtyAllocBefore, wantData: dirtyPayload},
	} {
		if gotAlloc, aErr := fx.blobs.AllocatedBytes(tc.node.NodeID); aErr != nil || gotAlloc != tc.wantAlloc {
			t.Fatalf("open %s AllocatedBytes = (%d, %v), want %d", tc.name, gotAlloc, aErr, tc.wantAlloc)
		}
		gotData, rErr := fx.blobs.ReadChunk(ctx, tc.node.NodeID, 0, int64(len(tc.wantData)))
		if rErr != nil || !bytes.Equal(gotData, tc.wantData) {
			t.Fatalf("open %s ReadChunk = (len=%d, err=%v), data intact=%v", tc.name, len(gotData), rErr, bytes.Equal(gotData, tc.wantData))
		}
	}
}

func TestCacheWorker_ConcurrentStartStop(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	w := newCacheWorker()
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 15 {
				_ = w.start(ctx, "race-worker", func(loopCtx context.Context) {
					w.waitWakeOrDoneSince(loopCtx, w.seq())
				})
				w.wake()
				w.stop(nil)
			}
		})
	}
	wg.Wait()
	w.stop(nil)
}

func TestEvictor_BackgroundWorkerRetriesAfterError(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	fx, _ := newCacheFixture(t)
	payload := deterministicPayload(4096, 89)
	node := fx.seedRemoteFile(t, ctx, store.RootNodeID, "retry-err.bin", payload, false, true)
	fx.writeChunksWithOrder(t, ctx, node, payload, time.Now().Add(time.Minute).UnixNano(), 1)

	ev, err := NewEvictor(EvictorOptions{
		Store:      fx.st,
		Blobs:      fx.blobs,
		LimitBytes: 0,
		RetryBase:  10 * time.Millisecond,
		RetryMax:   40 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewEvictor: %v", err)
	}

	var attempts atomic.Int32
	fx.blobs.SetEvictCheckpointHookForTest(func(id int64) error {
		if id == node.NodeID && attempts.Add(1) == 1 {
			return errors.New("transient checkpoint failure")
		}
		return nil
	})
	t.Cleanup(func() { fx.blobs.SetEvictCheckpointHookForTest(nil) })

	if err := ev.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer ev.Stop()

	waitUntil(t, 5*time.Second, "background evictor auto-retries and reclaims blob", func() bool {
		cur, cErr := ev.CleanUnpinnedAllocatedBytes(ctx)
		return cErr == nil && cur == 0
	})
	if gotAttempts := attempts.Load(); gotAttempts < 2 {
		t.Fatalf("eviction attempts = %d, want >= 2 after transient error", gotAttempts)
	}
	if alloc, aErr := fx.blobs.AllocatedBytes(node.NodeID); aErr != nil || alloc != 0 {
		t.Fatalf("AllocatedBytes after auto-retry = (%d, %v), want 0", alloc, aErr)
	}
	ev.Stop()
}

func TestHydrator_RetriesVerificationIOErrorWithAllChunksPresent(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("cannot enforce 0o000 EACCES when running as root")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	fx, fetcher := newCacheFixture(t)
	payload := deterministicPayload(4096, 91)
	node := fx.seedRemoteFile(t, ctx, store.RootNodeID, "verify-io.bin", payload, true, true)
	fx.writeChunksWithOrder(t, ctx, node, payload, time.Now().Add(time.Minute).UnixNano(), 1)

	blobPath := filepath.Join(fx.blobsDir, fmt.Sprintf("%d", node.NodeID))
	if err := os.Chmod(blobPath, 0o000); err != nil {
		t.Fatalf("Chmod(0000): %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(blobPath, 0o600) })

	dg := NewDiskGuard(DiskGuardOptions{
		StatfsFn: func(string) (int64, error) { return 4 * 1024 * 1024 * 1024, nil },
	})
	h := startTestHydrator(t, ctx, fx, fetcher, dg)

	waitUntil(t, 5*time.Second, "verify-pending deferral keeps HydratedFiles=0 PendingFiles=1", func() bool {
		st := h.Status()
		return st.State == HydrationIdle && st.HydratedFiles == 0 && st.PendingFiles == 1
	})

	if err := os.Chmod(blobPath, 0o600); err != nil {
		t.Fatalf("Chmod(0600): %v", err)
	}

	waitUntil(t, 5*time.Second, "hydrator auto-retries MD5 verification without chunk downloads", func() bool {
		st := h.Status()
		return st.State == HydrationIdle && st.HydratedFiles == 1 && st.PendingFiles == 0
	})
	if calls := fx.dl.Calls(); len(calls) != 0 {
		t.Fatalf("unexpected download calls %v for already-cached blob", calls)
	}
}

func TestEvictor_WriteHydrationExemptsChunksFromHolePunching(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	fx, _ := newCacheFixture(t)
	fullPayload := deterministicPayload(int(2*store.ChunkSize), 95)
	node := fx.seedRemoteFile(t, ctx, store.RootNodeID, "write-hydrate.bin", fullPayload, false, true)

	const limitBytes = 5 * 1024 * 1024
	ev, err := NewEvictor(EvictorOptions{
		Store:      fx.st,
		Blobs:      fx.blobs,
		LimitBytes: limitBytes,
		RetryBase:  10 * time.Millisecond,
		RetryMax:   40 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewEvictor: %v", err)
	}
	if err := ev.Start(ctx); err != nil {
		t.Fatalf("ev.Start: %v", err)
	}
	defer ev.Stop()

	ev.OnOpen(node.NodeID)
	defer ev.OnRelease(node.NodeID)
	ev.BeginWriteHydration(node.NodeID)

	baseTS := time.Now().Add(-time.Minute).UnixNano()
	fx.writeChunksWithOrder(t, ctx, node, fullPayload[:store.ChunkSize], baseTS, 1)
	ev.Trigger(ChunkRef{NodeID: node.NodeID, ChunkIndex: 0})

	if err := fx.blobs.WriteChunk(ctx, node.NodeID, 1, fullPayload[store.ChunkSize:]); err != nil {
		t.Fatalf("WriteChunk 1: %v", err)
	}
	fx.st.TouchAccess(node.NodeID, baseTS+10)
	fx.st.TouchChunkAccess(node.NodeID, 1, baseTS+10)
	if err := fx.st.FlushAccessTimes(ctx); err != nil {
		t.Fatalf("FlushAccessTimes: %v", err)
	}
	ev.Trigger(ChunkRef{NodeID: node.NodeID, ChunkIndex: 1})

	stats, err := ev.Evict(ctx, ChunkRef{NodeID: node.NodeID, ChunkIndex: 1})
	if err != nil {
		t.Fatalf("Evict during write hydration: %v", err)
	}
	if stats.PunchedChunks != 0 || stats.EvictedBlobs != 0 {
		t.Fatalf("expected 0 punched/evicted during write hydration, got %+v", stats)
	}
	for idx := int64(0); idx < 2; idx++ {
		if has, hErr := fx.blobs.HasChunk(ctx, node.NodeID, idx); hErr != nil || !has {
			t.Fatalf("chunk %d punched despite write hydration protection: has=%v err=%v", idx, has, hErr)
		}
	}

	ev.EndWriteHydration(node.NodeID)
	waitUntil(t, 5*time.Second, "evictor reclaims clean unpinned chunks after EndWriteHydration", func() bool {
		cur, cErr := ev.CleanUnpinnedAllocatedBytes(ctx)
		return cErr == nil && cur <= limitBytes
	})
}
