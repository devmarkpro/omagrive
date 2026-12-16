package fs

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"

	"github.com/devmarkpro/omagrive/daemon/internal/store"
)

func TestParseMountinfoAndFindMount(t *testing.T) {
	sample := strings.Join([]string{
		`28 1 259:2 / / rw,relatime shared:1 - ext4 /dev/nvme0n1p2 rw`,
		`102 28 0:45 / /home/user/My\040Drive\011Dir rw,nosuid,nodev - ext4 /dev/sda1 rw`,
		`103 28 0:46 / /home/user/My\040Drive\011Dir rw,nosuid,nodev - fuse.omagdrive omagdrive rw`,
		`104 28 0:47 / /home/user/Esc\134Line\012Mount rw - fuse.sshfs remote:/dir rw`,
	}, "\n")

	entries, err := ParseMountinfo(strings.NewReader(sample))
	if err != nil {
		t.Fatalf("ParseMountinfo: %v", err)
	}
	if len(entries) != 4 {
		t.Fatalf("len(entries) = %d, want 4", len(entries))
	}
	if entries[3].MountPoint != "/home/user/Esc\\Line\nMount" || entries[3].FSType != "fuse.sshfs" {
		t.Fatalf("unescaped entry[3] = %+v", entries[3])
	}

	// Stacked mount returns topmost (last) matching entry.
	got, found, err := findMountIn(strings.NewReader(sample), "/home/user/My Drive\tDir")
	if err != nil || !found {
		t.Fatalf("findMountIn = (%+v, %v, %v)", got, found, err)
	}
	if got.FSType != "fuse.omagdrive" || got.MountSource != "omagdrive" {
		t.Fatalf("stacked mount mismatch: %+v", got)
	}

	if _, foundMissing, err := findMountIn(strings.NewReader(sample), "/nonexistent/mount"); err != nil || foundMissing {
		t.Fatalf("missing mount = (%v, %v)", foundMissing, err)
	}

	// Root "/", trailing slash, and symlinked parent fallback cases.
	rootEntry, foundRoot, err := findMountIn(strings.NewReader(sample), "/")
	if err != nil || !foundRoot || rootEntry.FSType != "ext4" {
		t.Fatalf("root lookup = (%+v, %v, %v)", rootEntry, foundRoot, err)
	}
	trailingEntry, foundTrailing, err := findMountIn(strings.NewReader(sample), "/home/user/My Drive\tDir/")
	if err != nil || !foundTrailing || trailingEntry.FSType != "fuse.omagdrive" {
		t.Fatalf("trailing slash lookup = (%+v, %v, %v)", trailingEntry, foundTrailing, err)
	}

	parentBase := t.TempDir()
	realParent := filepath.Join(parentBase, "real")
	if err := os.Mkdir(realParent, 0o755); err != nil {
		t.Fatalf("Mkdir realParent: %v", err)
	}
	symParent := filepath.Join(parentBase, "sym")
	if err := os.Symlink(realParent, symParent); err != nil {
		t.Fatalf("Symlink parent: %v", err)
	}
	canonParent, err := filepath.EvalSymlinks(realParent)
	if err != nil {
		t.Fatalf("EvalSymlinks(realParent): %v", err)
	}
	symLine := "201 28 0:50 / " + filepath.Join(canonParent, "mnt") + " rw - fuse.omagdrive omagdrive rw\n"
	symFoundEntry, symFound, err := findMountIn(strings.NewReader(symLine), filepath.Join(symParent, "mnt"))
	if err != nil || !symFound || symFoundEntry.FSType != "fuse.omagdrive" {
		t.Fatalf("symlinked parent fallback = (%+v, %v, %v)", symFoundEntry, symFound, err)
	}
}

func TestFindFusermount3(t *testing.T) {
	dir := t.TempDir()
	nonExec := filepath.Join(dir, "nonexec")
	worldWritable := filepath.Join(dir, "worldwritable")
	good := filepath.Join(dir, "fusermount3")
	subDir := filepath.Join(dir, "subdir")

	if err := os.WriteFile(nonExec, []byte("#!/bin/sh\n"), 0o644); err != nil {
		t.Fatalf("WriteFile nonExec: %v", err)
	}
	if err := os.WriteFile(worldWritable, []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatalf("WriteFile worldWritable: %v", err)
	}
	if err := os.Chmod(worldWritable, 0o777); err != nil {
		t.Fatalf("Chmod worldWritable: %v", err)
	}
	if err := os.WriteFile(good, []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatalf("WriteFile good: %v", err)
	}
	if err := os.Mkdir(subDir, 0o755); err != nil {
		t.Fatalf("Mkdir subDir: %v", err)
	}

	got, err := findFusermount3In([]string{
		"relative/fusermount3",
		filepath.Join(dir, "missing"),
		subDir,
		nonExec,
		worldWritable,
		good,
	})
	if err != nil || got != good {
		t.Fatalf("findFusermount3In = (%q, %v), want %q", got, err, good)
	}

	if _, err := findFusermount3In([]string{nonExec, worldWritable}); err == nil {
		t.Fatal("expected error when no valid candidate exists")
	}
}

func TestUnmountStaleGuards(t *testing.T) {
	var nilCtx context.Context
	if _, err := UnmountStale(nilCtx, "/tmp/mnt"); err == nil {
		t.Fatal("expected error for nil context")
	}
	if _, err := UnmountStale(context.Background(), "  "); err == nil {
		t.Fatal("expected error for empty mountpoint")
	}

	t.Run("refuses_direct_symlink", func(t *testing.T) {
		base := t.TempDir()
		target := filepath.Join(base, "real")
		link := filepath.Join(base, "link")
		if err := os.Mkdir(target, 0o755); err != nil {
			t.Fatalf("Mkdir: %v", err)
		}
		if err := os.Symlink(target, link); err != nil {
			t.Fatalf("Symlink: %v", err)
		}
		var ran bool
		unmounted, err := unmountStaleWith(context.Background(), link, unmountDeps{
			isOmaGDriveMount: func(string) (bool, error) { return true, nil },
			findFusermount3:  func() (string, error) { return "/usr/bin/fusermount3", nil },
			runCmd: func(context.Context, string, ...string) error {
				ran = true
				return nil
			},
		})
		if err == nil || !strings.Contains(err.Error(), "symlink") || unmounted || ran {
			t.Fatalf("symlink unmountStale = (%v, %v, ran=%v), want symlink error", unmounted, err, ran)
		}
	})

	t.Run("never_touches_non_omagdrive_mount", func(t *testing.T) {
		var ran bool
		unmounted, err := unmountStaleWith(context.Background(), "/mnt/other", unmountDeps{
			isOmaGDriveMount: func(string) (bool, error) { return false, nil },
			findFusermount3:  func() (string, error) { return "/usr/bin/fusermount3", nil },
			runCmd: func(context.Context, string, ...string) error {
				ran = true
				return nil
			},
		})
		if err != nil || unmounted || ran {
			t.Fatalf("unmountStaleWith non-omagdrive = (%v, %v, ran=%v)", unmounted, err, ran)
		}
	})

	t.Run("unmounts_verified_fuse_omagdrive_mount", func(t *testing.T) {
		mounted := true
		var gotBin string
		var gotArgs []string
		unmounted, err := unmountStaleWith(context.Background(), "/home/u/GoogleDrive", unmountDeps{
			isOmaGDriveMount: func(string) (bool, error) { return mounted, nil },
			findFusermount3:  func() (string, error) { return "/usr/bin/fusermount3", nil },
			runCmd: func(_ context.Context, bin string, args ...string) error {
				gotBin = bin
				gotArgs = slices.Clone(args)
				mounted = false
				return nil
			},
		})
		if err != nil || !unmounted {
			t.Fatalf("unmountStaleWith omagdrive = (%v, %v)", unmounted, err)
		}
		wantArgs := []string{"-u", "-z", "--", "/home/u/GoogleDrive"}
		if gotBin != "/usr/bin/fusermount3" || !slices.Equal(gotArgs, wantArgs) {
			t.Fatalf("cmd = (%q, %v), want (/usr/bin/fusermount3, %v)", gotBin, gotArgs, wantArgs)
		}
	})

	t.Run("propagates_failure_when_still_mounted", func(t *testing.T) {
		unmounted, err := unmountStaleWith(context.Background(), "/home/u/GoogleDrive", unmountDeps{
			isOmaGDriveMount: func(string) (bool, error) { return true, nil },
			findFusermount3:  func() (string, error) { return "/usr/bin/fusermount3", nil },
			runCmd: func(context.Context, string, ...string) error {
				return errors.New("permission denied")
			},
		})
		if err == nil || unmounted {
			t.Fatalf("expected error while still mounted, got (%v, %v)", unmounted, err)
		}
	})
}

func TestEnsureMountpointEmpty(t *testing.T) {
	ctx := context.Background()
	var nilCtx context.Context
	if err := EnsureMountpointEmpty(nilCtx, "/tmp/ignored"); err == nil {
		t.Fatal("expected error for nil context")
	}
	if err := EnsureMountpointEmpty(ctx, ""); !errors.Is(err, ErrInvalidMountpoint) {
		t.Fatalf("empty path err = %v, want ErrInvalidMountpoint", err)
	}

	base := t.TempDir()

	// Missing dir is created automatically.
	missingDir := filepath.Join(base, "new-mount")
	if err := EnsureMountpointEmpty(ctx, missingDir); err != nil {
		t.Fatalf("EnsureMountpointEmpty missing dir: %v", err)
	}
	if info, err := os.Stat(missingDir); err != nil || !info.IsDir() {
		t.Fatalf("expected created directory at %s: (%v, %v)", missingDir, info, err)
	}

	// Non-empty dir is rejected.
	nonEmptyDir := filepath.Join(base, "non-empty")
	if err := os.Mkdir(nonEmptyDir, 0o755); err != nil {
		t.Fatalf("Mkdir nonEmpty: %v", err)
	}
	if err := os.WriteFile(filepath.Join(nonEmptyDir, "keep.txt"), []byte("data"), 0o600); err != nil {
		t.Fatalf("WriteFile keep.txt: %v", err)
	}
	if err := EnsureMountpointEmpty(ctx, nonEmptyDir); !errors.Is(err, ErrMountpointNotEmpty) {
		t.Fatalf("non-empty err = %v, want ErrMountpointNotEmpty", err)
	}

	// Symlink and regular file are rejected.
	linkPath := filepath.Join(base, "sym")
	if err := os.Symlink(missingDir, linkPath); err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	if err := EnsureMountpointEmpty(ctx, linkPath); !errors.Is(err, ErrInvalidMountpoint) {
		t.Fatalf("symlink err = %v, want ErrInvalidMountpoint", err)
	}

	regFile := filepath.Join(base, "file")
	if err := os.WriteFile(regFile, []byte("x"), 0o600); err != nil {
		t.Fatalf("WriteFile regFile: %v", err)
	}
	if err := EnsureMountpointEmpty(ctx, regFile); !errors.Is(err, ErrInvalidMountpoint) {
		t.Fatalf("regular file err = %v, want ErrInvalidMountpoint", err)
	}

	t.Run("enotconn_stale_recovery_and_busy_mount", func(t *testing.T) {
		emptyDir := filepath.Join(base, "recovered")
		if err := os.Mkdir(emptyDir, 0o750); err != nil {
			t.Fatalf("Mkdir emptyDir: %v", err)
		}
		dirInfo, err := os.Lstat(emptyDir)
		if err != nil {
			t.Fatalf("Lstat emptyDir: %v", err)
		}

		// ENOTCONN recovered via UnmountStale -> empty dir succeeds.
		calls := 0
		err = ensureMountpointEmptyWith(ctx, emptyDir, ensureMountDeps{
			lstat: func(string) (os.FileInfo, error) {
				calls++
				if calls == 1 {
					return nil, syscall.ENOTCONN
				}
				return dirInfo, nil
			},
			mkdirAll:     os.MkdirAll,
			unmountStale: func(context.Context, string) (bool, error) { return true, nil },
			findMount:    func(string) (MountEntry, bool, error) { return MountEntry{}, false, nil },
			readDir:      os.ReadDir,
		})
		if err != nil {
			t.Fatalf("ENOTCONN recovery err = %v, want nil", err)
		}

		// ENOTCONN on non-OmaGDrive mount is rejected.
		err = ensureMountpointEmptyWith(ctx, emptyDir, ensureMountDeps{
			lstat:        func(string) (os.FileInfo, error) { return nil, syscall.ENOTCONN },
			mkdirAll:     os.MkdirAll,
			unmountStale: func(context.Context, string) (bool, error) { return false, nil },
			findMount:    func(string) (MountEntry, bool, error) { return MountEntry{}, false, nil },
			readDir:      os.ReadDir,
		})
		if !errors.Is(err, ErrInvalidMountpoint) {
			t.Fatalf("ENOTCONN foreign mount err = %v, want ErrInvalidMountpoint", err)
		}

		// Active mount on mountpoint returns ErrMountpointBusy.
		err = ensureMountpointEmptyWith(ctx, emptyDir, ensureMountDeps{
			lstat:        os.Lstat,
			mkdirAll:     os.MkdirAll,
			unmountStale: UnmountStale,
			findMount:    func(string) (MountEntry, bool, error) { return MountEntry{FSType: "fuse.omagdrive"}, true, nil },
			readDir:      os.ReadDir,
		})
		if !errors.Is(err, ErrMountpointBusy) {
			t.Fatalf("busy mount err = %v, want ErrMountpointBusy", err)
		}
	})
}

func TestFillAttrAndWriteErrno(t *testing.T) {
	cases := []struct {
		name       string
		node       store.Node
		wantMode   uint32
		wantNlink  uint32
		wantSize   uint64
		wantBlocks uint64
		wantWrite  syscall.Errno
	}{
		{
			name:       "editable_dir",
			node:       store.Node{NodeID: 2, IsDir: true, CanEdit: true},
			wantMode:   fuse.S_IFDIR | 0o755,
			wantNlink:  2,
			wantSize:   0,
			wantBlocks: 0,
			wantWrite:  syscall.EROFS,
		},
		{
			name:       "readonly_dir",
			node:       store.Node{NodeID: 3, IsDir: true, CanEdit: false},
			wantMode:   fuse.S_IFDIR | 0o555,
			wantNlink:  2,
			wantSize:   0,
			wantBlocks: 0,
			wantWrite:  syscall.EACCES,
		},
		{
			name:       "editable_file_blocks_ceil",
			node:       store.Node{NodeID: 4, Size: 1025, CanEdit: true, MTime: 1700000001_500000000},
			wantMode:   fuse.S_IFREG | 0o644,
			wantNlink:  1,
			wantSize:   1025,
			wantBlocks: 3,
			wantWrite:  syscall.EROFS,
		},
		{
			name:       "readonly_file",
			node:       store.Node{NodeID: 5, Size: 512, CanEdit: false},
			wantMode:   fuse.S_IFREG | 0o444,
			wantNlink:  1,
			wantSize:   512,
			wantBlocks: 1,
			wantWrite:  syscall.EACCES,
		},
		{
			name:       "workspace_stub",
			node:       store.Node{NodeID: 6, Size: 97, CanEdit: true, IsWorkspaceStub: true},
			wantMode:   fuse.S_IFREG | 0o444,
			wantNlink:  1,
			wantSize:   97,
			wantBlocks: 1,
			wantWrite:  syscall.EACCES,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var attr fuse.Attr
			fillAttr(tc.node, &attr)
			if attr.Ino != uint64(tc.node.NodeID) || attr.Mode != tc.wantMode || attr.Nlink != tc.wantNlink ||
				attr.Size != tc.wantSize || attr.Blocks != tc.wantBlocks || attr.Blksize != 4096 {
				t.Fatalf("fillAttr = %+v, want mode=%o nlink=%d size=%d blocks=%d",
					attr, tc.wantMode, tc.wantNlink, tc.wantSize, tc.wantBlocks)
			}
			if gotErrno := writeErrno(tc.node); gotErrno != tc.wantWrite {
				t.Fatalf("writeErrno = %v, want %v", gotErrno, tc.wantWrite)
			}
		})
	}
}

func TestParseMountinfo_NonBreakingSpace(t *testing.T) {
	line := "202 28 0:51 / /home/user/Drive\u00a0Data rw,nosuid - fuse.omagdrive omagdrive rw\n"
	entries, err := ParseMountinfo(strings.NewReader(line))
	if err != nil || len(entries) != 1 {
		t.Fatalf("ParseMountinfo = (%+v, %v)", entries, err)
	}
	if entries[0].MountPoint != "/home/user/Drive\u00a0Data" || entries[0].FSType != "fuse.omagdrive" {
		t.Fatalf("NBSP mountpoint corrupted: %+v", entries[0])
	}
	got, found, err := findMountIn(strings.NewReader(line), "/home/user/Drive\u00a0Data")
	if err != nil || !found || got.FSType != "fuse.omagdrive" {
		t.Fatalf("findMountIn NBSP = (%+v, %v, %v)", got, found, err)
	}
}

func TestSplitUnixNanoAndFillAttrPre1970(t *testing.T) {
	for _, tc := range []struct {
		name     string
		ns       int64
		wantSec  uint64
		wantNsec uint32
	}{
		{"zero", 0, 0, 0},
		{"positive", 1700000001_500000000, 1700000001, 500000000},
		{"neg_exact_sec", -1_000_000_000, ^uint64(0), 0},
		{"neg_half_sec", -500_000_000, ^uint64(0), 500000000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sec, nsec := splitUnixNano(tc.ns)
			if sec != tc.wantSec || nsec != tc.wantNsec {
				t.Fatalf("splitUnixNano(%d) = (%d, %d), want (%d, %d)", tc.ns, sec, nsec, tc.wantSec, tc.wantNsec)
			}
			var attr fuse.Attr
			fillAttr(store.Node{NodeID: 7, Size: 10, MTime: tc.ns}, &attr)
			if attr.Mtime != tc.wantSec || attr.Mtimensec != tc.wantNsec || attr.Atime != tc.wantSec || attr.Atimensec != tc.wantNsec {
				t.Fatalf("fillAttr pre-1970 mismatch: got (%d.%d), want (%d.%d)", attr.Mtime, attr.Mtimensec, tc.wantSec, tc.wantNsec)
			}
		})
	}
}

type stubWriteHydrator struct {
	calls int
	fn    func(ctx context.Context, node store.Node) error
}

func (s *stubWriteHydrator) HydrateForWrite(ctx context.Context, node store.Node) error {
	s.calls++
	if s.fn != nil {
		return s.fn(ctx, node)
	}
	return nil
}

type stubUploadNotifier struct {
	count int
}

func (s *stubUploadNotifier) Notify() { s.count++ }

func TestWriteErrnoNameValidationAndSpikeS04Open(t *testing.T) {
	ctx := context.Background()

	// Validate POSIX name boundaries.
	if got := validateFSPOSIXName("ok-file.txt"); got != 0 {
		t.Fatalf("valid name got errno %v", got)
	}
	if got := validateFSPOSIXName(strings.Repeat("a", store.MaxPOSIXNameBytes+1)); got != syscall.ENAMETOOLONG {
		t.Fatalf("long name got %v, want ENAMETOOLONG", got)
	}
	for _, bad := range []string{"", ".", "..", "a/b", "x\x00y"} {
		if got := validateFSPOSIXName(bad); got != syscall.EINVAL {
			t.Fatalf("bad name %q got %v, want EINVAL", bad, got)
		}
	}

	// Validate errno mapping.
	errCases := []struct {
		err  error
		want syscall.Errno
	}{
		{store.ErrAlreadyExists, syscall.EEXIST},
		{store.ErrNotDir, syscall.ENOTDIR},
		{store.ErrIsDir, syscall.EISDIR},
		{store.ErrPermission, syscall.EACCES},
		{store.ErrNotFound, syscall.ENOENT},
		{store.ErrNotEmpty, syscall.ENOTEMPTY},
		{store.ErrIncompleteHydration, syscall.EIO},
		{store.ErrBlobSymlink, syscall.EIO},
		{syscall.ENOSPC, syscall.ENOSPC},
		{syscall.EROFS, syscall.EROFS},
	}
	for _, tc := range errCases {
		if got := mapWriteErrno(ctx, tc.err); got != tc.want {
			t.Fatalf("mapWriteErrno(%v) = %v, want %v", tc.err, got, tc.want)
		}
	}

	// Unit test Spike S04 & hydration gate on DriveNode directly.
	baseDir := t.TempDir()
	st, stErr := store.Open(filepath.Join(baseDir, "index.db"))
	blobs, blobErr := store.NewBlobStore(filepath.Join(baseDir, "blobs"), st)
	if stErr != nil || blobErr != nil {
		t.Fatalf("open test storage: store=%v blobs=%v", stErr, blobErr)
	}
	t.Cleanup(func() { _ = st.Close() })

	drvID := "drv-s04"
	rootID := store.RootNodeID
	cleanNode, err := st.UpsertNode(ctx, store.Node{
		ParentID:    &rootID,
		DriveID:     &drvID,
		DriveName:   "probe.txt",
		Size:        12,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
		MTime:       1000,
	})
	if err != nil {
		t.Fatalf("UpsertNode: %v", err)
	}

	hyd := &stubWriteHydrator{fn: func(ctx context.Context, node store.Node) error {
		return blobs.WriteChunk(ctx, node.NodeID, 0, []byte("0123456789ab"))
	}}
	notif := &stubUploadNotifier{}
	state, err := newMountState(MountOptions{
		Store:          st,
		Blobs:          blobs,
		Hydrator:       hyd,
		UploadNotifier: notif,
		UploadDebounce: -1,
	}, nil)
	if err != nil {
		t.Fatalf("newMountState: %v", err)
	}
	d := newDriveNode(cleanNode.NodeID, state)

	// Open(O_WRONLY) without O_TRUNC must NOT hydrate, dirty, or enqueue on Release.
	fh, flags, errno := d.Open(ctx, syscall.O_WRONLY)
	if errno != 0 || flags != 0 {
		t.Fatalf("Open(O_WRONLY) = (%v, %d, %v)", fh, flags, errno)
	}
	if hyd.calls != 0 || notif.count != 0 {
		t.Fatalf("Spike S04 violated on Open: hyd=%d notif=%d", hyd.calls, notif.count)
	}
	if errno := d.Release(ctx, fh); errno != 0 {
		t.Fatalf("Release err = %v", errno)
	}
	afterProbe, _ := st.GetNode(ctx, cleanNode.NodeID)
	if afterProbe.Dirty || notif.count != 0 {
		t.Fatalf("Spike S04 violated after Release: dirty=%v notif=%d", afterProbe.Dirty, notif.count)
	}

	// Partial Write triggers HydrateForWrite once, writes, and overlays Getattr (INV-STORE-03).
	fh2, _, errno := d.Open(ctx, syscall.O_WRONLY)
	if errno != 0 {
		t.Fatalf("second Open(O_WRONLY) errno = %v", errno)
	}
	if written, wErrno := d.Write(ctx, fh2, []byte("XY"), 2); wErrno != 0 || written != 2 {
		t.Fatalf("Write = (%d, %v)", written, wErrno)
	}
	if hyd.calls != 1 {
		t.Fatalf("HydrateForWrite calls = %d, want 1", hyd.calls)
	}
	var attrOut fuse.AttrOut
	if gErrno := d.Getattr(ctx, fh2, &attrOut); gErrno != 0 || attrOut.Size != 12 || attrOut.Blocks != 1 {
		t.Fatalf("Getattr live = (%v, size=%d blocks=%d)", gErrno, attrOut.Size, attrOut.Blocks)
	}
	_ = d.Release(ctx, fh2)
	if notif.count != 1 {
		t.Fatalf("UploadNotifier count after Release = %d, want 1", notif.count)
	}

	// Blobs == nil keeps mount strictly EROFS.
	roState, roErr := newMountState(MountOptions{Store: st}, nil)
	if roErr != nil {
		t.Fatalf("ro newMountState: %v", roErr)
	}
	roNode := newDriveNode(cleanNode.NodeID, roState)
	if _, _, roErrno := roNode.Open(ctx, syscall.O_WRONLY); roErrno != syscall.EROFS {
		t.Fatalf("RO Open(O_WRONLY) = %v, want EROFS", roErrno)
	}
}

type stubHandleTracker struct {
	active             map[int64]int
	opens              map[int64]int
	writeHydrateActive map[int64]int
	writeHydrateBegins map[int64]int
	writeHydrateEnds   map[int64]int
}

func newStubHandleTracker() *stubHandleTracker {
	return &stubHandleTracker{
		active:             make(map[int64]int),
		opens:              make(map[int64]int),
		writeHydrateActive: make(map[int64]int),
		writeHydrateBegins: make(map[int64]int),
		writeHydrateEnds:   make(map[int64]int),
	}
}

func (s *stubHandleTracker) OnOpen(id int64) {
	s.active[id]++
	s.opens[id]++
}

func (s *stubHandleTracker) OnRelease(id int64) {
	if s.active[id] > 0 {
		s.active[id]--
	}
}

func (s *stubHandleTracker) BeginWriteHydration(id int64) {
	s.writeHydrateActive[id]++
	s.writeHydrateBegins[id]++
}

func (s *stubHandleTracker) EndWriteHydration(id int64) {
	if s.writeHydrateActive[id] > 0 {
		s.writeHydrateActive[id]--
	}
	s.writeHydrateEnds[id]++
}

func setupWritableUnitHarness(
	t *testing.T, hyd *stubWriteHydrator, notif *stubUploadNotifier, tracker OpenHandleTracker,
) (*store.Store, *store.BlobStore, *mountState) {
	t.Helper()
	dir := t.TempDir()
	st, stErr := store.Open(filepath.Join(dir, "index.db"))
	if stErr == nil {
		t.Cleanup(func() { _ = st.Close() })
	}
	blobs, blobErr := store.NewBlobStore(filepath.Join(dir, "blobs"), st)
	if stErr != nil || blobErr != nil {
		t.Fatalf("setupWritableUnitHarness storage err: store=%v blobs=%v", stErr, blobErr)
	}
	ms, err := newMountState(MountOptions{
		Store:          st,
		Blobs:          blobs,
		Hydrator:       hyd,
		HandleTracker:  tracker,
		UploadNotifier: notif,
		UploadDebounce: -1,
	}, nil)
	if err != nil {
		t.Fatalf("newMountState: %v", err)
	}
	return st, blobs, ms
}

func insertCleanWritableDriveFile(t *testing.T, st *store.Store, name, driveID string, size, mtime int64) store.Node {
	t.Helper()
	rootID := store.RootNodeID
	n, err := st.UpsertNode(context.Background(), store.Node{
		ParentID:    &rootID,
		DriveID:     &driveID,
		DriveName:   name,
		Size:        size,
		MTime:       mtime,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("UpsertNode %s: %v", name, err)
	}
	return n
}

func TestFSReviewProbeAttrsMultiHandleSetattrAndEvictorProtection(t *testing.T) {
	ctx := context.Background()
	hyd := &stubWriteHydrator{}
	notif := &stubUploadNotifier{}
	tracker := newStubHandleTracker()
	st, blobs, state := setupWritableUnitHarness(t, hyd, notif, tracker)

	// (a) Open O_WRONLY probe on partially cached clean Drive file preserves Drive size & mtime.
	const driveMTime = int64(5_000_000_000)
	probeFile := insertCleanWritableDriveFile(t, st, "partial.bin", "drv-partial", 12, driveMTime)
	if err := blobs.WriteChunk(ctx, probeFile.NodeID, 0, []byte("0123")); err != nil {
		t.Fatalf("WriteChunk partial: %v", err)
	}
	hyd.fn = func(ctx context.Context, node store.Node) error {
		return blobs.WriteChunk(ctx, node.NodeID, 0, []byte("0123456789ab"))
	}
	dProbe := newDriveNode(probeFile.NodeID, state)
	fhProbe, _, errno := dProbe.Open(ctx, syscall.O_WRONLY)
	if errno != 0 {
		t.Fatalf("Open O_WRONLY partial = %v", errno)
	}
	var out fuse.AttrOut
	if errno := dProbe.Getattr(ctx, fhProbe, &out); errno != 0 {
		t.Fatalf("Getattr(fhProbe) = %v", errno)
	}
	if out.Size != 12 || out.Mtime != 5 || out.Mtimensec != 0 {
		t.Fatalf("probe Getattr leaked partial local attr: size=%d mtime=%d.%d", out.Size, out.Mtime, out.Mtimensec)
	}

	// (b) Closed dirty edit on Drive file reflects local size & updated mtime.
	if _, errno := dProbe.Write(ctx, fhProbe, []byte("XYZ"), 12); errno != 0 {
		t.Fatalf("Write extend dirty = %v", errno)
	}
	if errno := dProbe.Release(ctx, fhProbe); errno != 0 {
		t.Fatalf("Release probe = %v", errno)
	}
	if errno := dProbe.Getattr(ctx, nil, &out); errno != 0 {
		t.Fatalf("Getattr(nil) closed dirty = %v", errno)
	}
	if out.Size != 15 || out.Mtime <= 5 {
		t.Fatalf("closed dirty Getattr = (size=%d, mtime=%d), want (15, >5)", out.Size, out.Mtime)
	}

	// (c) Setattr(mtime) on RootNodeID and a folder succeeds.
	rootNode := newDriveNode(store.RootNodeID, state)
	var mtimeIn fuse.SetAttrIn
	mtimeIn.Valid = fuse.FATTR_MTIME
	mtimeIn.Mtime = 1234
	if errno := rootNode.Setattr(ctx, nil, &mtimeIn, &out); errno != 0 {
		t.Fatalf("Setattr(mtime) on RootNodeID = %v", errno)
	}
	subDir, err := st.CreateLocalNode(ctx, store.RootNodeID, "sub-dir", true, 1000, false)
	if err != nil {
		t.Fatalf("CreateLocalNode subDir: %v", err)
	}
	dDir := newDriveNode(subDir.NodeID, state)
	if errno := dDir.Setattr(ctx, nil, &mtimeIn, &out); errno != 0 || out.Mtime != 1234 {
		t.Fatalf("Setattr(mtime) on dir = (%v, mtime=%d)", errno, out.Mtime)
	}

	// (d) Setattr(size=0) with fh==nil while O_WRONLY probe handle is open defers upload until Release.
	truncProbe := insertCleanWritableDriveFile(t, st, "trunc-probe.txt", "drv-tp", 10, driveMTime)
	dTP := newDriveNode(truncProbe.NodeID, state)
	fhTP, _, errno := dTP.Open(ctx, syscall.O_WRONLY)
	if errno != 0 {
		t.Fatalf("Open O_WRONLY truncProbe = %v", errno)
	}
	notifBefore := notif.count
	var sizeZeroIn fuse.SetAttrIn
	sizeZeroIn.Valid = fuse.FATTR_SIZE
	sizeZeroIn.Size = 0
	if errno := dTP.Setattr(ctx, nil, &sizeZeroIn, &out); errno != 0 {
		t.Fatalf("Setattr(size=0) under probe = %v", errno)
	}
	if notif.count != notifBefore {
		t.Fatalf("expected deferred upload under open probe, notif jumped %d -> %d", notifBefore, notif.count)
	}
	if errno := dTP.Release(ctx, fhTP); errno != 0 {
		t.Fatalf("Release fhTP = %v", errno)
	}
	if notif.count != notifBefore+1 {
		t.Fatalf("expected upload scheduled on probe Release, notif=%d want %d", notif.count, notifBefore+1)
	}

	// (e) Two concurrent write handles: openWriteCounts drains to 0 cleanly and upload schedules ONLY on final close.
	multi := insertCleanWritableDriveFile(t, st, "multi.txt", "drv-multi", 5, driveMTime)
	if err := blobs.WriteChunk(ctx, multi.NodeID, 0, []byte("hello")); err != nil {
		t.Fatalf("WriteChunk multi: %v", err)
	}
	dMulti := newDriveNode(multi.NodeID, state)
	fh1, _, errno := dMulti.Open(ctx, syscall.O_WRONLY)
	if errno != 0 {
		t.Fatalf("Open fh1 = %v", errno)
	}
	fh2, _, errno := dMulti.Open(ctx, syscall.O_WRONLY)
	if errno != 0 {
		t.Fatalf("Open fh2 = %v", errno)
	}
	if _, errno := dMulti.Write(ctx, fh1, []byte("!"), 5); errno != 0 {
		t.Fatalf("Write fh1 = %v", errno)
	}
	notifBefore = notif.count
	if errno := dMulti.Release(ctx, fh1); errno != 0 {
		t.Fatalf("Release fh1 = %v", errno)
	}
	state.openWriteMu.Lock()
	midCount := state.openWriteCounts[multi.NodeID]
	state.openWriteMu.Unlock()
	if midCount != 1 || notif.count != notifBefore {
		t.Fatalf("after first close: openWriteCount=%d notif=%d, want (1, %d)", midCount, notif.count, notifBefore)
	}
	if errno := dMulti.Release(ctx, fh2); errno != 0 {
		t.Fatalf("Release fh2 = %v", errno)
	}
	state.openWriteMu.Lock()
	finalCount, hasEntry := state.openWriteCounts[multi.NodeID]
	state.openWriteMu.Unlock()
	if hasEntry || finalCount != 0 || notif.count != notifBefore+1 {
		t.Fatalf("after final close: openWriteCount=(%d,%v) notif=%d, want (0,false,%d)", finalCount, hasEntry, notif.count, notifBefore+1)
	}

	// (f) Setattr(size>0) with fh==nil protects node via HandleTracker & WriteHydrationProtector across hydration and retries transient states.
	retryFile := insertCleanWritableDriveFile(t, st, "retry-trunc.txt", "drv-rt", 10, driveMTime)
	hyd.calls = 0
	hyd.fn = func(ctx context.Context, node store.Node) error {
		if tracker.active[node.NodeID] < 1 {
			t.Errorf("HandleTracker not protecting node %d during HydrateForWrite", node.NodeID)
		}
		if tracker.writeHydrateActive[node.NodeID] != 1 {
			t.Errorf("WriteHydrationProtector not active for node %d during HydrateForWrite (active=%d)",
				node.NodeID, tracker.writeHydrateActive[node.NodeID])
		}
		switch hyd.calls {
		case 1:
			return store.ErrIncompleteHydration
		case 2:
			return store.ErrStaleNodeVersion
		default:
			return blobs.WriteChunk(ctx, node.NodeID, 0, []byte("0123456789"))
		}
	}
	dRetry := newDriveNode(retryFile.NodeID, state)
	var sizeFiveIn fuse.SetAttrIn
	sizeFiveIn.Valid = fuse.FATTR_SIZE
	sizeFiveIn.Size = 5
	if errno := dRetry.Setattr(ctx, nil, &sizeFiveIn, &out); errno != 0 {
		t.Fatalf("Setattr(size=5) with hydration retries = %v", errno)
	}
	if hyd.calls != 3 || out.Size != 5 || tracker.opens[retryFile.NodeID] < 1 || tracker.active[retryFile.NodeID] != 0 ||
		tracker.writeHydrateActive[retryFile.NodeID] != 0 || tracker.writeHydrateBegins[retryFile.NodeID] != 1 || tracker.writeHydrateEnds[retryFile.NodeID] != 1 {
		t.Fatalf("unexpected retry/tracker result: calls=%d size=%d opens=%d active=%d whActive=%d whBegins=%d whEnds=%d",
			hyd.calls, out.Size, tracker.opens[retryFile.NodeID], tracker.active[retryFile.NodeID],
			tracker.writeHydrateActive[retryFile.NodeID], tracker.writeHydrateBegins[retryFile.NodeID], tracker.writeHydrateEnds[retryFile.NodeID])
	}
}

type atomicUploadNotifier struct {
	count atomic.Int32
	ch    chan struct{}
}

func (a *atomicUploadNotifier) Notify() {
	a.count.Add(1)
	if a.ch != nil {
		select {
		case a.ch <- struct{}{}:
		default:
		}
	}
}

func seedFailedReleaseEnqueueRetry(
	t *testing.T,
	ctx context.Context,
	st *store.Store,
	blobs *store.BlobStore,
	state *mountState,
	name string,
) (*DriveNode, store.Node) {
	t.Helper()
	node, err := st.CreateLocalNode(ctx, store.RootNodeID, name, false, 100, false)
	if err != nil {
		t.Fatalf("CreateLocalNode %s: %v", name, err)
	}
	if err := blobs.CreateEmptyDirtyBlob(ctx, node.NodeID); err != nil {
		t.Fatalf("CreateEmptyDirtyBlob %s: %v", name, err)
	}
	d := newDriveNode(node.NodeID, state)
	fh, _, errno := d.Open(ctx, syscall.O_WRONLY)
	if errno != 0 {
		t.Fatalf("Open O_WRONLY %s = %v", name, errno)
	}
	if _, errno := d.Write(ctx, fh, []byte("payload"), 0); errno != 0 {
		t.Fatalf("Write %s = %v", name, errno)
	}
	if _, err := st.Writer().ExecContext(ctx, `CREATE TRIGGER fail_enqueue BEFORE INSERT ON upload_queue BEGIN SELECT RAISE(ABORT, 'transient busy'); END`); err != nil {
		t.Fatalf("create trigger: %v", err)
	}
	if errno := d.Release(ctx, fh); errno != 0 {
		t.Fatalf("Release %s = %v", name, errno)
	}
	return d, node
}

func TestFSReleaseEnqueueRetryRecoversWithoutSecondWrite(t *testing.T) {
	ctx := context.Background()
	st, blobs, state := setupWritableUnitHarness(t, nil, nil, nil)
	an := &atomicUploadNotifier{ch: make(chan struct{}, 4)}
	state.notifier = an
	state.enqueueRetryInterval = 15 * time.Millisecond
	t.Cleanup(state.stop)

	d, node := seedFailedReleaseEnqueueRetry(t, ctx, st, blobs, state, "retry-rel.txt")
	if an.count.Load() != 0 || !state.hasPendingRetryNodes() {
		t.Fatalf("expected failed enqueue retained for background retry: notif=%d pendingRetry=%v", an.count.Load(), state.hasPendingRetryNodes())
	}
	if n, err := st.CountPendingUploads(ctx); err != nil || n != 0 {
		t.Fatalf("expected 0 pending uploads while trigger blocks enqueue, got (%d, %v)", n, err)
	}

	// Remove the transient fault without touching the file again; background retry loop must drain it.
	if _, err := st.Writer().ExecContext(ctx, `DROP TRIGGER fail_enqueue`); err != nil {
		t.Fatalf("drop trigger: %v", err)
	}

	select {
	case <-an.ch:
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for background enqueue retry (notif=%d pendingRetry=%v)", an.count.Load(), state.hasPendingRetryNodes())
	}
	if an.count.Load() != 1 || state.hasPendingRetryNodes() {
		t.Fatalf("post-retry state = (notif=%d pendingRetry=%v), want (1, false)", an.count.Load(), state.hasPendingRetryNodes())
	}
	if n, err := st.CountPendingUploads(ctx); err != nil || n != 1 {
		t.Fatalf("CountPendingUploads after retry = (%d, %v), want 1", n, err)
	}

	// Setattr(mtime) on regular local file updates both SQLite and blob mtime atomically via UpdateNodeMTimeSynced.
	var mtimeIn fuse.SetAttrIn
	mtimeIn.Valid = fuse.FATTR_MTIME
	mtimeIn.Mtime = 4242
	var out fuse.AttrOut
	if errno := d.Setattr(ctx, nil, &mtimeIn, &out); errno != 0 || out.Mtime != 4242 {
		t.Fatalf("Setattr(mtime) = (%v, mtime=%d)", errno, out.Mtime)
	}
	_, blobMTime, exists, err := blobs.StatLocalBlob(node.NodeID)
	if err != nil || !exists || blobMTime != 4242_000_000_000 {
		t.Fatalf("StatLocalBlob after Setattr(mtime) = (mtime=%d exists=%v err=%v)", blobMTime, exists, err)
	}
}

func TestMountedFSUnmountStopsRetryOnlyAfterSuccess(t *testing.T) {
	ctx := context.Background()
	st, blobs, state := setupWritableUnitHarness(t, nil, nil, nil)
	an := &atomicUploadNotifier{ch: make(chan struct{}, 4)}
	state.notifier = an
	state.enqueueRetryInterval = 15 * time.Millisecond
	t.Cleanup(state.stop)

	_, _ = seedFailedReleaseEnqueueRetry(t, ctx, st, blobs, state, "unmount-retry.txt")

	flushDone := make(chan struct{})
	close(flushDone)
	var unmountCalls atomic.Int32
	m := &MountedFS{
		mountpoint: t.TempDir(),
		store:      st,
		state:      state,
		flushStop:  make(chan struct{}),
		flushDone:  flushDone,
		unmountFn: func(context.Context, string, *fuse.Server) error {
			if unmountCalls.Add(1) == 1 {
				return errors.New("simulated unmount failure")
			}
			return nil
		},
	}

	if err := m.Unmount(ctx); err == nil {
		t.Fatal("expected first Unmount to fail")
	}
	state.retryMu.Lock()
	stoppedAfterFail := state.retryStopped
	state.retryMu.Unlock()
	if stoppedAfterFail {
		t.Fatal("mountState retry worker stopped despite failed Unmount")
	}

	// Unblock enqueue and verify retry worker stayed active and recovered the pending dirty node.
	if _, err := st.Writer().ExecContext(ctx, `DROP TRIGGER fail_enqueue`); err != nil {
		t.Fatalf("drop trigger: %v", err)
	}
	select {
	case <-an.ch:
	case <-time.After(time.Second):
		t.Fatalf("retry worker did not recover pending dirty node after failed Unmount (notif=%d)", an.count.Load())
	}
	if n, err := st.CountPendingUploads(ctx); err != nil || n != 1 || state.hasPendingRetryNodes() {
		t.Fatalf("post-recovery queue=(%d, %v) pendingRetry=%v, want (1, nil, false)", n, err, state.hasPendingRetryNodes())
	}

	// Second Unmount succeeds and stops the retry worker cleanly.
	if err := m.Unmount(ctx); err != nil {
		t.Fatalf("second Unmount = %v, want nil", err)
	}
	state.retryMu.Lock()
	stoppedAfterOK := state.retryStopped
	state.retryMu.Unlock()
	if !stoppedAfterOK {
		t.Fatal("mountState retry worker not stopped after successful Unmount")
	}
	if err := m.Unmount(ctx); err != nil || unmountCalls.Load() != 2 {
		t.Fatalf("idempotent third Unmount = (%v, calls=%d), want (nil, 2)", err, unmountCalls.Load())
	}
}

func TestFSReview_RootFsyncEFBIGSetattrScheduleAndAbortedHydrationRelease(t *testing.T) {
	ctx := context.Background()
	hyd := &stubWriteHydrator{}
	notif := &stubUploadNotifier{}
	tracker := newStubHandleTracker()
	st, blobs, state := setupWritableUnitHarness(t, hyd, notif, tracker)

	// 1. Fsync on RootNodeID and a subdirectory both return 0 (no EIO from blobPath(RootNodeID)).
	rootNode := newDriveNode(store.RootNodeID, state)
	if errno := rootNode.Fsync(ctx, nil, 0); errno != 0 {
		t.Fatalf("Fsync(RootNodeID) = %v, want 0", errno)
	}
	subDir, err := st.CreateLocalNode(ctx, store.RootNodeID, "sync-dir", true, 100, false)
	if err != nil {
		t.Fatalf("CreateLocalNode(dir): %v", err)
	}
	if errno := newDriveNode(subDir.NodeID, state).Fsync(ctx, nil, 0); errno != 0 {
		t.Fatalf("Fsync(subdir) = %v, want 0", errno)
	}

	// 2. mapWriteErrno preserves EFBIG and Write at math.MaxInt64 offset returns EFBIG.
	if errno := mapWriteErrno(ctx, fmt.Errorf("offset overflow: %w", syscall.EFBIG)); errno != syscall.EFBIG {
		t.Fatalf("mapWriteErrno(EFBIG) = %v, want EFBIG", errno)
	}
	localFile, err := st.CreateLocalNode(ctx, store.RootNodeID, "efbig.bin", false, 100, false)
	if err != nil {
		t.Fatalf("CreateLocalNode(efbig): %v", err)
	}
	if err := blobs.CreateEmptyDirtyBlob(ctx, localFile.NodeID); err != nil {
		t.Fatalf("CreateEmptyDirtyBlob(efbig): %v", err)
	}
	dFile := newDriveNode(localFile.NodeID, state)
	if _, errno := dFile.Write(ctx, nil, []byte("ab"), math.MaxInt64); errno != syscall.EFBIG {
		t.Fatalf("Write at MaxInt64 = %v, want EFBIG", errno)
	}

	// 3. Setattr carrying both FATTR_SIZE and FATTR_MTIME still schedules upload if mtime update fails.
	bothFile := insertCleanWritableDriveFile(t, st, "trunc-and-mtime.txt", "drv-tm", 8, 5_000_000_000)
	if _, err := st.Writer().ExecContext(ctx, `
		CREATE TRIGGER fail_specific_mtime BEFORE UPDATE OF mtime ON nodes
		WHEN NEW.mtime = 987654000000000
		BEGIN
			SELECT RAISE(ABORT, 'simulated mtime failure');
		END;
	`); err != nil {
		t.Fatalf("create trigger: %v", err)
	}
	dBoth := newDriveNode(bothFile.NodeID, state)
	var bothIn fuse.SetAttrIn
	bothIn.Valid = fuse.FATTR_SIZE | fuse.FATTR_MTIME
	bothIn.Size = 0
	bothIn.Mtime = 987654
	var out fuse.AttrOut
	notifBefore := notif.count
	if errno := dBoth.Setattr(ctx, nil, &bothIn, &out); errno == 0 {
		t.Fatal("expected Setattr with triggered mtime fault to return non-zero errno")
	}
	if _, err := st.Writer().ExecContext(ctx, `DROP TRIGGER fail_specific_mtime`); err != nil {
		t.Fatalf("drop trigger: %v", err)
	}
	if notif.count != notifBefore+1 {
		t.Fatalf("notif count after Setattr(size+failing mtime) = %d, want %d", notif.count, notifBefore+1)
	}
	if pending, pErr := st.CountPendingUploads(ctx); pErr != nil || pending < 1 {
		t.Fatalf("CountPendingUploads after Setattr(size+failing mtime) = (%d, %v), want >= 1", pending, pErr)
	}

	// 4. Failed HydrateForWrite always releases WriteHydrationProtector cleanly.
	abortFile := insertCleanWritableDriveFile(t, st, "abort-hyd.txt", "drv-ah", 12, 5_000_000_000)
	hyd.fn = func(context.Context, store.Node) error {
		return errors.New("simulated download error")
	}
	if _, errno := newDriveNode(abortFile.NodeID, state).Write(ctx, nil, []byte("x"), 0); errno != syscall.EIO {
		t.Fatalf("Write after aborted hydration = %v, want EIO", errno)
	}
	if tracker.writeHydrateActive[abortFile.NodeID] != 0 ||
		tracker.writeHydrateBegins[abortFile.NodeID] != 1 ||
		tracker.writeHydrateEnds[abortFile.NodeID] != 1 {
		t.Fatalf("WriteHydrationProtector leaked after aborted hydration: active=%d begins=%d ends=%d",
			tracker.writeHydrateActive[abortFile.NodeID], tracker.writeHydrateBegins[abortFile.NodeID], tracker.writeHydrateEnds[abortFile.NodeID])
	}
}

func TestSetattrChmodChownNoOpOnReadOnlyAndStubAndDirFsync(t *testing.T) {
	ctx := context.Background()
	st, bs, state := setupWritableUnitHarness(t, &stubWriteHydrator{}, &stubUploadNotifier{}, newStubHandleTracker())

	rootID := store.RootNodeID
	roID := "drv-ro-chmod"
	roFile, err := st.UpsertNode(ctx, store.Node{
		ParentID:    &rootID,
		DriveID:     &roID,
		DriveName:   "ro-chmod.txt",
		MimeType:    "text/plain",
		Size:        12,
		MTime:       5_000_000_000,
		CanEdit:     false,
		CanDownload: true,
	})
	if err != nil {
		t.Fatalf("UpsertNode roFile: %v", err)
	}
	stubBytes := []byte(`{"url":"https://docs.google.com/document/d/doc-ch/edit","doc_id":"doc-ch","mime_type":"application/vnd.google-apps.document"}`)
	stubID := "doc-ch"
	stubFile, err := st.UpsertNode(ctx, store.Node{
		ParentID:        &rootID,
		DriveID:         &stubID,
		DriveName:       "DocCh",
		MimeType:        "application/vnd.google-apps.document",
		Size:            int64(len(stubBytes)),
		MTime:           5_000_000_000,
		IsWorkspaceStub: true,
		CanEdit:         true,
		CanDownload:     true,
		WebViewLink:     "https://docs.google.com/document/d/doc-ch/edit",
	})
	if err != nil {
		t.Fatalf("UpsertNode stubFile: %v", err)
	}

	for _, tc := range []struct {
		name string
		node store.Node
	}{
		{name: "can_edit=false", node: roFile},
		{name: "workspace_stub", node: stubFile},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dn := newDriveNode(tc.node.NodeID, state)
			var out fuse.AttrOut

			// Mode-only and UID/GID-only no-ops succeed while keeping read-only mode (0444).
			var modeIn fuse.SetAttrIn
			modeIn.Valid = fuse.FATTR_MODE
			modeIn.Mode = 0o777
			if errno := dn.Setattr(ctx, nil, &modeIn, &out); errno != 0 || out.Mode != fuse.S_IFREG|0o444 {
				t.Fatalf("Setattr(FATTR_MODE) = (%v, mode=%o), want (0, 0100444)", errno, out.Mode)
			}
			var ownIn fuse.SetAttrIn
			ownIn.Valid = fuse.FATTR_UID | fuse.FATTR_GID
			ownIn.Uid = 1000
			ownIn.Gid = 1000
			if errno := dn.Setattr(ctx, nil, &ownIn, &out); errno != 0 {
				t.Fatalf("Setattr(FATTR_UID|FATTR_GID) = %v, want 0", errno)
			}

			// Size and mtime changes (alone or combined with mode) remain EACCES.
			for _, flags := range []uint32{
				fuse.FATTR_SIZE,
				fuse.FATTR_MTIME,
				fuse.FATTR_MTIME_NOW,
				fuse.FATTR_MODE | fuse.FATTR_SIZE,
				fuse.FATTR_MODE | fuse.FATTR_MTIME,
			} {
				var badIn fuse.SetAttrIn
				badIn.Valid = flags
				if errno := dn.Setattr(ctx, nil, &badIn, &out); errno != syscall.EACCES {
					t.Fatalf("Setattr(flags=%#x) = %v, want EACCES", flags, errno)
				}
			}
		})
	}

	// Read-only mount (blobs == nil) still returns EROFS for mode-only Setattr on editable files.
	roMountState, roMountErr := newMountState(MountOptions{Store: st, Reader: state.reader}, state.logger)
	if roMountErr != nil {
		t.Fatalf("roMountState newMountState: %v", roMountErr)
	}
	defer roMountState.stop()
	editableNode := insertCleanWritableDriveFile(t, st, "ed-ro-mnt.txt", "drv-erm", 4, 1_000_000_000)
	var roOut fuse.AttrOut
	var roModeIn fuse.SetAttrIn
	roModeIn.Valid = fuse.FATTR_MODE
	roModeIn.Mode = 0o600
	if errno := newDriveNode(editableNode.NodeID, roMountState).Setattr(ctx, nil, &roModeIn, &roOut); errno != syscall.EROFS {
		t.Fatalf("read-only mount Setattr(FATTR_MODE) = %v, want EROFS", errno)
	}

	// Directory Fsync runs SyncLocalBlob WAL checkpoint barrier.
	dirNode, err := st.CreateLocalNode(ctx, store.RootNodeID, "fsync-dir", true, 1000, true)
	if err != nil {
		t.Fatalf("CreateLocalNode(dir): %v", err)
	}
	bs.SetCheckpointWALErrForTest(func() error { return errors.New("dir wal cp fail") })
	if errno := newDriveNode(dirNode.NodeID, state).Fsync(ctx, nil, 0); errno != syscall.EIO {
		t.Fatalf("dir Fsync during WAL checkpoint fault = %v, want EIO", errno)
	}
	bs.SetCheckpointWALErrForTest(nil)
	if errno := newDriveNode(dirNode.NodeID, state).Fsync(ctx, nil, 0); errno != 0 {
		t.Fatalf("dir Fsync after clearing WAL fault = %v, want 0", errno)
	}

	// fillNodeAttr overlays Unix epoch 0 blob mtime over non-zero SQLite mtime.
	ezNode, err := st.CreateLocalNode(ctx, store.RootNodeID, "epoch-zero-attr.txt", false, 5_000_000_000, true)
	if err != nil {
		t.Fatalf("CreateLocalNode(epoch0): %v", err)
	}
	if err := bs.CreateEmptyDirtyBlob(ctx, ezNode.NodeID); err != nil {
		t.Fatalf("CreateEmptyDirtyBlob: %v", err)
	}
	if err := bs.SetLocalBlobMTime(ctx, ezNode.NodeID, 0); err != nil {
		t.Fatalf("SetLocalBlobMTime(0): %v", err)
	}
	if _, err := st.Writer().ExecContext(ctx, `UPDATE nodes SET mtime = 9000000000 WHERE node_id = ?`, ezNode.NodeID); err != nil {
		t.Fatalf("skew SQLite mtime: %v", err)
	}
	freshEZ, err := st.GetNode(ctx, ezNode.NodeID)
	if err != nil {
		t.Fatalf("GetNode(ezNode): %v", err)
	}
	var ezAttr fuse.Attr
	if errno := newDriveNode(ezNode.NodeID, state).fillNodeAttr(freshEZ, &ezAttr); errno != 0 {
		t.Fatalf("fillNodeAttr: %v", errno)
	}
	if ezAttr.Mtime != 0 || ezAttr.Mtimensec != 0 {
		t.Fatalf("fillNodeAttr epoch-0 blob mtime = (%d.%09d), want 0.0", ezAttr.Mtime, ezAttr.Mtimensec)
	}
}
