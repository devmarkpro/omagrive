package fs

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"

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
	state := newMountState(MountOptions{
		Store:          st,
		Blobs:          blobs,
		Hydrator:       hyd,
		UploadNotifier: notif,
		UploadDebounce: -1,
	}, nil)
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
	roNode := newDriveNode(cleanNode.NodeID, newMountState(MountOptions{Store: st}, nil))
	if _, _, roErrno := roNode.Open(ctx, syscall.O_WRONLY); roErrno != syscall.EROFS {
		t.Fatalf("RO Open(O_WRONLY) = %v, want EROFS", roErrno)
	}
}
