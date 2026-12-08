//go:build fuse && drive

package main

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/devmarkpro/omagrive/daemon/internal/config"
	omafs "github.com/devmarkpro/omagrive/daemon/internal/fs"
	"github.com/devmarkpro/omagrive/daemon/internal/store"
)

func canonicalPathForCompare(p string) string {
	absPath, err := filepath.Abs(p)
	if err != nil {
		return filepath.Clean(p)
	}
	if resolved, err := filepath.EvalSymlinks(absPath); err == nil {
		return filepath.Clean(resolved)
	}
	if parentResolved, err := filepath.EvalSymlinks(filepath.Dir(absPath)); err == nil {
		return filepath.Clean(filepath.Join(parentResolved, filepath.Base(absPath)))
	}
	return filepath.Clean(absPath)
}

func validateIsolatedTestStateDir(t *testing.T, testStateDir string, extraForbidden ...string) string {
	t.Helper()
	info, err := os.Lstat(testStateDir)
	if err != nil {
		t.Fatalf("stat OMAGDRIVE_TEST_STATE_DIR %q: %v", testStateDir, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		t.Fatalf("OMAGDRIVE_TEST_STATE_DIR must not be a symlink: %q", testStateDir)
	}
	if !info.IsDir() {
		t.Fatalf("OMAGDRIVE_TEST_STATE_DIR must be a directory: %q", testStateDir)
	}
	absTestState, err := filepath.Abs(testStateDir)
	if err != nil {
		t.Fatalf("Abs(OMAGDRIVE_TEST_STATE_DIR): %v", err)
	}
	canonTestState, err := filepath.EvalSymlinks(absTestState)
	if err != nil {
		t.Fatalf("EvalSymlinks(OMAGDRIVE_TEST_STATE_DIR): %v", err)
	}

	homeDir, err := os.UserHomeDir()
	if err != nil {
		t.Fatalf("UserHomeDir: %v", err)
	}
	forbidden := append([]string{filepath.Join(homeDir, ".local", "state", "omagdrive")}, extraForbidden...)
	if xdgState := strings.TrimSpace(os.Getenv("XDG_STATE_HOME")); xdgState != "" {
		forbidden = append(forbidden, filepath.Join(xdgState, "omagdrive"))
	}
	for _, realRaw := range forbidden {
		if strings.TrimSpace(realRaw) != "" && canonTestState == canonicalPathForCompare(realRaw) {
			t.Fatalf("OMAGDRIVE_TEST_STATE_DIR must not point at real state directory %q", realRaw)
		}
	}
	return canonTestState
}

func TestDriveReadOnlySmoke(t *testing.T) {
	rootFolderID := strings.TrimSpace(os.Getenv("OMAGDRIVE_TEST_ROOT_FOLDER_ID"))
	testStateDir := strings.TrimSpace(os.Getenv("OMAGDRIVE_TEST_STATE_DIR"))
	if rootFolderID == "" || testStateDir == "" {
		t.Skip("set OMAGDRIVE_TEST_ROOT_FOLDER_ID and isolated OMAGDRIVE_TEST_STATE_DIR to run real-Drive smoke test")
	}

	baselinePaths, err := config.ResolvePaths()
	if err != nil {
		t.Fatalf("ResolvePaths baseline: %v", err)
	}
	canonTestState := validateIsolatedTestStateDir(t, testStateDir, baselinePaths.StateDir)
	if _, err := os.Stat("/dev/fuse"); err != nil {
		t.Fatalf("/dev/fuse required for drive smoke test: %v", err)
	}
	if _, err := omafs.FindFusermount3(); err != nil {
		t.Fatalf("fusermount3 required for drive smoke test: %v", err)
	}

	base := t.TempDir()
	t.Setenv("OMAGDRIVE_STATE_DIR", canonTestState)
	t.Setenv("OMAGDRIVE_CONFIG_DIR", filepath.Join(base, "config"))
	t.Setenv("OMAGDRIVE_DATA_DIR", filepath.Join(base, "data"))
	t.Setenv("OMAGDRIVE_RUNTIME_DIR", filepath.Join(base, "runtime"))
	t.Setenv("OMAGDRIVE_MOUNT", filepath.Join(base, "mount"))

	paths, err := config.ResolvePaths()
	if err != nil {
		t.Fatalf("ResolvePaths: %v", err)
	}
	mgr := config.NewManager(paths)
	tok, err := mgr.LoadToken()
	if err != nil || strings.TrimSpace(tok.AccountID) == "" {
		t.Fatalf("isolated OMAGDRIVE_TEST_STATE_DIR missing valid token.json with account_id: err=%v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 110*time.Second)
	defer cancel()

	h, mountedCh, crawlCh := startTestDaemon(t, ctx, cancel, paths.MountDir, &daemonHooks{})

	select {
	case <-mountedCh:
	case <-h.done:
		t.Fatalf("daemon exited early (%d): %s", h.code, h.stderr.String())
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for FUSE mount")
	}

	select {
	case out := <-crawlCh:
		if out.err != nil {
			t.Fatalf("InitialCrawl failed: %v", out.err)
		}
		t.Logf("InitialCrawl inserted %d items (discarded %d)", out.res.Inserted, out.res.DiscardedOrphans)
	case <-time.After(90 * time.Second):
		t.Fatal("timed out waiting for InitialCrawl")
	}

	targetDir, err := resolveMountFolderPath(ctx, paths, tok.AccountID, rootFolderID)
	if err != nil {
		t.Fatalf("resolveMountFolderPath(%q): %v", rootFolderID, err)
	}

	entries, err := os.ReadDir(targetDir)
	if err != nil {
		t.Fatalf("ReadDir(%q): %v", targetDir, err)
	}
	t.Logf("Listed %d entries under %q", len(entries), targetDir)

	var readRegular, readStub bool
	for _, de := range entries {
		if de.IsDir() {
			continue
		}
		fullPath := filepath.Join(targetDir, de.Name())
		switch filepath.Ext(de.Name()) {
		case ".gdoc", ".gsheet", ".gslides", ".glink":
			if !readStub {
				data, rErr := os.ReadFile(fullPath)
				if rErr != nil || len(data) == 0 {
					t.Fatalf("ReadFile stub %s: (%d bytes, %v)", de.Name(), len(data), rErr)
				}
				readStub = true
			}
		default:
			if !readRegular {
				fh, oErr := os.Open(fullPath)
				if oErr != nil {
					t.Fatalf("Open %s: %v", de.Name(), oErr)
				}
				var buf [4096]byte
				_, rErr := fh.Read(buf[:])
				_ = fh.Close()
				if rErr != nil && !errors.Is(rErr, io.EOF) {
					t.Fatalf("Read %s: %v", de.Name(), rErr)
				}
				readRegular = true
			}
		}
		if readRegular && readStub {
			break
		}
	}

	h.waitCleanExit(t, cancel, paths.MountDir)
	if mounted, mErr := omafs.IsOmaGDriveMount(paths.MountDir); mErr != nil || mounted {
		t.Fatalf("mount remained active after smoke test: (%v, %v)", mounted, mErr)
	}
}

func resolveMountFolderPath(ctx context.Context, paths config.Paths, accountID, driveFolderID string) (string, error) {
	if driveFolderID == "root" {
		return paths.MountDir, nil
	}
	dbPath, err := paths.IndexDBPath(accountID)
	if err != nil {
		return "", err
	}
	st, err := store.Open(dbPath)
	if err != nil {
		return "", err
	}
	defer func() { _ = st.Close() }()

	node, err := st.GetByDriveID(ctx, driveFolderID)
	if err != nil {
		return "", err
	}
	var segments []string
	cur := node
	for cur.NodeID != store.RootNodeID {
		segments = append(segments, cur.LocalName)
		if cur.ParentID == nil {
			break
		}
		cur, err = st.GetNode(ctx, *cur.ParentID)
		if err != nil {
			return "", err
		}
	}
	for i, j := 0, len(segments)-1; i < j; i, j = i+1, j-1 {
		segments[i], segments[j] = segments[j], segments[i]
	}
	parts := append([]string{paths.MountDir}, segments...)
	return filepath.Join(parts...), nil
}
