package fs

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

const (
	procMountinfoPath = "/proc/self/mountinfo"
	omaGDriveFSType   = "fuse.omagdrive"
)

var fusermount3Candidates = []string{
	"/usr/bin/fusermount3",
	"/usr/local/bin/fusermount3",
	"/bin/fusermount3",
}

// MountEntry represents a parsed line from Linux /proc/self/mountinfo.
type MountEntry struct {
	MountID      string
	ParentID     string
	MajorMinor   string
	Root         string
	MountPoint   string
	MountOptions string
	FSType       string
	MountSource  string
	SuperOptions string
}

type unmountDeps struct {
	isOmaGDriveMount func(mountpoint string) (bool, error)
	findFusermount3  func() (string, error)
	runCmd           func(ctx context.Context, bin string, args ...string) error
}

func defaultUnmountDeps() unmountDeps {
	return unmountDeps{
		isOmaGDriveMount: IsOmaGDriveMount,
		findFusermount3:  FindFusermount3,
		runCmd: func(ctx context.Context, bin string, args ...string) error {
			// #nosec G204 -- INV-SEC-04: bin is resolved from fixed absolute fusermount3 paths and mountpoint was verified as fuse.omagdrive.
			out, err := exec.CommandContext(ctx, bin, args...).CombinedOutput()
			if err != nil {
				msg := strings.TrimSpace(string(out))
				if msg != "" {
					return fmt.Errorf("%w: %s", err, msg)
				}
				return err
			}
			return nil
		},
	}
}

func unescapeMountinfoField(s string) string {
	if !strings.ContainsRune(s, '\\') {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+3 < len(s) && isOctalDigit(s[i+1]) && isOctalDigit(s[i+2]) && isOctalDigit(s[i+3]) {
			v := ((s[i+1] - '0') << 6) | ((s[i+2] - '0') << 3) | (s[i+3] - '0')
			b.WriteByte(v)
			i += 3
			continue
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

func isOctalDigit(c byte) bool {
	return c >= '0' && c <= '7'
}

func trimASCIIWhitespace(s string) string {
	return strings.Trim(s, " \t\r\n")
}

func splitASCIIFields(s string) []string {
	return strings.FieldsFunc(s, func(r rune) bool {
		return r == ' ' || r == '\t'
	})
}

// ParseMountinfo parses Linux /proc/self/mountinfo lines in file order.
func ParseMountinfo(r io.Reader) ([]MountEntry, error) {
	if r == nil {
		return nil, errors.New("parse mountinfo: reader must not be nil")
	}
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 64*1024), 1024*1024)

	var entries []MountEntry
	for scanner.Scan() {
		line := trimASCIIWhitespace(scanner.Text())
		if line == "" {
			continue
		}
		fields := splitASCIIFields(line)
		sepIdx := -1
		for i := 6; i < len(fields); i++ {
			if fields[i] == "-" {
				sepIdx = i
				break
			}
		}
		if sepIdx < 6 || sepIdx+2 >= len(fields) {
			return nil, fmt.Errorf("malformed mountinfo line: %q", line)
		}
		var superOpts string
		if sepIdx+3 < len(fields) {
			superOpts = fields[sepIdx+3]
		}
		entries = append(entries, MountEntry{
			MountID:      fields[0],
			ParentID:     fields[1],
			MajorMinor:   fields[2],
			Root:         unescapeMountinfoField(fields[3]),
			MountPoint:   unescapeMountinfoField(fields[4]),
			MountOptions: fields[5],
			FSType:       unescapeMountinfoField(fields[sepIdx+1]),
			MountSource:  unescapeMountinfoField(fields[sepIdx+2]),
			SuperOptions: superOpts,
		})
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("scan mountinfo: %w", err)
	}
	return entries, nil
}

// FindMount returns the topmost (last) mountinfo entry matching mountpoint.
func FindMount(mountpoint string) (MountEntry, bool, error) {
	f, err := os.Open(procMountinfoPath)
	if err != nil {
		return MountEntry{}, false, fmt.Errorf("open %s: %w", procMountinfoPath, err)
	}
	defer func() { _ = f.Close() }()

	return findMountIn(f, mountpoint)
}

func findMountIn(r io.Reader, mountpoint string) (MountEntry, bool, error) {
	trimmed := strings.TrimSpace(mountpoint)
	if trimmed == "" {
		return MountEntry{}, false, errors.New("mountpoint must not be empty")
	}
	absPath, err := filepath.Abs(trimmed)
	if err != nil {
		return MountEntry{}, false, fmt.Errorf("resolve mountpoint %q: %w", mountpoint, err)
	}
	cleanTarget := filepath.Clean(absPath)
	targets := mountpointCandidates(cleanTarget)

	entries, err := ParseMountinfo(r)
	if err != nil {
		return MountEntry{}, false, err
	}

	var matched MountEntry
	found := false
	for _, entry := range entries {
		entryClean := filepath.Clean(entry.MountPoint)
		for _, cand := range targets {
			if entryClean == cand {
				matched = entry
				found = true
				break
			}
		}
	}
	return matched, found, nil
}

func mountpointCandidates(cleanAbs string) []string {
	cands := []string{cleanAbs}
	if resolved, err := filepath.EvalSymlinks(cleanAbs); err == nil {
		resClean := filepath.Clean(resolved)
		if resClean != cleanAbs {
			cands = append(cands, resClean)
		}
		return cands
	}
	// If cleanAbs fails EvalSymlinks (e.g. ENOTCONN on a broken FUSE mount),
	// resolve its parent directory so symlinked parents like /tmp still match.
	parentDir := filepath.Dir(cleanAbs)
	if resParent, err := filepath.EvalSymlinks(parentDir); err == nil {
		joined := filepath.Clean(filepath.Join(resParent, filepath.Base(cleanAbs)))
		if joined != cleanAbs {
			cands = append(cands, joined)
		}
	}
	return cands
}

// IsOmaGDriveMount reports whether the topmost mount at mountpoint has
// filesystem type fuse.omagdrive in /proc/self/mountinfo (INV-SEC-04).
func IsOmaGDriveMount(mountpoint string) (bool, error) {
	entry, found, err := FindMount(mountpoint)
	if err != nil {
		return false, err
	}
	return found && entry.FSType == omaGDriveFSType, nil
}

// FindFusermount3 locates fusermount3 exclusively from fixed standard system
// directories without searching PATH (INV-SEC-04).
func FindFusermount3() (string, error) {
	return findFusermount3In(fusermount3Candidates)
}

func isRegularExecutable(path string) bool {
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() {
		return false
	}
	perm := info.Mode().Perm()
	return perm&0o111 != 0 && perm&0o002 == 0
}

func findFusermount3In(candidates []string) (string, error) {
	for _, p := range candidates {
		if filepath.IsAbs(p) && isRegularExecutable(p) {
			return p, nil
		}
	}
	return "", errors.New("fusermount3 binary not found in standard system directories")
}

// UnmountStale lazily detaches mountpoint via fusermount3 -u -z ONLY when
// /proc/self/mountinfo shows its topmost mount has filesystem type fuse.omagdrive
// (INV-SEC-04). Non-OmaGDrive mounts and plain directories are never touched.
func UnmountStale(ctx context.Context, mountpoint string) (bool, error) {
	return unmountStaleWith(ctx, mountpoint, defaultUnmountDeps())
}

func unmountStaleWith(ctx context.Context, mountpoint string, deps unmountDeps) (bool, error) {
	if ctx == nil {
		return false, errors.New("unmount stale: context must not be nil")
	}
	trimmed := strings.TrimSpace(mountpoint)
	if trimmed == "" {
		return false, errors.New("unmount stale: mountpoint must not be empty")
	}
	cleanPath, err := filepath.Abs(trimmed)
	if err != nil {
		return false, fmt.Errorf("resolve mountpoint %q: %w", mountpoint, err)
	}
	if info, err := os.Lstat(cleanPath); err == nil && info.Mode()&os.ModeSymlink != 0 {
		return false, fmt.Errorf("refusing symlink mountpoint %s", cleanPath)
	}

	isOurs, err := deps.isOmaGDriveMount(cleanPath)
	if err != nil {
		return false, err
	}
	if !isOurs {
		return false, nil
	}

	bin, err := deps.findFusermount3()
	if err != nil {
		return false, err
	}

	runErr := deps.runCmd(ctx, bin, "-u", "-z", "--", cleanPath)
	for attempt := 0; attempt < 20; attempt++ {
		stillOurs, checkErr := deps.isOmaGDriveMount(cleanPath)
		if checkErr == nil && !stillOurs {
			return true, nil
		}
		if runErr != nil {
			break
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}

	if runErr != nil {
		return false, fmt.Errorf("fusermount3 -u -z %q: %w", cleanPath, runErr)
	}
	return false, fmt.Errorf("mountpoint %q still present in mountinfo after lazy unmount", cleanPath)
}
