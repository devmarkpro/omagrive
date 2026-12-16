package fs

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"syscall"
	"time"

	gofusefs "github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"

	"github.com/devmarkpro/omagrive/daemon/internal/store"
)

const (
	trashInoBase         uint64 = 1 << 62
	trashRootIno                = trashInoBase + 1
	trashFilesIno               = trashInoBase + 2
	trashInfoIno                = trashInoBase + 3
	trashDynamicInoStart        = trashInoBase + 0x10000
)

type trashFileEntry struct {
	Name      string `json:"name"`
	NodeID    int64  `json:"node_id"`
	Ino       uint64 `json:"ino"`
	IsDir     bool   `json:"is_dir"`
	MTimeNano int64  `json:"mtime_nano"`
}

type trashIndexFile struct {
	Entries []trashFileEntry `json:"entries"`
}

type trashManager struct {
	baseDir   string
	infoDir   string
	indexPath string
	uid       uint32
	gid       uint32
	name      string
	now       func() time.Time
	logger    *slog.Logger

	mu            sync.Mutex
	nextIno       uint64
	filesByName   map[string]trashFileEntry
	filesByNodeID map[int64]trashFileEntry
	infoInoByName map[string]uint64
	infoNameByIno map[uint64]string
}

func newTrashManager(baseDir string, now func() time.Time, logger *slog.Logger) (*trashManager, error) {
	cleanBase := filepath.Clean(baseDir)
	if cleanBase == "." || cleanBase == "" || cleanBase == string(filepath.Separator) {
		return nil, fmt.Errorf("trash dir %q must be a dedicated non-root directory", baseDir)
	}
	if err := ensurePrivateTrashDir(cleanBase); err != nil {
		return nil, err
	}
	infoDir := filepath.Join(cleanBase, "info")
	if err := ensurePrivateTrashDir(infoDir); err != nil {
		return nil, err
	}
	if now == nil {
		now = time.Now
	}
	uid, gid := currentUIDGID()
	m := &trashManager{
		baseDir:       cleanBase,
		infoDir:       infoDir,
		indexPath:     filepath.Join(cleanBase, "files-index.json"),
		uid:           uid,
		gid:           gid,
		name:          fmt.Sprintf(".Trash-%d", uid),
		now:           now,
		logger:        logger,
		nextIno:       trashDynamicInoStart,
		filesByName:   make(map[string]trashFileEntry),
		filesByNodeID: make(map[int64]trashFileEntry),
		infoInoByName: make(map[string]uint64),
		infoNameByIno: make(map[uint64]string),
	}
	if err := m.loadIndexLocked(); err != nil {
		return nil, err
	}
	if err := m.scanInfoDirLocked(); err != nil {
		return nil, err
	}
	return m, nil
}

func ensurePrivateTrashDir(dir string) error {
	info, err := os.Lstat(dir)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("lstat trash dir %s: %w", dir, err)
		}
		if mkErr := os.MkdirAll(dir, 0o700); mkErr != nil {
			return fmt.Errorf("mkdir trash dir %s: %w", dir, mkErr)
		}
		info, err = os.Lstat(dir)
		if err != nil {
			return fmt.Errorf("lstat created trash dir %s: %w", dir, err)
		}
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: %s", store.ErrBlobSymlink, dir)
	}
	if !info.IsDir() {
		return fmt.Errorf("trash path %s is not a directory", dir)
	}
	if st, ok := info.Sys().(*syscall.Stat_t); ok {
		euid := os.Geteuid()
		if int64(st.Uid) != int64(euid) {
			return fmt.Errorf("trash dir %s owned by uid %d, expected %d", dir, st.Uid, euid)
		}
	}
	if info.Mode().Perm() != 0o700 {
		// #nosec G302 -- FreeDesktop .Trash-$UID requires strict 0700 directory permissions.
		if chErr := os.Chmod(dir, 0o700); chErr != nil {
			return fmt.Errorf("chmod trash dir %s: %w", dir, chErr)
		}
	}
	return nil
}

func (m *trashManager) loadIndexLocked() error {
	// #nosec G304 -- m.indexPath is derived solely from validated private m.baseDir.
	raw, err := os.ReadFile(m.indexPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read trash index %s: %w", m.indexPath, err)
	}
	var idx trashIndexFile
	if len(raw) > 0 {
		if uErr := json.Unmarshal(raw, &idx); uErr != nil {
			return fmt.Errorf("decode trash index %s: %w", m.indexPath, uErr)
		}
	}
	for _, entry := range idx.Entries {
		if !store.IsValidPOSIXName(entry.Name) {
			continue
		}
		if entry.Ino == 0 {
			entry.Ino = m.allocInoLocked()
		} else if entry.Ino >= m.nextIno {
			m.nextIno = entry.Ino + 1
		}
		m.filesByName[entry.Name] = entry
		if entry.NodeID > 0 {
			m.filesByNodeID[entry.NodeID] = entry
		}
	}
	return nil
}

func (m *trashManager) scanInfoDirLocked() error {
	entries, err := os.ReadDir(m.infoDir)
	if err != nil {
		return fmt.Errorf("read trash info dir %s: %w", m.infoDir, err)
	}
	for _, de := range entries {
		name := de.Name()
		if !store.IsValidPOSIXName(name) || de.IsDir() || de.Type()&os.ModeSymlink != 0 {
			continue
		}
		m.ensureInfoInoLocked(name)
	}
	return nil
}

func (m *trashManager) allocInoLocked() uint64 {
	ino := m.nextIno
	m.nextIno++
	return ino
}

func (m *trashManager) ensureInfoInoLocked(name string) uint64 {
	if ino, ok := m.infoInoByName[name]; ok {
		return ino
	}
	ino := m.allocInoLocked()
	m.infoInoByName[name] = ino
	m.infoNameByIno[ino] = name
	return ino
}

func (m *trashManager) persistIndexLocked() error {
	entries := make([]trashFileEntry, 0, len(m.filesByName))
	for _, entry := range m.filesByName {
		entries = append(entries, entry)
	}
	slices.SortFunc(entries, func(a, b trashFileEntry) int {
		return cmp.Compare(a.Name, b.Name)
	})
	raw, err := json.Marshal(trashIndexFile{Entries: entries})
	if err != nil {
		return fmt.Errorf("marshal trash index: %w", err)
	}
	tmpFile, err := os.CreateTemp(m.baseDir, ".files-index-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp trash index: %w", err)
	}
	tmpPath := tmpFile.Name()
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()
	if chErr := tmpFile.Chmod(0o600); chErr != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("chmod temp trash index: %w", chErr)
	}
	if _, wErr := tmpFile.Write(raw); wErr != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("write temp trash index: %w", wErr)
	}
	if sErr := tmpFile.Sync(); sErr != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("sync temp trash index: %w", sErr)
	}
	if cErr := tmpFile.Close(); cErr != nil {
		return fmt.Errorf("close temp trash index: %w", cErr)
	}
	if rErr := os.Rename(tmpPath, m.indexPath); rErr != nil {
		return fmt.Errorf("replace trash index: %w", rErr)
	}
	cleanupTmp = false
	return nil
}

func (m *trashManager) dirName() string {
	if m == nil {
		return ""
	}
	return m.name
}

func (m *trashManager) addFileEntry(name string, nodeID int64, isDir bool, mtimeNano int64) (trashFileEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if prev, ok := m.filesByName[name]; ok && prev.NodeID > 0 {
		delete(m.filesByNodeID, prev.NodeID)
	}
	var ino uint64
	if nodeID > 0 {
		ino = uint64(nodeID)
	} else {
		ino = m.allocInoLocked()
	}
	entry := trashFileEntry{
		Name:      name,
		NodeID:    nodeID,
		Ino:       ino,
		IsDir:     isDir,
		MTimeNano: mtimeNano,
	}
	m.filesByName[name] = entry
	if nodeID > 0 {
		m.filesByNodeID[nodeID] = entry
	}
	if err := m.persistIndexLocked(); err != nil {
		return entry, err
	}
	return entry, nil
}

func (m *trashManager) hasFileEntry(name string) bool {
	if m == nil {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.filesByName[name]
	return ok
}

func (m *trashManager) lookupFileEntry(name string) (trashFileEntry, bool) {
	if m == nil {
		return trashFileEntry{}, false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	entry, ok := m.filesByName[name]
	return entry, ok
}

func (m *trashManager) lookupByNodeID(nodeID int64) (trashFileEntry, bool) {
	if m == nil || nodeID <= 0 {
		return trashFileEntry{}, false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	entry, ok := m.filesByNodeID[nodeID]
	return entry, ok
}

func (m *trashManager) listFileEntries() []trashFileEntry {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	out := make([]trashFileEntry, 0, len(m.filesByName))
	for _, entry := range m.filesByName {
		out = append(out, entry)
	}
	m.mu.Unlock()
	slices.SortFunc(out, func(a, b trashFileEntry) int {
		return cmp.Compare(a.Name, b.Name)
	})
	return out
}

func (m *trashManager) removeFileEntry(name string, expectDir bool) syscall.Errno {
	if m == nil {
		return syscall.ENOENT
	}
	if errno := validateFSPOSIXName(name); errno != 0 {
		return errno
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	entry, ok := m.filesByName[name]
	if !ok {
		return syscall.ENOENT
	}
	if expectDir && !entry.IsDir {
		return syscall.ENOTDIR
	}
	if !expectDir && entry.IsDir {
		return syscall.EISDIR
	}
	delete(m.filesByName, name)
	if entry.NodeID > 0 {
		delete(m.filesByNodeID, entry.NodeID)
	}
	if err := m.persistIndexLocked(); err != nil {
		// Roll back in-memory removal if durable index update failed.
		m.filesByName[name] = entry
		if entry.NodeID > 0 {
			m.filesByNodeID[entry.NodeID] = entry
		}
		if m.logger != nil {
			m.logger.Warn("persist trash index after local remove failed", "name", name, "error", err)
		}
		return syscall.EIO
	}
	return 0
}

func (m *trashManager) infoPath(name string) (string, syscall.Errno) {
	if errno := validateFSPOSIXName(name); errno != 0 {
		return "", errno
	}
	return filepath.Join(m.infoDir, name), 0
}

func (m *trashManager) infoName(ino uint64) (string, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	name, ok := m.infoNameByIno[ino]
	return name, ok
}

func (m *trashManager) fillVirtualEntryAttr(entry trashFileEntry, out *fuse.Attr) {
	out.Uid = m.uid
	out.Gid = m.gid
	out.Ino = entry.Ino
	out.Blksize = 4096
	out.Size = 0
	out.Blocks = 0
	if entry.IsDir {
		out.Mode = fuse.S_IFDIR | 0o700
		out.Nlink = 2
	} else {
		out.Mode = fuse.S_IFREG | 0o600
		out.Nlink = 1
	}
	sec, nsec := splitUnixNano(entry.MTimeNano)
	out.Mtime = sec
	out.Mtimensec = nsec
	out.Ctime = sec
	out.Ctimensec = nsec
	out.Atime = sec
	out.Atimensec = nsec
}

func (m *trashManager) fillDirAttr(ino uint64, out *fuse.Attr) {
	out.Uid = m.uid
	out.Gid = m.gid
	out.Ino = ino
	out.Mode = fuse.S_IFDIR | 0o700
	out.Nlink = 2
	out.Blksize = 4096
	out.Size = 0
	out.Blocks = 0
	sec, nsec := splitUnixNano(m.now().UnixNano())
	out.Mtime = sec
	out.Mtimensec = nsec
	out.Ctime = sec
	out.Ctimensec = nsec
	out.Atime = sec
	out.Atimensec = nsec
}

func (m *trashManager) fillInfoStatAttr(info os.FileInfo, ino uint64, out *fuse.Attr) {
	out.Uid = m.uid
	out.Gid = m.gid
	out.Ino = ino
	out.Mode = fuse.S_IFREG | 0o600
	out.Nlink = 1
	out.Blksize = 4096
	sz := info.Size()
	if sz > 0 {
		out.Size = uint64(sz)
		out.Blocks = (out.Size + 511) / 512
	} else {
		out.Size = 0
		out.Blocks = 0
	}
	sec, nsec := splitUnixNano(info.ModTime().UnixNano())
	out.Mtime = sec
	out.Mtimensec = nsec
	out.Ctime = sec
	out.Ctimensec = nsec
	out.Atime = sec
	out.Atimensec = nsec
}

type trashUnsupportedOps struct {
	gofusefs.Inode
}

func (*trashUnsupportedOps) Getxattr(_ context.Context, _ string, _ []byte) (uint32, syscall.Errno) {
	return 0, syscall.ENOTSUP
}

func (*trashUnsupportedOps) Setxattr(_ context.Context, _ string, _ []byte, _ uint32) syscall.Errno {
	return syscall.ENOTSUP
}

func (*trashUnsupportedOps) Listxattr(_ context.Context, _ []byte) (uint32, syscall.Errno) {
	return 0, syscall.ENOTSUP
}

func (*trashUnsupportedOps) Removexattr(_ context.Context, _ string) syscall.Errno {
	return syscall.ENOTSUP
}

func (*trashUnsupportedOps) Symlink(_ context.Context, _, _ string, _ *fuse.EntryOut) (*gofusefs.Inode, syscall.Errno) {
	return nil, syscall.EPERM
}

func (*trashUnsupportedOps) Link(_ context.Context, _ gofusefs.InodeEmbedder, _ string, _ *fuse.EntryOut) (*gofusefs.Inode, syscall.Errno) {
	return nil, syscall.EPERM
}

func (*trashUnsupportedOps) Mknod(_ context.Context, _ string, _ uint32, _ uint32, _ *fuse.EntryOut) (*gofusefs.Inode, syscall.Errno) {
	return nil, syscall.EPERM
}

type trashVirtualFileHandle struct{}

var (
	_ gofusefs.FileReader   = trashVirtualFileHandle{}
	_ gofusefs.FileReleaser = trashVirtualFileHandle{}
	_ gofusefs.FileFlusher  = trashVirtualFileHandle{}
	_ gofusefs.FileFsyncer  = trashVirtualFileHandle{}
)

func (trashVirtualFileHandle) Read(_ context.Context, _ []byte, _ int64) (fuse.ReadResult, syscall.Errno) {
	return fuse.ReadResultData(nil), 0
}

func (trashVirtualFileHandle) Flush(_ context.Context) syscall.Errno {
	return 0
}

func (trashVirtualFileHandle) Fsync(_ context.Context, _ uint32) syscall.Errno {
	return 0
}

func (trashVirtualFileHandle) Release(_ context.Context) syscall.Errno {
	return 0
}

type trashRootDirNode struct {
	trashUnsupportedOps
	trash *trashManager
}

var (
	_ gofusefs.NodeGetattrer     = (*trashRootDirNode)(nil)
	_ gofusefs.NodeSetattrer     = (*trashRootDirNode)(nil)
	_ gofusefs.NodeOpendirer     = (*trashRootDirNode)(nil)
	_ gofusefs.NodeReaddirer     = (*trashRootDirNode)(nil)
	_ gofusefs.NodeLookuper      = (*trashRootDirNode)(nil)
	_ gofusefs.NodeCreater       = (*trashRootDirNode)(nil)
	_ gofusefs.NodeMkdirer       = (*trashRootDirNode)(nil)
	_ gofusefs.NodeUnlinker      = (*trashRootDirNode)(nil)
	_ gofusefs.NodeRmdirer       = (*trashRootDirNode)(nil)
	_ gofusefs.NodeRenamer       = (*trashRootDirNode)(nil)
	_ gofusefs.NodeGetxattrer    = (*trashRootDirNode)(nil)
	_ gofusefs.NodeSetxattrer    = (*trashRootDirNode)(nil)
	_ gofusefs.NodeListxattrer   = (*trashRootDirNode)(nil)
	_ gofusefs.NodeRemovexattrer = (*trashRootDirNode)(nil)
	_ gofusefs.NodeSymlinker     = (*trashRootDirNode)(nil)
	_ gofusefs.NodeLinker        = (*trashRootDirNode)(nil)
	_ gofusefs.NodeMknoder       = (*trashRootDirNode)(nil)
)

func (n *trashRootDirNode) Getattr(ctx context.Context, _ gofusefs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	if ctx == nil || n.trash == nil {
		return syscall.EINVAL
	}
	n.trash.fillDirAttr(trashRootIno, &out.Attr)
	return 0
}

func (n *trashRootDirNode) Setattr(ctx context.Context, _ gofusefs.FileHandle, _ *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	if ctx == nil || n.trash == nil {
		return syscall.EINVAL
	}
	n.trash.fillDirAttr(trashRootIno, &out.Attr)
	out.SetTimeout(time.Second)
	return 0
}

func (n *trashRootDirNode) Opendir(ctx context.Context) syscall.Errno {
	if ctx == nil || n.trash == nil {
		return syscall.EINVAL
	}
	return 0
}

func (n *trashRootDirNode) Readdir(ctx context.Context) (gofusefs.DirStream, syscall.Errno) {
	if ctx == nil || n.trash == nil {
		return nil, syscall.EINVAL
	}
	return gofusefs.NewListDirStream([]fuse.DirEntry{
		{Name: "files", Ino: trashFilesIno, Mode: fuse.S_IFDIR},
		{Name: "info", Ino: trashInfoIno, Mode: fuse.S_IFDIR},
	}), 0
}

func (n *trashRootDirNode) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*gofusefs.Inode, syscall.Errno) {
	if ctx == nil || n.trash == nil {
		return nil, syscall.EINVAL
	}
	switch name {
	case "files":
		n.trash.fillDirAttr(trashFilesIno, &out.Attr)
		out.SetEntryTimeout(time.Second)
		out.SetAttrTimeout(time.Second)
		return n.NewInode(ctx, &trashFilesDirNode{trash: n.trash}, gofusefs.StableAttr{
			Mode: fuse.S_IFDIR,
			Ino:  trashFilesIno,
		}), 0
	case "info":
		n.trash.fillDirAttr(trashInfoIno, &out.Attr)
		out.SetEntryTimeout(time.Second)
		out.SetAttrTimeout(time.Second)
		return n.NewInode(ctx, &trashInfoDirNode{trash: n.trash}, gofusefs.StableAttr{
			Mode: fuse.S_IFDIR,
			Ino:  trashInfoIno,
		}), 0
	default:
		return nil, syscall.ENOENT
	}
}

func (n *trashRootDirNode) Create(_ context.Context, _ string, _ uint32, _ uint32, _ *fuse.EntryOut) (*gofusefs.Inode, gofusefs.FileHandle, uint32, syscall.Errno) {
	return nil, nil, 0, syscall.EACCES
}

func (n *trashRootDirNode) Mkdir(_ context.Context, name string, _ uint32, _ *fuse.EntryOut) (*gofusefs.Inode, syscall.Errno) {
	if name == "files" || name == "info" {
		return nil, syscall.EEXIST
	}
	return nil, syscall.EACCES
}

func (n *trashRootDirNode) Unlink(_ context.Context, _ string) syscall.Errno {
	return syscall.EACCES
}

func (n *trashRootDirNode) Rmdir(_ context.Context, _ string) syscall.Errno {
	return syscall.EACCES
}

func (n *trashRootDirNode) Rename(_ context.Context, _ string, _ gofusefs.InodeEmbedder, _ string, _ uint32) syscall.Errno {
	return syscall.EPERM
}

type trashFilesDirNode struct {
	trashUnsupportedOps
	trash *trashManager
}

var (
	_ gofusefs.NodeGetattrer     = (*trashFilesDirNode)(nil)
	_ gofusefs.NodeSetattrer     = (*trashFilesDirNode)(nil)
	_ gofusefs.NodeOpendirer     = (*trashFilesDirNode)(nil)
	_ gofusefs.NodeReaddirer     = (*trashFilesDirNode)(nil)
	_ gofusefs.NodeLookuper      = (*trashFilesDirNode)(nil)
	_ gofusefs.NodeUnlinker      = (*trashFilesDirNode)(nil)
	_ gofusefs.NodeRmdirer       = (*trashFilesDirNode)(nil)
	_ gofusefs.NodeRenamer       = (*trashFilesDirNode)(nil)
	_ gofusefs.NodeCreater       = (*trashFilesDirNode)(nil)
	_ gofusefs.NodeMkdirer       = (*trashFilesDirNode)(nil)
	_ gofusefs.NodeGetxattrer    = (*trashFilesDirNode)(nil)
	_ gofusefs.NodeSetxattrer    = (*trashFilesDirNode)(nil)
	_ gofusefs.NodeListxattrer   = (*trashFilesDirNode)(nil)
	_ gofusefs.NodeRemovexattrer = (*trashFilesDirNode)(nil)
	_ gofusefs.NodeSymlinker     = (*trashFilesDirNode)(nil)
	_ gofusefs.NodeLinker        = (*trashFilesDirNode)(nil)
	_ gofusefs.NodeMknoder       = (*trashFilesDirNode)(nil)
)

func (n *trashFilesDirNode) Getattr(ctx context.Context, _ gofusefs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	if ctx == nil || n.trash == nil {
		return syscall.EINVAL
	}
	n.trash.fillDirAttr(trashFilesIno, &out.Attr)
	return 0
}

func (n *trashFilesDirNode) Setattr(ctx context.Context, _ gofusefs.FileHandle, _ *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	if ctx == nil || n.trash == nil {
		return syscall.EINVAL
	}
	n.trash.fillDirAttr(trashFilesIno, &out.Attr)
	out.SetTimeout(time.Second)
	return 0
}

func (n *trashFilesDirNode) Opendir(ctx context.Context) syscall.Errno {
	if ctx == nil || n.trash == nil {
		return syscall.EINVAL
	}
	return 0
}

func (n *trashFilesDirNode) Readdir(ctx context.Context) (gofusefs.DirStream, syscall.Errno) {
	if ctx == nil || n.trash == nil {
		return nil, syscall.EINVAL
	}
	items := n.trash.listFileEntries()
	entries := make([]fuse.DirEntry, 0, len(items))
	for _, it := range items {
		mode := uint32(fuse.S_IFREG)
		if it.IsDir {
			mode = fuse.S_IFDIR
		}
		entries = append(entries, fuse.DirEntry{
			Name: it.Name,
			Ino:  it.Ino,
			Mode: mode,
		})
	}
	return gofusefs.NewListDirStream(entries), 0
}

func (n *trashFilesDirNode) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*gofusefs.Inode, syscall.Errno) {
	if ctx == nil || n.trash == nil {
		return nil, syscall.EINVAL
	}
	if errno := validateFSPOSIXName(name); errno != 0 {
		return nil, errno
	}
	entry, ok := n.trash.lookupFileEntry(name)
	if !ok {
		return nil, syscall.ENOENT
	}
	n.trash.fillVirtualEntryAttr(entry, &out.Attr)
	out.SetEntryTimeout(time.Second)
	out.SetAttrTimeout(time.Second)
	mode := uint32(fuse.S_IFREG)
	if entry.IsDir {
		mode = fuse.S_IFDIR
	}
	child := &trashVirtualEntryNode{
		trash:  n.trash,
		nodeID: entry.NodeID,
		name:   entry.Name,
		ino:    entry.Ino,
		isDir:  entry.IsDir,
	}
	return n.NewInode(ctx, child, gofusefs.StableAttr{
		Mode: mode,
		Ino:  entry.Ino,
	}), 0
}

func (n *trashFilesDirNode) Unlink(ctx context.Context, name string) syscall.Errno {
	if ctx == nil || n.trash == nil {
		return syscall.EINVAL
	}
	return n.trash.removeFileEntry(name, false)
}

func (n *trashFilesDirNode) Rmdir(ctx context.Context, name string) syscall.Errno {
	if ctx == nil || n.trash == nil {
		return syscall.EINVAL
	}
	return n.trash.removeFileEntry(name, true)
}

func (n *trashFilesDirNode) Rename(_ context.Context, _ string, _ gofusefs.InodeEmbedder, _ string, _ uint32) syscall.Errno {
	return syscall.EPERM
}

func (n *trashFilesDirNode) Create(_ context.Context, _ string, _ uint32, _ uint32, _ *fuse.EntryOut) (*gofusefs.Inode, gofusefs.FileHandle, uint32, syscall.Errno) {
	return nil, nil, 0, syscall.EACCES
}

func (n *trashFilesDirNode) Mkdir(_ context.Context, _ string, _ uint32, _ *fuse.EntryOut) (*gofusefs.Inode, syscall.Errno) {
	return nil, syscall.EACCES
}

type trashVirtualEntryNode struct {
	trashUnsupportedOps
	trash  *trashManager
	nodeID int64
	name   string
	ino    uint64
	isDir  bool
}

var (
	_ gofusefs.NodeGetattrer     = (*trashVirtualEntryNode)(nil)
	_ gofusefs.NodeSetattrer     = (*trashVirtualEntryNode)(nil)
	_ gofusefs.NodeOpendirer     = (*trashVirtualEntryNode)(nil)
	_ gofusefs.NodeReaddirer     = (*trashVirtualEntryNode)(nil)
	_ gofusefs.NodeLookuper      = (*trashVirtualEntryNode)(nil)
	_ gofusefs.NodeOpener        = (*trashVirtualEntryNode)(nil)
	_ gofusefs.NodeReader        = (*trashVirtualEntryNode)(nil)
	_ gofusefs.NodeGetxattrer    = (*trashVirtualEntryNode)(nil)
	_ gofusefs.NodeSetxattrer    = (*trashVirtualEntryNode)(nil)
	_ gofusefs.NodeListxattrer   = (*trashVirtualEntryNode)(nil)
	_ gofusefs.NodeRemovexattrer = (*trashVirtualEntryNode)(nil)
	_ gofusefs.NodeSymlinker     = (*trashVirtualEntryNode)(nil)
	_ gofusefs.NodeLinker        = (*trashVirtualEntryNode)(nil)
	_ gofusefs.NodeMknoder       = (*trashVirtualEntryNode)(nil)
)

func (n *trashVirtualEntryNode) lookupActive() (trashFileEntry, bool) {
	if n.trash == nil {
		return trashFileEntry{}, false
	}
	if n.nodeID > 0 {
		return n.trash.lookupByNodeID(n.nodeID)
	}
	return n.trash.lookupFileEntry(n.name)
}

func (n *trashVirtualEntryNode) Getattr(ctx context.Context, _ gofusefs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	if ctx == nil || n.trash == nil {
		return syscall.EINVAL
	}
	entry, ok := n.lookupActive()
	if !ok {
		return syscall.ENOENT
	}
	n.trash.fillVirtualEntryAttr(entry, &out.Attr)
	return 0
}

func (n *trashVirtualEntryNode) Setattr(ctx context.Context, _ gofusefs.FileHandle, _ *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	if ctx == nil || n.trash == nil {
		return syscall.EINVAL
	}
	entry, ok := n.lookupActive()
	if !ok {
		return syscall.ENOENT
	}
	n.trash.fillVirtualEntryAttr(entry, &out.Attr)
	out.SetTimeout(time.Second)
	return 0
}

func (n *trashVirtualEntryNode) Opendir(ctx context.Context) syscall.Errno {
	if ctx == nil {
		return syscall.EINVAL
	}
	entry, ok := n.lookupActive()
	if !ok {
		return syscall.ENOENT
	}
	if !entry.IsDir {
		return syscall.ENOTDIR
	}
	return 0
}

func (n *trashVirtualEntryNode) Readdir(ctx context.Context) (gofusefs.DirStream, syscall.Errno) {
	if ctx == nil {
		return nil, syscall.EINVAL
	}
	entry, ok := n.lookupActive()
	if !ok {
		return nil, syscall.ENOENT
	}
	if !entry.IsDir {
		return nil, syscall.ENOTDIR
	}
	return gofusefs.NewListDirStream(nil), 0
}

func (n *trashVirtualEntryNode) Lookup(_ context.Context, _ string, _ *fuse.EntryOut) (*gofusefs.Inode, syscall.Errno) {
	return nil, syscall.ENOENT
}

func (n *trashVirtualEntryNode) Open(ctx context.Context, flags uint32) (gofusefs.FileHandle, uint32, syscall.Errno) {
	if ctx == nil {
		return nil, 0, syscall.EINVAL
	}
	entry, ok := n.lookupActive()
	if !ok {
		return nil, 0, syscall.ENOENT
	}
	if entry.IsDir {
		return nil, 0, syscall.EISDIR
	}
	if flags&(syscall.O_WRONLY|syscall.O_RDWR|syscall.O_APPEND|syscall.O_TRUNC) != 0 {
		return nil, 0, syscall.EACCES
	}
	return trashVirtualFileHandle{}, 0, 0
}

func (n *trashVirtualEntryNode) Read(ctx context.Context, _ gofusefs.FileHandle, _ []byte, _ int64) (fuse.ReadResult, syscall.Errno) {
	if ctx == nil {
		return nil, syscall.EINVAL
	}
	entry, ok := n.lookupActive()
	if !ok {
		return nil, syscall.ENOENT
	}
	if entry.IsDir {
		return nil, syscall.EISDIR
	}
	return fuse.ReadResultData(nil), 0
}

type trashInfoDirNode struct {
	trashUnsupportedOps
	trash *trashManager
}

var (
	_ gofusefs.NodeGetattrer     = (*trashInfoDirNode)(nil)
	_ gofusefs.NodeSetattrer     = (*trashInfoDirNode)(nil)
	_ gofusefs.NodeOpendirer     = (*trashInfoDirNode)(nil)
	_ gofusefs.NodeReaddirer     = (*trashInfoDirNode)(nil)
	_ gofusefs.NodeLookuper      = (*trashInfoDirNode)(nil)
	_ gofusefs.NodeCreater       = (*trashInfoDirNode)(nil)
	_ gofusefs.NodeUnlinker      = (*trashInfoDirNode)(nil)
	_ gofusefs.NodeRenamer       = (*trashInfoDirNode)(nil)
	_ gofusefs.NodeMkdirer       = (*trashInfoDirNode)(nil)
	_ gofusefs.NodeRmdirer       = (*trashInfoDirNode)(nil)
	_ gofusefs.NodeGetxattrer    = (*trashInfoDirNode)(nil)
	_ gofusefs.NodeSetxattrer    = (*trashInfoDirNode)(nil)
	_ gofusefs.NodeListxattrer   = (*trashInfoDirNode)(nil)
	_ gofusefs.NodeRemovexattrer = (*trashInfoDirNode)(nil)
	_ gofusefs.NodeSymlinker     = (*trashInfoDirNode)(nil)
	_ gofusefs.NodeLinker        = (*trashInfoDirNode)(nil)
	_ gofusefs.NodeMknoder       = (*trashInfoDirNode)(nil)
)

func (n *trashInfoDirNode) Getattr(ctx context.Context, _ gofusefs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	if ctx == nil || n.trash == nil {
		return syscall.EINVAL
	}
	n.trash.fillDirAttr(trashInfoIno, &out.Attr)
	return 0
}

func (n *trashInfoDirNode) Setattr(ctx context.Context, _ gofusefs.FileHandle, _ *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	if ctx == nil || n.trash == nil {
		return syscall.EINVAL
	}
	n.trash.fillDirAttr(trashInfoIno, &out.Attr)
	out.SetTimeout(time.Second)
	return 0
}

func (n *trashInfoDirNode) Opendir(ctx context.Context) syscall.Errno {
	if ctx == nil || n.trash == nil {
		return syscall.EINVAL
	}
	return 0
}

func (n *trashInfoDirNode) Readdir(ctx context.Context) (gofusefs.DirStream, syscall.Errno) {
	if ctx == nil || n.trash == nil {
		return nil, syscall.EINVAL
	}
	n.trash.mu.Lock()
	defer n.trash.mu.Unlock()
	de, err := os.ReadDir(n.trash.infoDir)
	if err != nil {
		return nil, mapOSErrno(err)
	}
	entries := make([]fuse.DirEntry, 0, len(de))
	for _, item := range de {
		name := item.Name()
		if !store.IsValidPOSIXName(name) || item.IsDir() || item.Type()&os.ModeSymlink != 0 {
			continue
		}
		ino := n.trash.ensureInfoInoLocked(name)
		entries = append(entries, fuse.DirEntry{
			Name: name,
			Ino:  ino,
			Mode: fuse.S_IFREG,
		})
	}
	return gofusefs.NewListDirStream(entries), 0
}

func (n *trashInfoDirNode) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*gofusefs.Inode, syscall.Errno) {
	if ctx == nil || n.trash == nil {
		return nil, syscall.EINVAL
	}
	path, errno := n.trash.infoPath(name)
	if errno != 0 {
		return nil, errno
	}
	n.trash.mu.Lock()
	defer n.trash.mu.Unlock()

	info, err := os.Lstat(path)
	if err != nil {
		return nil, mapOSErrno(err)
	}
	if !info.Mode().IsRegular() {
		return nil, syscall.ENOENT
	}
	ino := n.trash.ensureInfoInoLocked(name)
	n.trash.fillInfoStatAttr(info, ino, &out.Attr)
	out.SetEntryTimeout(time.Second)
	out.SetAttrTimeout(time.Second)
	child := &trashInfoFileNode{trash: n.trash, ino: ino}
	return n.NewInode(ctx, child, gofusefs.StableAttr{
		Mode: fuse.S_IFREG,
		Ino:  ino,
	}), 0
}

func (n *trashInfoDirNode) Create(ctx context.Context, name string, flags uint32, _ uint32, out *fuse.EntryOut) (*gofusefs.Inode, gofusefs.FileHandle, uint32, syscall.Errno) {
	if ctx == nil || n.trash == nil {
		return nil, nil, 0, syscall.EINVAL
	}
	path, errno := n.trash.infoPath(name)
	if errno != 0 {
		return nil, nil, 0, errno
	}
	openFlags := int(flags&syscall.O_ACCMODE) | unix.O_CREAT | unix.O_NOFOLLOW | unix.O_CLOEXEC
	if flags&syscall.O_EXCL != 0 {
		openFlags |= unix.O_EXCL
	}
	if flags&syscall.O_TRUNC != 0 {
		openFlags |= unix.O_TRUNC
	}
	if flags&syscall.O_APPEND != 0 {
		openFlags |= unix.O_APPEND
	}

	n.trash.mu.Lock()
	defer n.trash.mu.Unlock()

	fd, err := unix.Open(path, openFlags, 0o600)
	if err != nil {
		return nil, nil, 0, mapOSErrno(err)
	}
	if fd < 0 {
		return nil, nil, 0, syscall.EIO
	}
	file := os.NewFile(uintptr(fd), path)
	info, statErr := file.Stat()
	if statErr != nil || !info.Mode().IsRegular() {
		_ = file.Close()
		if statErr != nil {
			return nil, nil, 0, mapOSErrno(statErr)
		}
		return nil, nil, 0, syscall.EIO
	}
	ino := n.trash.ensureInfoInoLocked(name)
	n.trash.fillInfoStatAttr(info, ino, &out.Attr)
	out.SetEntryTimeout(time.Second)
	out.SetAttrTimeout(time.Second)
	child := &trashInfoFileNode{trash: n.trash, ino: ino}
	fh := &trashInfoFileHandle{trash: n.trash, ino: ino, file: file}
	inode := n.NewInode(ctx, child, gofusefs.StableAttr{
		Mode: fuse.S_IFREG,
		Ino:  ino,
	})
	fh.writable = flags&(syscall.O_WRONLY|syscall.O_RDWR|syscall.O_APPEND|syscall.O_TRUNC) != 0
	return inode, fh, 0, 0
}

func (n *trashInfoDirNode) Unlink(ctx context.Context, name string) syscall.Errno {
	if ctx == nil || n.trash == nil {
		return syscall.EINVAL
	}
	path, errno := n.trash.infoPath(name)
	if errno != 0 {
		return errno
	}
	n.trash.mu.Lock()
	defer n.trash.mu.Unlock()

	info, err := os.Lstat(path)
	if err != nil {
		return mapOSErrno(err)
	}
	if info.IsDir() {
		return syscall.EISDIR
	}
	if err := os.Remove(path); err != nil {
		return mapOSErrno(err)
	}
	if ino, ok := n.trash.infoInoByName[name]; ok {
		delete(n.trash.infoInoByName, name)
		delete(n.trash.infoNameByIno, ino)
	}
	return 0
}

func (n *trashInfoDirNode) Rename(ctx context.Context, name string, newParent gofusefs.InodeEmbedder, newName string, flags uint32) syscall.Errno {
	if ctx == nil || n.trash == nil {
		return syscall.EINVAL
	}
	if flags&^uint32(unix.RENAME_NOREPLACE) != 0 {
		return syscall.EINVAL
	}
	dstDir, ok := newParent.(*trashInfoDirNode)
	if !ok || dstDir == nil || dstDir.trash != n.trash {
		return syscall.EPERM
	}
	srcPath, errno := n.trash.infoPath(name)
	if errno != 0 {
		return errno
	}
	dstPath, errno := n.trash.infoPath(newName)
	if errno != 0 {
		return errno
	}

	n.trash.mu.Lock()
	defer n.trash.mu.Unlock()

	srcInfo, err := os.Lstat(srcPath)
	if err != nil {
		return mapOSErrno(err)
	}
	if !srcInfo.Mode().IsRegular() {
		return syscall.EINVAL
	}
	if name == newName {
		if flags&unix.RENAME_NOREPLACE != 0 {
			return syscall.EEXIST
		}
		return 0
	}
	if dstInfo, dstErr := os.Lstat(dstPath); dstErr == nil {
		if flags&unix.RENAME_NOREPLACE != 0 {
			return syscall.EEXIST
		}
		if dstInfo.IsDir() {
			return syscall.EISDIR
		}
	} else if !errors.Is(dstErr, os.ErrNotExist) {
		return mapOSErrno(dstErr)
	}

	if err := os.Rename(srcPath, dstPath); err != nil {
		return mapOSErrno(err)
	}
	srcIno := n.trash.ensureInfoInoLocked(name)
	if oldDstIno, hadDst := n.trash.infoInoByName[newName]; hadDst && oldDstIno != srcIno {
		delete(n.trash.infoNameByIno, oldDstIno)
	}
	delete(n.trash.infoInoByName, name)
	n.trash.infoInoByName[newName] = srcIno
	n.trash.infoNameByIno[srcIno] = newName
	return 0
}

func (n *trashInfoDirNode) Mkdir(_ context.Context, _ string, _ uint32, _ *fuse.EntryOut) (*gofusefs.Inode, syscall.Errno) {
	return nil, syscall.EACCES
}

func (n *trashInfoDirNode) Rmdir(_ context.Context, _ string) syscall.Errno {
	return syscall.ENOTDIR
}

type trashInfoFileNode struct {
	trashUnsupportedOps
	trash *trashManager
	ino   uint64
}

var (
	_ gofusefs.NodeGetattrer     = (*trashInfoFileNode)(nil)
	_ gofusefs.NodeSetattrer     = (*trashInfoFileNode)(nil)
	_ gofusefs.NodeOpener        = (*trashInfoFileNode)(nil)
	_ gofusefs.NodeReader        = (*trashInfoFileNode)(nil)
	_ gofusefs.NodeWriter        = (*trashInfoFileNode)(nil)
	_ gofusefs.NodeFlusher       = (*trashInfoFileNode)(nil)
	_ gofusefs.NodeFsyncer       = (*trashInfoFileNode)(nil)
	_ gofusefs.NodeReleaser      = (*trashInfoFileNode)(nil)
	_ gofusefs.NodeGetxattrer    = (*trashInfoFileNode)(nil)
	_ gofusefs.NodeSetxattrer    = (*trashInfoFileNode)(nil)
	_ gofusefs.NodeListxattrer   = (*trashInfoFileNode)(nil)
	_ gofusefs.NodeRemovexattrer = (*trashInfoFileNode)(nil)
	_ gofusefs.NodeSymlinker     = (*trashInfoFileNode)(nil)
	_ gofusefs.NodeLinker        = (*trashInfoFileNode)(nil)
	_ gofusefs.NodeMknoder       = (*trashInfoFileNode)(nil)
)

func (n *trashInfoFileNode) Getattr(ctx context.Context, fh gofusefs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	if ctx == nil || n.trash == nil {
		return syscall.EINVAL
	}
	if h, ok := fh.(*trashInfoFileHandle); ok && h != nil {
		return h.Getattr(ctx, out)
	}
	name, ok := n.trash.infoName(n.ino)
	if !ok {
		return syscall.ENOENT
	}
	path, errno := n.trash.infoPath(name)
	if errno != 0 {
		return errno
	}
	info, err := os.Lstat(path)
	if err != nil {
		return mapOSErrno(err)
	}
	if !info.Mode().IsRegular() {
		return syscall.ENOENT
	}
	n.trash.fillInfoStatAttr(info, n.ino, &out.Attr)
	return 0
}

func (n *trashInfoFileNode) Setattr(ctx context.Context, fh gofusefs.FileHandle, in *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	if ctx == nil || in == nil || n.trash == nil {
		return syscall.EINVAL
	}
	if h, ok := fh.(*trashInfoFileHandle); ok && h != nil {
		return h.Setattr(ctx, in, out)
	}
	name, ok := n.trash.infoName(n.ino)
	if !ok {
		return syscall.ENOENT
	}
	path, errno := n.trash.infoPath(name)
	if errno != 0 {
		return errno
	}
	if sz, hasSize := in.GetSize(); hasSize {
		// #nosec G115 -- POSIX truncate lengths fit int64 unless over EFBIG.
		if sz > uint64(1<<62) {
			return syscall.EFBIG
		}
		if err := truncateFileNoFollow(path, int64(sz)); err != nil {
			return mapOSErrno(err)
		}
	}
	if mtime, hasMTime := in.GetMTime(); hasMTime {
		if err := setTrashFileMTimeNoFollow(path, mtime); err != nil {
			return mapOSErrno(err)
		}
	} else if in.Valid&fuse.FATTR_MTIME_NOW != 0 {
		if err := setTrashFileMTimeNoFollow(path, n.trash.now()); err != nil {
			return mapOSErrno(err)
		}
	}
	info, err := os.Lstat(path)
	if err != nil {
		return mapOSErrno(err)
	}
	n.trash.fillInfoStatAttr(info, n.ino, &out.Attr)
	out.SetTimeout(time.Second)
	return 0
}

func (n *trashInfoFileNode) Open(ctx context.Context, flags uint32) (gofusefs.FileHandle, uint32, syscall.Errno) {
	if ctx == nil || n.trash == nil {
		return nil, 0, syscall.EINVAL
	}
	name, ok := n.trash.infoName(n.ino)
	if !ok {
		return nil, 0, syscall.ENOENT
	}
	path, errno := n.trash.infoPath(name)
	if errno != 0 {
		return nil, 0, errno
	}
	openFlags := int(flags&(syscall.O_ACCMODE|syscall.O_APPEND|syscall.O_TRUNC)) | unix.O_NOFOLLOW | unix.O_CLOEXEC
	fd, err := unix.Open(path, openFlags, 0o600)
	if err != nil {
		return nil, 0, mapOSErrno(err)
	}
	if fd < 0 {
		return nil, 0, syscall.EIO
	}
	file := os.NewFile(uintptr(fd), path)
	info, sErr := file.Stat()
	if sErr != nil {
		_ = file.Close()
		return nil, 0, mapOSErrno(sErr)
	}
	if !info.Mode().IsRegular() {
		_ = file.Close()
		return nil, 0, syscall.EPERM
	}
	writable := flags&(syscall.O_WRONLY|syscall.O_RDWR|syscall.O_APPEND|syscall.O_TRUNC) != 0
	return &trashInfoFileHandle{trash: n.trash, ino: n.ino, file: file, writable: writable}, 0, 0
}

func (n *trashInfoFileNode) Read(ctx context.Context, fh gofusefs.FileHandle, dest []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	if h, ok := fh.(*trashInfoFileHandle); ok && h != nil {
		return h.Read(ctx, dest, off)
	}
	return nil, syscall.EBADF
}

func (n *trashInfoFileNode) Write(ctx context.Context, fh gofusefs.FileHandle, data []byte, off int64) (uint32, syscall.Errno) {
	if h, ok := fh.(*trashInfoFileHandle); ok && h != nil {
		return h.Write(ctx, data, off)
	}
	return 0, syscall.EBADF
}

func (n *trashInfoFileNode) Flush(ctx context.Context, fh gofusefs.FileHandle) syscall.Errno {
	if h, ok := fh.(*trashInfoFileHandle); ok && h != nil {
		return h.Flush(ctx)
	}
	return 0
}

func (n *trashInfoFileNode) Fsync(ctx context.Context, fh gofusefs.FileHandle, flags uint32) syscall.Errno {
	if h, ok := fh.(*trashInfoFileHandle); ok && h != nil {
		return h.Fsync(ctx, flags)
	}
	return 0
}

func (n *trashInfoFileNode) Release(ctx context.Context, fh gofusefs.FileHandle) syscall.Errno {
	if h, ok := fh.(*trashInfoFileHandle); ok && h != nil {
		return h.Release(ctx)
	}
	return 0
}

type trashInfoFileHandle struct {
	trash     *trashManager
	ino       uint64
	file      *os.File
	writable  bool
	closeOnce sync.Once
	closeErr  error
}

var (
	_ gofusefs.FileHandle    = (*trashInfoFileHandle)(nil)
	_ gofusefs.FileReader    = (*trashInfoFileHandle)(nil)
	_ gofusefs.FileWriter    = (*trashInfoFileHandle)(nil)
	_ gofusefs.FileFlusher   = (*trashInfoFileHandle)(nil)
	_ gofusefs.FileFsyncer   = (*trashInfoFileHandle)(nil)
	_ gofusefs.FileReleaser  = (*trashInfoFileHandle)(nil)
	_ gofusefs.FileGetattrer = (*trashInfoFileHandle)(nil)
	_ gofusefs.FileSetattrer = (*trashInfoFileHandle)(nil)
)

func (h *trashInfoFileHandle) Read(_ context.Context, dest []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	if h.file == nil {
		return nil, syscall.EBADF
	}
	n, err := h.file.ReadAt(dest, off)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, mapOSErrno(err)
	}
	if n == 0 {
		return fuse.ReadResultData(nil), 0
	}
	return fuse.ReadResultData(dest[:n]), 0
}

func (h *trashInfoFileHandle) Write(_ context.Context, data []byte, off int64) (uint32, syscall.Errno) {
	if h.file == nil {
		return 0, syscall.EBADF
	}
	n, err := h.file.WriteAt(data, off)
	if err != nil {
		return 0, mapOSErrno(err)
	}
	if n < 0 || int64(n) > math.MaxUint32 {
		return 0, syscall.EIO
	}
	return uint32(n), 0
}

func (h *trashInfoFileHandle) Flush(_ context.Context) syscall.Errno {
	if h.file == nil || !h.writable {
		return 0
	}
	return mapOSErrno(h.file.Sync())
}

func (h *trashInfoFileHandle) Fsync(_ context.Context, _ uint32) syscall.Errno {
	if h.file == nil {
		return 0
	}
	return mapOSErrno(h.file.Sync())
}

func (h *trashInfoFileHandle) Release(_ context.Context) syscall.Errno {
	h.closeOnce.Do(func() {
		if h.file != nil {
			h.closeErr = h.file.Close()
		}
	})
	return mapOSErrno(h.closeErr)
}

func (h *trashInfoFileHandle) Getattr(_ context.Context, out *fuse.AttrOut) syscall.Errno {
	if h.file == nil || h.trash == nil {
		return syscall.EBADF
	}
	info, err := h.file.Stat()
	if err != nil {
		return mapOSErrno(err)
	}
	h.trash.fillInfoStatAttr(info, h.ino, &out.Attr)
	return 0
}

func (h *trashInfoFileHandle) Setattr(_ context.Context, in *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	if h.file == nil || in == nil || h.trash == nil {
		return syscall.EBADF
	}
	if sz, hasSize := in.GetSize(); hasSize {
		// #nosec G115 -- POSIX truncate lengths fit int64 unless over EFBIG.
		if sz > uint64(1<<62) {
			return syscall.EFBIG
		}
		if err := h.file.Truncate(int64(sz)); err != nil {
			return mapOSErrno(err)
		}
	}
	if mtime, hasMTime := in.GetMTime(); hasMTime {
		if name, ok := h.trash.infoName(h.ino); ok {
			if path, errno := h.trash.infoPath(name); errno == 0 {
				if err := setTrashFileMTimeNoFollow(path, mtime); err != nil && !errors.Is(err, os.ErrNotExist) {
					return mapOSErrno(err)
				}
			}
		}
	} else if in.Valid&fuse.FATTR_MTIME_NOW != 0 {
		now := h.trash.now()
		if name, ok := h.trash.infoName(h.ino); ok {
			if path, errno := h.trash.infoPath(name); errno == 0 {
				if err := setTrashFileMTimeNoFollow(path, now); err != nil && !errors.Is(err, os.ErrNotExist) {
					return mapOSErrno(err)
				}
			}
		}
	}
	info, err := h.file.Stat()
	if err != nil {
		return mapOSErrno(err)
	}
	h.trash.fillInfoStatAttr(info, h.ino, &out.Attr)
	out.SetTimeout(time.Second)
	return 0
}

func truncateFileNoFollow(path string, sz int64) error {
	fd, err := unix.Open(path, unix.O_WRONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	truncErr := unix.Ftruncate(fd, sz)
	closeErr := unix.Close(fd)
	if truncErr != nil {
		return truncErr
	}
	return closeErr
}

func setTrashFileMTimeNoFollow(path string, mtime time.Time) error {
	ts, err := unix.TimeToTimespec(mtime)
	if err != nil {
		return err
	}
	return unix.UtimesNanoAt(unix.AT_FDCWD, path, []unix.Timespec{ts, ts}, unix.AT_SYMLINK_NOFOLLOW)
}

func mapOSErrno(err error) syscall.Errno {
	if err == nil {
		return 0
	}
	var errno syscall.Errno
	if errors.As(err, &errno) && errno != 0 {
		return errno
	}
	switch {
	case errors.Is(err, os.ErrNotExist):
		return syscall.ENOENT
	case errors.Is(err, os.ErrExist):
		return syscall.EEXIST
	case errors.Is(err, os.ErrPermission):
		return syscall.EACCES
	default:
		return syscall.EIO
	}
}
