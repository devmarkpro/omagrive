package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// MaxPOSIXNameBytes is the maximum filename byte length on standard Linux filesystems.
const MaxPOSIXNameBytes = 255

const (
	divisionSlashRune = '\u2215' // ∕ replacement for '/'
	oneDotLeader      = "\u2024" // ․ replacement for '.' / '..'
	unnamedFallback   = "unnamed"
	maxPreservedExt   = 32
)

// EscapePOSIXName deterministically maps a Drive filename (plus optional Workspace
// stub extension such as ".gdoc") into a valid POSIX filename <= 255 bytes while
// preserving the caller's original drive_name separately in SQLite.
func EscapePOSIXName(driveName, extSuffix string) string {
	sanitizedBase := sanitizeNameSegment(driveName)
	sanitizedExt := sanitizeNameSegment(extSuffix)

	switch sanitizedBase {
	case "":
		sanitizedBase = unnamedFallback
	case ".":
		sanitizedBase = oneDotLeader
	case "..":
		sanitizedBase = oneDotLeader + oneDotLeader
	}

	if len(sanitizedExt) > maxPreservedExt {
		sanitizedExt = truncateUTF8(sanitizedExt, maxPreservedExt)
	}

	full := sanitizedBase + sanitizedExt
	if len(full) <= MaxPOSIXNameBytes {
		return full
	}

	sum := sha256.Sum256([]byte(driveName + "\x00" + extSuffix))
	hashTag := "-" + hex.EncodeToString(sum[:4]) // 9 bytes: "-" + 8 hex chars

	var stem, tail string
	if sanitizedExt != "" {
		stem = sanitizedBase
		tail = sanitizedExt
	} else {
		stem, tail = splitStemExt(sanitizedBase)
	}

	budget := MaxPOSIXNameBytes - len(hashTag) - len(tail)
	if budget < 0 {
		tail = ""
		budget = MaxPOSIXNameBytes - len(hashTag)
	}
	truncatedStem := truncateUTF8(stem, budget)
	res := truncatedStem + hashTag + tail
	if res == "" || res == "." || res == ".." {
		return unnamedFallback + hashTag
	}
	return res
}

// IsValidPOSIXName reports whether name is a non-empty single POSIX path segment
// containing no '/', NUL, or control characters and fitting within 255 UTF-8 bytes.
func IsValidPOSIXName(name string) bool {
	if name == "" || name == "." || name == ".." || len(name) > MaxPOSIXNameBytes {
		return false
	}
	if !utf8.ValidString(name) {
		return false
	}
	for _, r := range name {
		if r == '/' || r == 0 || unicode.IsControl(r) {
			return false
		}
	}
	return true
}

func sanitizeNameSegment(s string) string {
	if s == "" {
		return ""
	}
	valid := strings.ToValidUTF8(s, "\uFFFD")
	var b strings.Builder
	b.Grow(len(valid))
	for _, r := range valid {
		switch {
		case r == '/':
			b.WriteRune(divisionSlashRune)
		case r == 0 || unicode.IsControl(r):
			b.WriteByte('_')
		default:
			b.WriteRune(r)
		}
	}
	return b.String()
}

func splitStemExt(name string) (stem, ext string) {
	dot := strings.LastIndexByte(name, '.')
	if dot <= 0 {
		return name, ""
	}
	candidateExt := name[dot:]
	if len(candidateExt) <= 1 || len(candidateExt) > maxPreservedExt {
		return name, ""
	}
	return name[:dot], candidateExt
}

func truncateUTF8(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	end := maxBytes
	for end > 0 && !utf8.RuneStart(s[end]) {
		end--
	}
	return s[:end]
}

func formatCollisionName(base string, n int) string {
	stem, ext := splitStemExt(base)
	suffix := " (" + strconv.Itoa(n) + ")"
	budget := MaxPOSIXNameBytes - len(suffix) - len(ext)
	if budget < 0 {
		ext = ""
		budget = MaxPOSIXNameBytes - len(suffix)
	}
	return truncateUTF8(stem, budget) + suffix + ext
}

func collisionRank(baseName, localName string) (int, bool) {
	if !IsValidPOSIXName(baseName) {
		baseName = EscapePOSIXName(baseName, "")
	}
	if localName == baseName {
		return 1, true
	}
	_, ext := splitStemExt(baseName)
	trimmed := localName
	if ext != "" && strings.HasSuffix(trimmed, ext) {
		trimmed = strings.TrimSuffix(trimmed, ext)
	}
	if len(trimmed) < 4 || trimmed[len(trimmed)-1] != ')' {
		return 0, false
	}
	openIdx := strings.LastIndex(trimmed[:len(trimmed)-1], " (")
	if openIdx < 0 {
		return 0, false
	}
	n, err := strconv.Atoi(trimmed[openIdx+2 : len(trimmed)-1])
	if err != nil || n < 2 || localName != formatCollisionName(baseName, n) {
		return 0, false
	}
	return n, true
}

// AllocateUniqueLocalNameTx selects the lowest unused local_name under parentID
// among active (trashed = 0) siblings inside tx, keeping the plain escaped name
// when available and using "stem (N)ext" (N >= 2) <= 255 bytes on collisions
// without mutating existing siblings.
func AllocateUniqueLocalNameTx(ctx context.Context, tx *sql.Tx, parentID int64, baseName string, excludeNodeID int64) (string, error) {
	return allocateUniqueLocalNameWith(ctx, tx, parentID, baseName, excludeNodeID)
}

// AllocateUniqueLocalName returns the lowest unused local_name under parentID
// for previewing or testing persistent duplicate allocation.
func (s *Store) AllocateUniqueLocalName(ctx context.Context, parentID int64, baseName string) (string, error) {
	return allocateUniqueLocalNameWith(ctx, s.reader, parentID, baseName, 0)
}

func allocateUniqueLocalNameWith(ctx context.Context, q queryRunner, parentID int64, baseName string, excludeNodeID int64) (string, error) {
	if parentID < 1 {
		return "", fmt.Errorf("invalid parent_id %d", parentID)
	}
	if !IsValidPOSIXName(baseName) {
		baseName = EscapePOSIXName(baseName, "")
	}

	var collision int
	probeErr := q.QueryRowContext(
		ctx,
		`SELECT 1 FROM nodes WHERE parent_id = ? AND local_name = ? AND trashed = 0 AND node_id != ? LIMIT 1`,
		parentID, baseName, excludeNodeID,
	).Scan(&collision)
	if errors.Is(probeErr, sql.ErrNoRows) {
		return baseName, nil
	}
	if probeErr != nil {
		return "", fmt.Errorf("probe sibling name %q: %w", baseName, probeErr)
	}

	rows, err := q.QueryContext(
		ctx,
		`SELECT local_name FROM nodes WHERE parent_id = ? AND trashed = 0 AND node_id != ?`,
		parentID, excludeNodeID,
	)
	if err != nil {
		return "", fmt.Errorf("query sibling names: %w", err)
	}
	defer func() { _ = rows.Close() }()

	used := make(map[string]struct{})
	for rows.Next() {
		var name string
		if scanErr := rows.Scan(&name); scanErr != nil {
			return "", fmt.Errorf("scan sibling name: %w", scanErr)
		}
		used[name] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return "", fmt.Errorf("iterate sibling names: %w", err)
	}

	if _, exists := used[baseName]; !exists {
		return baseName, nil
	}

	for n := 2; ; n++ {
		candidate := formatCollisionName(baseName, n)
		if _, exists := used[candidate]; !exists {
			return candidate, nil
		}
	}
}
