package store

import (
	"errors"
	"strings"
)

// ErrIgnoredTemp indicates an upload was skipped because the path is currently a
// local-only transient editor swap/backup/lock/stream file (design.md §4).
var ErrIgnoredTemp = errors.New("store: ignored transient editor temp file")

// IsIgnoredEditorTempName reports whether a single filename matches the transient
// editor-junk patterns that remain local-only without remote Drive uploads until
// renamed onto a non-ignored path (design.md §4, Spike 0.4).
func IsIgnoredEditorTempName(name string) bool {
	if name == "" {
		return false
	}
	if name == "4913" {
		return true
	}
	if strings.HasSuffix(name, "~") {
		return true
	}
	if strings.HasSuffix(name, ".swp") || strings.HasSuffix(name, ".swx") || strings.HasSuffix(name, ".swpx") {
		return true
	}
	if strings.HasPrefix(name, ".~lock.") && strings.HasSuffix(name, "#") {
		return true
	}
	if strings.HasPrefix(name, ".goutputstream-") {
		return true
	}
	if strings.HasPrefix(name, "lu") && strings.HasSuffix(name, ".tmp") {
		return true
	}
	return false
}
