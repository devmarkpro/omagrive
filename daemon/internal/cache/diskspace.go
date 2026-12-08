package cache

import (
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
)

const (
	// DefaultPinReserveBytes reserves 2 GiB free disk space before accepting new pins (INV-DATA-04).
	DefaultPinReserveBytes int64 = 2 * 1024 * 1024 * 1024
	// DefaultLowWaterBytes pauses background hydration below 1 GiB free disk space (INV-DATA-04).
	DefaultLowWaterBytes int64 = 1 * 1024 * 1024 * 1024
)

// ErrLowDiskSpace indicates free disk space is below the safety reserve or low-water mark (INV-DATA-04).
var ErrLowDiskSpace = errors.New("insufficient free disk space")

// DiskGuardOptions configures free-disk-space safety thresholds for DiskGuard.
type DiskGuardOptions struct {
	ReserveBytes  int64
	LowWaterBytes int64
	StatfsFn      func(path string) (int64, error)
}

// DiskGuard enforces pre-pin reserve checks and hydration low-water checks (INV-DATA-04).
type DiskGuard struct {
	ReserveBytes  int64
	LowWaterBytes int64
	StatfsFn      func(path string) (int64, error)
}

// NewDiskGuard constructs a DiskGuard with defaults applied for zero thresholds or nil StatfsFn.
func NewDiskGuard(opts DiskGuardOptions) *DiskGuard {
	reserve := opts.ReserveBytes
	if reserve <= 0 {
		reserve = DefaultPinReserveBytes
	}
	lowWater := opts.LowWaterBytes
	if lowWater <= 0 {
		lowWater = DefaultLowWaterBytes
	}
	statfsFn := opts.StatfsFn
	if statfsFn == nil {
		statfsFn = defaultStatfsAvailable
	}
	return &DiskGuard{
		ReserveBytes:  reserve,
		LowWaterBytes: lowWater,
		StatfsFn:      statfsFn,
	}
}

func (g *DiskGuard) effectiveReserve() int64 {
	if g == nil || g.ReserveBytes <= 0 {
		return DefaultPinReserveBytes
	}
	return g.ReserveBytes
}

func (g *DiskGuard) effectiveLowWater() int64 {
	if g == nil || g.LowWaterBytes <= 0 {
		return DefaultLowWaterBytes
	}
	return g.LowWaterBytes
}

// AvailableBytes returns unprivileged available filesystem bytes at path.
func (g *DiskGuard) AvailableBytes(path string) (int64, error) {
	if g != nil && g.StatfsFn != nil {
		return g.StatfsFn(path)
	}
	return defaultStatfsAvailable(path)
}

// CheckPinSpace verifies that available space at path exceeds estimatedBytes
// plus the configured safety reserve (default 2 GiB, INV-DATA-04).
func (g *DiskGuard) CheckPinSpace(path string, estimatedBytes int64) (availBytes int64, err error) {
	avail, err := g.AvailableBytes(path)
	if err != nil {
		return 0, err
	}
	if estimatedBytes < 0 {
		return avail, fmt.Errorf("invalid negative pin estimate %d", estimatedBytes)
	}
	reserve := g.effectiveReserve()
	if avail < reserve || avail-reserve < estimatedBytes {
		return avail, fmt.Errorf("%w: available=%d reserve=%d estimated=%d", ErrLowDiskSpace, avail, reserve, estimatedBytes)
	}
	return avail, nil
}

// CheckLowWater checks whether available space at path meets the hydration
// low-water mark (default 1 GiB, INV-DATA-04).
func (g *DiskGuard) CheckLowWater(path string) (availBytes int64, ok bool, err error) {
	avail, err := g.AvailableBytes(path)
	if err != nil {
		return 0, false, err
	}
	return avail, avail >= g.effectiveLowWater(), nil
}

func defaultStatfsAvailable(path string) (int64, error) {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return 0, errors.New("statfs: path must not be empty")
	}
	clean := filepath.Clean(trimmed)
	var st unix.Statfs_t
	if err := unix.Statfs(clean, &st); err != nil {
		return 0, fmt.Errorf("statfs %q: %w", clean, err)
	}
	if st.Bsize <= 0 || st.Bavail == 0 {
		return 0, nil
	}
	bsize := uint64(st.Bsize)
	if st.Bavail > math.MaxInt64/bsize {
		return math.MaxInt64, nil
	}
	avail := st.Bavail * bsize
	if avail > math.MaxInt64 {
		return math.MaxInt64, nil
	}
	return int64(avail), nil
}
