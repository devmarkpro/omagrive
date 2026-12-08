package store

import (
	"fmt"

	"golang.org/x/sys/unix"
)

func setFileMTimeNoFollow(path string, mtimeNano int64) error {
	ts := []unix.Timespec{
		{Nsec: unix.UTIME_OMIT},
		unix.NsecToTimespec(mtimeNano),
	}
	if err := unix.UtimesNanoAt(unix.AT_FDCWD, path, ts, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return fmt.Errorf("utimens %s: %w", path, err)
	}
	return nil
}
