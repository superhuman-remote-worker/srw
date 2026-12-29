package cmd

import (
	"os"

	"golang.org/x/sys/unix"
)

func renameNew(src, dest string) error {
	err := unix.Renameat2(unix.AT_FDCWD, src, unix.AT_FDCWD, dest, unix.RENAME_NOREPLACE)
	if err == unix.ENOSYS || err == unix.EINVAL || err == unix.EOPNOTSUPP {
		return os.Link(src, dest)
	}
	return err
}
