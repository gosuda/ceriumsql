package neosepia

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

// renameArchivedFileNoReplace publishes one complete file without replacing a
// competing publisher. Both names are single-component archive filenames made
// by writeArchivedSegment or writeArchivedMeta, relative to the opened root.
func renameArchivedFileNoReplace(root *os.Root, pending, final string) (err error) {
	directory, err := root.Open(".")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, directory.Close()) }()
	fd := int(directory.Fd())
	return unix.Renameat2(fd, pending, fd, final, unix.RENAME_NOREPLACE)
}
