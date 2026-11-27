package neosepia

import (
	"errors"
	"os"
)

// renameArchivedFileChecked publishes one complete file with an absence check
// followed by an ordinary rename. It is the last resort when the hardlink
// fast path and the atomic no-replace rename are both unavailable: an
// existing destination is preserved with os.ErrExist, and a missing
// destination is renamed into place. A competing publisher can still create
// the destination between the check and the rename, so this path is narrower
// than the no-replace rename and is documented as such in the WAL archive
// guide. Callers must prefer archiveLink and renameArchivedFileNoReplace.
func renameArchivedFileChecked(root *os.Root, pending, final string) error {
	if _, err := root.Lstat(final); err == nil {
		return os.ErrExist
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return root.Rename(pending, final)
}
