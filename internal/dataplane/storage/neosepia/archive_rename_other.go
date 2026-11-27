//go:build !linux

package neosepia

import (
	"errors"
	"os"
)

// No atomic no-replace operation exists on this platform, so report
// errors.ErrUnsupported. publishArchivedFile routes that sentinel to the
// checked rename (Lstat plus root.Rename) instead of failing closed here.
func renameArchivedFileNoReplace(_ *os.Root, _, _ string) error {
	return errors.ErrUnsupported
}
