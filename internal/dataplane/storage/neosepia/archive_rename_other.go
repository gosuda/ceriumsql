//go:build !linux

package neosepia

import (
	"errors"
	"os"
)

// Without an atomic no-replace operation, keep the original link error and
// fail closed. An existence check followed by ordinary rename can lose a WAL.
func renameArchivedFileNoReplace(_ *os.Root, _, _ string) error {
	return errors.ErrUnsupported
}
