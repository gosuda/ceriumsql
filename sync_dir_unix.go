//go:build !windows

package ceriumsql

import (
	"errors"
	"os"
)

func syncDirectory(directory string) error {
	handle, err := os.Open(directory)
	if err != nil {
		return err
	}
	syncErr := syncFile(handle)
	return errors.Join(syncErr, handle.Close())
}
