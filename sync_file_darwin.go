//go:build darwin

package ceriumsql

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

func syncFile(file *os.File) error {
	raw, err := file.SyscallConn()
	if err != nil {
		return err
	}
	var fcntlErr error
	ctrlErr := raw.Control(func(fd uintptr) {
		for {
			_, fcntlErr = unix.FcntlInt(fd, unix.F_FULLFSYNC, 0)
			if !errors.Is(fcntlErr, unix.EINTR) {
				return
			}
		}
	})
	if ctrlErr != nil {
		return ctrlErr
	}
	if fcntlErr == nil {
		return nil
	}
	if errors.Is(fcntlErr, unix.ENOTSUP) || errors.Is(fcntlErr, unix.ENOTTY) || errors.Is(fcntlErr, unix.EINVAL) {
		return file.Sync()
	}
	return fcntlErr
}
