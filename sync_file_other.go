//go:build !darwin

package supersql

import "os"

func syncFile(file *os.File) error {
	return file.Sync()
}
