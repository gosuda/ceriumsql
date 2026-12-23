//go:build !darwin

package neosepia

import "os"

func syncFile(file *os.File) error {
	return file.Sync()
}
