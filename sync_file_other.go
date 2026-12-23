//go:build !darwin

package ceriumsql

import "os"

func syncFile(file *os.File) error {
	return file.Sync()
}
