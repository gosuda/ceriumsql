//go:build windows

package ceriumsql

// Windows does not support FlushFileBuffers on directory handles.
func syncDirectory(string) error {
	return nil
}
