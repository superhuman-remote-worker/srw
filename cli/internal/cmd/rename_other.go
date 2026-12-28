//go:build !linux

package cmd

import "os"

// A hard link publishes the complete file only if dest is still free.
// The caller removes the temporary name.
func renameNew(src, dest string) error {
	return os.Link(src, dest)
}
