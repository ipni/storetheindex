//go:build !unix

package main

import "os"

// termSize reports no terminal: the live view is only supported on Unix, and
// the scan prints progress lines instead.
func termSize(*os.File) (width, height int, ok bool) {
	return 0, 0, false
}
