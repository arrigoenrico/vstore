//go:build !unix

package volume

import "os"

func sysBlocks(os.FileInfo) (int64, bool) { return 0, false }
