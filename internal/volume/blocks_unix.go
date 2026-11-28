//go:build unix

package volume

import (
	"os"
	"syscall"
)

// sysBlocks returns allocated bytes (sparse files count only written extents).
func sysBlocks(fi os.FileInfo) (int64, bool) {
	if st, ok := fi.Sys().(*syscall.Stat_t); ok {
		return int64(st.Blocks) * 512, true
	}
	return 0, false
}
