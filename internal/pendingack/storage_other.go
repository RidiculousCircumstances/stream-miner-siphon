//go:build !linux && !darwin && !freebsd && !openbsd && !netbsd && !windows

package pendingack

import "fmt"

func diskFree(path string) (uint64, error) {
	return 0, fmt.Errorf("journal free-space check is unsupported on this OS")
}
