//go:build !linux && !darwin

package sink

import "fmt"

func NewDirectory(root string, maxBytes int64) (Sink, error) {
	return nil, fmt.Errorf("directory sink requires Linux or macOS atomic directory publication")
}
