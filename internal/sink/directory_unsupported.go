//go:build !linux && !darwin

package sink

import (
	"fmt"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/layout"
)

func NewDirectory(root string, maxBytes int64) (Sink, error) {
	return nil, fmt.Errorf("directory sink requires Linux or macOS atomic directory publication")
}

func NewDirectoryWithLayout(root string, maxBytes int64, settings layout.Settings) (Sink, error) {
	return NewDirectory(root, maxBytes)
}

func CheckDirectoryLayout(root string, settings layout.Settings) error {
	return fmt.Errorf("directory sink requires Linux or macOS atomic directory publication")
}
