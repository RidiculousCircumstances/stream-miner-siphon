//go:build !linux

package install

import (
	"context"
	"fmt"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/config"
)

func Provision(context.Context, string, config.LocalPaths, bool) error {
	return fmt.Errorf("systemd installation requires Linux")
}
func SaveOutput(context.Context, string, config.LocalPaths) error {
	return fmt.Errorf("systemd installation requires Linux")
}
