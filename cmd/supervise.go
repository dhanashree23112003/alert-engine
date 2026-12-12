package cmd

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"syscall"
	"time"

	"github.com/spf13/cobra"
)

const (
	restartDelay = 200 * time.Millisecond
	// stopTimeout is longer than the server takes to drain its requests.
	stopTimeout = 15 * time.Second
)

// newSuperviseCommand runs the engine as a child process. In a container the main process ignores a kill -9 from
// inside, and stops the container when it exits, so the engine must not be that process.
func newSuperviseCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "supervise",
		Short: "Run serve and start it again whenever it dies",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			self, err := os.Executable()
			if err != nil {
				return fmt.Errorf("find own executable: %w", err)
			}
			return supervise(cmd.Context(), self, "serve")
		},
	}
}

func supervise(ctx context.Context, name string, args ...string) error {
	for {
		child := exec.CommandContext(ctx, name, args...)
		child.Stdout, child.Stderr = os.Stdout, os.Stderr
		child.Cancel = func() error { return child.Process.Signal(syscall.SIGTERM) }
		child.WaitDelay = stopTimeout
		err := child.Run()
		if ctx.Err() != nil {
			return nil
		}
		slog.Warn("engine stopped, starting it again", "reason", err)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(restartDelay):
		}
	}
}
