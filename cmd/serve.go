package cmd

import (
	"cmp"
	"log/slog"
	"os"

	"github.com/spf13/cobra"

	"alert-engine/app/httpserver"
)

func newServeCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "serve",
		Short: "Run the HTTP API",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			addr := ":" + cmp.Or(os.Getenv("PORT"), "8080")
			return httpserver.Run(cmd.Context(), addr, httpserver.NewRouter(slog.Default()))
		},
	}
}
