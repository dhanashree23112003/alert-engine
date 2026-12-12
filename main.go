package main

import (
	"os"

	"alert-engine/cmd"
)

func main() {
	os.Exit(cmd.Execute())
}
