// Command execyra is the CLI planned for M3 (provider adapters and subcommands).
// M1 ships only this placeholder binary.
package main

import (
	"fmt"
	"os"
)

func main() {
	fmt.Fprintln(os.Stderr, "execyra: not implemented in M1 (planned for M3 CLI)")
	os.Exit(1)
}
