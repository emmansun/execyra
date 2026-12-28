// Command execyrad is the runtime execution daemon planned for M2.
// M1 ships only this placeholder binary.
package main

import (
	"fmt"
	"os"
)

func main() {
	fmt.Fprintln(os.Stderr, "execyrad: not implemented in M1 (planned for M2 runtime daemon)")
	os.Exit(1)
}
