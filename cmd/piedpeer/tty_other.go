//go:build !darwin && !linux

package main

import "os"

// ttyHidden: this build cannot read a line at a terminal without showing
// it. "group join" then reads the token in the terminal's line mode, with
// the limits of that mode (joinToken).
const ttyHidden = false

func hideInput(*os.File) (restore func(), ok bool) { return nil, false }
