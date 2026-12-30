//go:build !unix

package engine

import "errors"

// On a system without Unix owners and modes nothing is checked.
const unixModes = false

func lstatFacts(string) (fileFacts, error) {
	return fileFacts{}, errors.New("not built for this system")
}
