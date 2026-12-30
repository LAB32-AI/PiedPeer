// Package app holds the project name and version in one place.
// The name is also the default of the "protocol_prefix" config key.
package app

const (
	// Name is the project name (PiedPeer). It is used for the binary name,
	// the default data directory, HTTP header prefixes and protocol IDs.
	Name = "piedpeer"
	// Version of the node software.
	Version = "0.1.0-dev"
	// HeaderPrefix is the prefix of our HTTP response and request headers.
	HeaderPrefix = "X-PIEDPEER-"
	// EnvPrefix is the prefix of environment overrides.
	EnvPrefix = "PIEDPEER_"
)

// InstallStep is how an invitation tells a new person to get the program.
// The project has no published download address yet, so the sentence
// names none; when there is one, put it here and nowhere else.
const InstallStep = "Install " + Name + " (ask me for the installer)."
