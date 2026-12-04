// Package distribution provides the installer shipped with this release.
package distribution

import _ "embed"

// Installer performs the same verified download and update as the release script.
//
//go:embed install.sh
var Installer string
