package pipesqlite

import _ "embed"

//go:embed VERSION
var version string

// Version returns the driver version from the VERSION file.
func Version() string { return version }
