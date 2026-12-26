// Package buildinfo names the build. The image sets both values with -ldflags -X.
package buildinfo

var (
	Commit    = "dev"
	BuildTime = "unknown"
)
