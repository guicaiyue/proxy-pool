// Package buildinfo exposes version metadata injected at build time.
package buildinfo

import (
	"runtime"
	"runtime/debug"
)

// Values injected via -ldflags "-X ...".
var (
	Version        = "dev"
	Commit         = ""
	Date           = ""
	BuilderVersion = "proxy-pool-builder-v1"
	SingBoxVersion = "v1.14.9"
)

// Info is the build metadata returned by Get.
type Info struct {
	Version        string `json:"version"`
	Commit         string `json:"commit"`
	Date           string `json:"date"`
	GoVersion      string `json:"go_version"`
	BuilderVersion string `json:"builder_version"`
	SingBoxVersion string `json:"sing_box_version"`
}

// Get returns the build metadata, filling Commit from VCS info when not
// injected.
func Get() Info {
	commit := Commit
	if commit == "" {
		if bi, ok := debug.ReadBuildInfo(); ok {
			for _, s := range bi.Settings {
				if s.Key == "vcs.revision" {
					commit = s.Value
					break
				}
			}
		}
	}
	return Info{
		Version:        Version,
		Commit:         commit,
		Date:           Date,
		GoVersion:      runtime.Version(),
		BuilderVersion: BuilderVersion,
		SingBoxVersion: SingBoxVersion,
	}
}
