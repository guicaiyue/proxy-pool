//go:build tools

// Package main is the architecture test tool. This file anchors backend
// dependencies that other agents' packages import but that must stay in go.mod
// even while their code is still landing, so `go mod tidy` keeps them pinned.
package main

import (
	_ "github.com/cenkalti/backoff/v7"
	_ "github.com/go-co-op/gocron/v2"
	_ "github.com/sagernet/sing-box"
	_ "github.com/xmdhs/clash2singbox/convert"
	_ "go.yaml.in/yaml/v3"
	_ "modernc.org/sqlite"
)
