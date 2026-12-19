package main

import (
	"strings"
	"testing"
)

func pkg(rel string, imports ...string) Package {
	return Package{
		ImportPath: modulePath + "/" + rel,
		Imports:    imports,
	}
}

func TestCheckPackagesAllowed(t *testing.T) {
	pkgs := []Package{
		pkg("internal/domain", "crypto/sha256", "time"),
		pkg("internal/app", "context", modulePath+"/internal/domain"),
		pkg("internal/runtime", "context", modulePath+"/internal/app", modulePath+"/internal/domain", modulePath+"/internal/runtime/sub"),
		pkg("internal/entry", "net", modulePath+"/internal/app", modulePath+"/internal/domain", "github.com/sagernet/sing/common/metadata"),
		pkg("internal/adapters/store", "context", "modernc.org/sqlite", modulePath+"/internal/app", modulePath+"/internal/domain", modulePath+"/internal/adapters/store/sub"),
		pkg("internal/adapters/httpapi", "net/http", modulePath+"/internal/app", modulePath+"/api/gen"),
		pkg("internal/adapters/singbox", modulePath+"/internal/runtime", modulePath+"/internal/app", "github.com/sagernet/sing-box"),
		pkg("api/gen", "net/http", "github.com/oapi-codegen/runtime"),
		pkg("cmd/poold", modulePath+"/internal/adapters/store", modulePath+"/internal/adapters/httpapi", modulePath+"/internal/runtime"),
	}
	if vs := checkPackages(pkgs); len(vs) != 0 {
		t.Fatalf("unexpected violations: %v", vs)
	}
}

func TestCheckPackagesViolations(t *testing.T) {
	cases := []struct {
		name string
		pkg  Package
	}{
		{"domain third-party", pkg("internal/domain", "github.com/sagernet/sing-box")},
		{"domain internal", pkg("internal/domain", modulePath+"/internal/app")},
		{"app third-party", pkg("internal/app", "modernc.org/sqlite")},
		{"app runtime", pkg("internal/app", modulePath+"/internal/runtime")},
		{"app net/http", pkg("internal/app", "net/http")},
		{"runtime domainsqlite", pkg("internal/runtime", "modernc.org/sqlite")},
		{"runtime adapter", pkg("internal/runtime", modulePath+"/internal/adapters/store")},
		{"runtime entry", pkg("internal/runtime", modulePath+"/internal/entry")},
		{"entry sing-box", pkg("internal/entry", "github.com/sagernet/sing-box")},
		{"entry runtime", pkg("internal/entry", modulePath+"/internal/runtime")},
		{"adapter to other adapter", pkg("internal/adapters/store", modulePath+"/internal/adapters/httpapi")},
		{"adapter to runtime", pkg("internal/adapters/store", modulePath+"/internal/runtime")},
		{"adapter to entry", pkg("internal/adapters/store", modulePath+"/internal/entry")},
		{"httpapi to store", pkg("internal/adapters/httpapi", modulePath+"/internal/adapters/store")},
		{"httpapi to runtime", pkg("internal/adapters/httpapi", modulePath+"/internal/runtime")},
		{"non-httpapi to api/gen", pkg("internal/adapters/store", modulePath+"/api/gen")},
		{"non-singbox to runtime", pkg("internal/adapters/probe", modulePath+"/internal/runtime")},
		{"other package importing adapter", pkg("internal/web", modulePath+"/internal/adapters/httpapi")},
		{"tools package importing adapter", pkg("tools/archtest", modulePath+"/internal/adapters/store")},
		{"api gen importing adapter", pkg("api/gen", modulePath+"/internal/adapters/httpapi")},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if vs := checkPackages([]Package{c.pkg}); len(vs) == 0 {
				t.Fatalf("expected violation for %s importing %v", c.pkg.ImportPath, c.pkg.Imports)
			}
		})
	}
}

func TestCheckPackagesTestImports(t *testing.T) {
	p := Package{
		ImportPath:  modulePath + "/internal/domain",
		TestImports: []string{"github.com/sagernet/sing-box"},
	}
	if vs := checkPackages([]Package{p}); len(vs) == 0 {
		t.Fatal("test imports must obey the same rules")
	}
}

func TestScanDirectCalls(t *testing.T) {
	src := []byte(`package app

import (
	"os"
	"time"
)

func f() {
	_ = os.Getenv("X")
	_ = time.Now()
	// os.Getenv in a comment is fine
	x := struct{}{}
	_ = x
}
`)
	got := scanDirectCalls("x.go", src)
	if len(got) != 2 {
		t.Fatalf("want 2 findings, got %d: %v", len(got), got)
	}
	if !strings.Contains(got[0], "os.Getenv") || !strings.Contains(got[1], "time.Now") {
		t.Fatalf("unexpected findings: %v", got)
	}
}

func TestScanDirectCallsClean(t *testing.T) {
	src := []byte(`package domain

import "time"

func f(t time.Time) time.Time { return t.Add(time.Second) }
`)
	if got := scanDirectCalls("x.go", src); len(got) != 0 {
		t.Fatalf("unexpected findings: %v", got)
	}
}
