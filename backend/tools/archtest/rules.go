package main

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"sort"
	"strings"
)

const modulePath = "github.com/guicaiyue/proxy-pool/backend"

// Package is the subset of `go list -json` the rules consume.
type Package struct {
	ImportPath   string
	Dir          string
	Imports      []string
	TestImports  []string
	GoFiles      []string
	XTestGoFiles []string
}

// Violation is one architecture rule failure.
type Violation struct {
	Package string
	Rule    string
	Detail  string
}

func (v Violation) String() string {
	return fmt.Sprintf("%s: [%s] %s", v.Package, v.Rule, v.Detail)
}

type pkgKind string

const (
	kindDomain  pkgKind = "domain"
	kindApp     pkgKind = "app"
	kindRuntime pkgKind = "runtime"
	kindEntry   pkgKind = "entry"
	kindAdapter pkgKind = "adapter"
	kindCmd     pkgKind = "cmd"
	kindOther   pkgKind = "other"
)

type pkgInfo struct {
	kind    pkgKind
	rel     string
	adapter string
}

func classify(importPath string) (pkgInfo, bool) {
	rel, ok := localRel(importPath)
	if !ok {
		return pkgInfo{}, false
	}
	info := pkgInfo{rel: rel}
	switch {
	case rel == "internal/domain":
		info.kind = kindDomain
	case rel == "internal/app":
		info.kind = kindApp
	case rel == "internal/runtime" || strings.HasPrefix(rel, "internal/runtime/"):
		info.kind = kindRuntime
	case rel == "internal/entry" || strings.HasPrefix(rel, "internal/entry/"):
		info.kind = kindEntry
	case strings.HasPrefix(rel, "internal/adapters/"):
		info.kind = kindAdapter
		rest := strings.TrimPrefix(rel, "internal/adapters/")
		if i := strings.IndexByte(rest, '/'); i >= 0 {
			rest = rest[:i]
		}
		info.adapter = rest
	case rel == "cmd" || strings.HasPrefix(rel, "cmd/"):
		info.kind = kindCmd
	default:
		info.kind = kindOther
	}
	return info, true
}

func localRel(importPath string) (string, bool) {
	if importPath == modulePath {
		return "", true
	}
	if strings.HasPrefix(importPath, modulePath+"/") {
		return strings.TrimPrefix(importPath, modulePath+"/"), true
	}
	return "", false
}

// isStdlib uses the standard heuristic: a first path element containing a dot
// is a domain name (non-stdlib).
func isStdlib(importPath string) bool {
	first := importPath
	if i := strings.IndexByte(first, '/'); i >= 0 {
		first = first[:i]
	}
	return !strings.Contains(first, ".")
}

// checkPackages enforces the dependency direction rules from REFACTOR.md §1.
func checkPackages(pkgs []Package) []Violation {
	var out []Violation
	sorted := append([]Package(nil), pkgs...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].ImportPath < sorted[j].ImportPath })
	for _, p := range sorted {
		info, ok := classify(p.ImportPath)
		if !ok {
			continue
		}
		imports := make([]string, 0, len(p.Imports)+len(p.TestImports))
		imports = append(imports, p.Imports...)
		imports = append(imports, p.TestImports...)
		for _, imp := range imports {
			if v := checkImport(p.ImportPath, info, imp); v != nil {
				out = append(out, *v)
			}
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Package != out[j].Package {
			return out[i].Package < out[j].Package
		}
		return out[i].Detail < out[j].Detail
	})
	return out
}

func violation(pkg, rule, detail string) *Violation {
	return &Violation{Package: pkg, Rule: rule, Detail: detail}
}

func checkImport(pkg string, info pkgInfo, imp string) *Violation {
	local, isLocal := localRel(imp)
	// Rule: only cmd packages may import internal/adapters/** (an adapter may
	// import its own subpackages).
	if info.kind != kindCmd && isLocal && strings.HasPrefix(local, "internal/adapters/") {
		if info.kind != kindAdapter || adapterName(local) != info.adapter {
			return violation(pkg, "no-adapter-imports", fmt.Sprintf("non-cmd package must not import adapter %s", imp))
		}
	}
	// Rule: domain and app must not import net/http.
	if (info.kind == kindDomain || info.kind == kindApp) && !isLocal {
		if imp == "net/http" || strings.HasPrefix(imp, "net/http/") {
			return violation(pkg, "no-net-http", fmt.Sprintf("%s must not import %s", info.kind, imp))
		}
	}
	switch info.kind {
	case kindDomain:
		if isLocal {
			return violation(pkg, "domain-stdlib-only", fmt.Sprintf("domain must not import %s", imp))
		}
		if !isStdlib(imp) {
			return violation(pkg, "domain-stdlib-only", fmt.Sprintf("domain must not import third-party %s", imp))
		}
	case kindApp:
		if isLocal {
			if local != "internal/domain" {
				return violation(pkg, "app-deps", fmt.Sprintf("app may only import domain (got %s)", imp))
			}
		} else if !isStdlib(imp) {
			return violation(pkg, "app-deps", fmt.Sprintf("app must not import third-party %s", imp))
		}
	case kindRuntime:
		if isLocal {
			if local != "internal/app" && local != "internal/domain" && !strings.HasPrefix(local, "internal/runtime/") {
				return violation(pkg, "runtime-deps", fmt.Sprintf("runtime may only import app, domain and runtime (got %s)", imp))
			}
		} else if !isStdlib(imp) {
			return violation(pkg, "runtime-deps", fmt.Sprintf("runtime must not import third-party %s", imp))
		}
	case kindEntry:
		if isLocal {
			if local != "internal/app" && local != "internal/domain" && !strings.HasPrefix(local, "internal/entry/") {
				return violation(pkg, "entry-deps", fmt.Sprintf("entry may only import app, domain, entry and sing (got %s)", imp))
			}
		} else if !isStdlib(imp) && !strings.HasPrefix(imp, "github.com/sagernet/sing/") {
			return violation(pkg, "entry-deps", fmt.Sprintf("entry may only import sing third-party packages (got %s)", imp))
		}
	case kindAdapter:
		if isLocal {
			allowed := local == "internal/app" || local == "internal/domain" ||
				local == "internal/adapters/"+info.adapter || strings.HasPrefix(local, "internal/adapters/"+info.adapter+"/")
			if info.adapter == "httpapi" && strings.HasPrefix(local, "api/gen") {
				allowed = true
			}
			if info.adapter == "singbox" && (local == "internal/runtime" || strings.HasPrefix(local, "internal/runtime/")) {
				allowed = true
			}
			if !allowed {
				return violation(pkg, "adapter-deps", fmt.Sprintf("adapter %s must not import %s", info.adapter, imp))
			}
		}
	case kindCmd, kindOther:
		// cmd may assemble anything; other packages are only bound by the
		// no-adapter rule above.
	}
	return nil
}

func adapterName(rel string) string {
	rest := strings.TrimPrefix(rel, "internal/adapters/")
	if i := strings.IndexByte(rest, '/'); i >= 0 {
		rest = rest[:i]
	}
	return rest
}

// scanDirectCalls finds forbidden direct calls in one Go source file:
// os.Getenv and time.Now.
func scanDirectCalls(filename string, src []byte) []string {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, filename, src, 0)
	if err != nil {
		return []string{fmt.Sprintf("parse error: %v", err)}
	}
	var found []string
	ast.Inspect(file, func(n ast.Node) bool {
		sel, ok := n.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		ident, ok := sel.X.(*ast.Ident)
		if !ok {
			return true
		}
		switch {
		case ident.Name == "os" && sel.Sel.Name == "Getenv":
			found = append(found, fmt.Sprintf("%s: direct os.Getenv call", fset.Position(sel.Pos()).String()))
		case ident.Name == "time" && sel.Sel.Name == "Now":
			found = append(found, fmt.Sprintf("%s: direct time.Now call", fset.Position(sel.Pos()).String()))
		}
		return true
	})
	return found
}
