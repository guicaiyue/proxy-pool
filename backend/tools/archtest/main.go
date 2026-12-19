// Command archtest enforces the backend dependency direction rules from
// docs/REFACTOR.md §1 using `go list -json`.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strings"
)

func main() {
	os.Exit(run())
}

func run() int {
	cmd := exec.Command("go", "list", "-json", "./...")
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	if err != nil {
		fmt.Fprintf(os.Stderr, "archtest: go list failed: %v\n", err)
		return 1
	}
	var pkgs []Package
	dec := json.NewDecoder(bytes.NewReader(out))
	for dec.More() {
		var p Package
		if err := dec.Decode(&p); err != nil {
			fmt.Fprintf(os.Stderr, "archtest: decode go list output: %v\n", err)
			return 1
		}
		pkgs = append(pkgs, p)
	}
	violations := checkPackages(pkgs)
	for _, p := range pkgs {
		info, ok := classify(p.ImportPath)
		if !ok || (info.kind != kindDomain && info.kind != kindApp) {
			continue
		}
		for _, name := range p.GoFiles {
			if strings.HasSuffix(name, "_test.go") {
				continue
			}
			path := name
			if p.Dir != "" && !strings.HasPrefix(name, "/") {
				path = p.Dir + "/" + name
			}
			src, err := os.ReadFile(path)
			if err != nil {
				fmt.Fprintf(os.Stderr, "archtest: read %s: %v\n", path, err)
				return 1
			}
			for _, msg := range scanDirectCalls(path, src) {
				violations = append(violations, Violation{
					Package: p.ImportPath,
					Rule:    "no-direct-clock-env",
					Detail:  msg,
				})
			}
		}
	}
	if len(violations) > 0 {
		for _, v := range violations {
			fmt.Fprintln(os.Stderr, "archtest:", v.String())
		}
		fmt.Fprintf(os.Stderr, "archtest: %d violation(s)\n", len(violations))
		return 1
	}
	fmt.Printf("archtest: ok (%d packages)\n", len(pkgs))
	return 0
}
