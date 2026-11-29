// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// Package boundaries enforces, in CI, the import rules of the Go backend (#12). They are source
// rules, so they are checked by reading imports rather than by convention:
//
//   - production code never imports the spike packages: experimental code stays experimental;
//   - only the cluster and request-matching packages import kfake or franz-go;
//   - only the control package imports the generated wire types, so protocol types stay at the edge.
package boundaries

import (
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
)

const module = "github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake"

// production reports whether a directory (relative to the module root) is production code.
func production(dir string) bool {
	if dir == "." || strings.HasPrefix(dir, "spike") || strings.HasPrefix(dir, "cmd/spike-broker") {
		return false
	}
	return strings.HasPrefix(dir, "adapter") || strings.HasPrefix(dir, "internal") || strings.HasPrefix(dir, "cmd/kestrel-kfake")
}

type file struct {
	dir     string
	name    string
	imports []string
}

func sources(t *testing.T) []file {
	t.Helper()
	root := filepath.Join("..", "..")
	var out []file
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(path, ".go") {
			return nil
		}
		rel, _ := filepath.Rel(root, filepath.Dir(path))
		rel = filepath.ToSlash(rel)
		f, perr := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
		if perr != nil {
			return perr
		}
		entry := file{dir: rel, name: d.Name()}
		for _, imp := range f.Imports {
			entry.imports = append(entry.imports, strings.Trim(imp.Path.Value, `"`))
		}
		out = append(out, entry)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestProductionCodeNeverImportsTheSpikePackages(t *testing.T) {
	for _, f := range sources(t) {
		if !production(f.dir) {
			continue
		}
		for _, imp := range f.imports {
			if strings.HasPrefix(imp, module+"/spike") || strings.HasPrefix(imp, module+"/cmd/spike-broker") {
				t.Errorf("%s/%s imports %s: production code must not depend on experimental spike code", f.dir, f.name, imp)
			}
		}
	}
}

func TestOnlyTheClusterAndRequestMatchPackagesImportKfakeOrFranzGo(t *testing.T) {
	allowed := map[string]bool{"adapter/cluster": true, "adapter/requestmatch": true}
	for _, f := range sources(t) {
		if !production(f.dir) || allowed[f.dir] || strings.HasSuffix(f.name, "_test.go") {
			continue
		}
		for _, imp := range f.imports {
			if strings.HasPrefix(imp, "github.com/twmb/franz-go") {
				t.Errorf("%s/%s imports %s: only adapter/cluster and adapter/requestmatch may", f.dir, f.name, imp)
			}
		}
	}
}

func TestOnlyTheControlPackageImportsTheGeneratedWireTypes(t *testing.T) {
	for _, f := range sources(t) {
		if !production(f.dir) || f.dir == "adapter/control" || f.dir == "internal/wire" {
			continue
		}
		for _, imp := range f.imports {
			if imp == module+"/internal/wire" {
				t.Errorf("%s/%s imports the generated wire types: protocol types stay in adapter/control", f.dir, f.name)
			}
		}
	}
}

func TestTheCheckSeesTheSourcesItIsMeantToGuard(t *testing.T) {
	seen := map[string]bool{}
	for _, f := range sources(t) {
		seen[f.dir] = true
	}
	for _, dir := range []string{"adapter/control", "adapter/cluster", "adapter/session", "spike"} {
		if !seen[dir] {
			t.Errorf("no sources found in %s: the boundary tests would pass without checking anything", dir)
		}
	}
}
