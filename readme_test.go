package recordlark

// The README is the first thing someone who installs the SDK reads. These checks
// compile its Go code and compare it with go.mod, so it cannot go stale
// unnoticed.

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

var (
	moduleLine    = regexp.MustCompile(`(?m)^module (\S+)$`)
	goVersionLine = regexp.MustCompile(`(?m)^go (\d+\.\d+)`)
)

// goBlocks returns the fenced Go blocks of text. unclosed says that a fenced
// block of any language has no end.
func goBlocks(text string) (blocks []string, unclosed bool) {
	var (
		open, isGo bool
		block      strings.Builder
	)
	for line := range strings.Lines(text) {
		rest, fence := strings.CutPrefix(strings.TrimSpace(line), "```")
		switch {
		case fence && !open:
			open, isGo = true, rest == "go"
			block.Reset()
		case fence:
			if isGo {
				blocks = append(blocks, block.String())
			}
			open = false
		case open:
			block.WriteString(line)
		}
	}
	return blocks, open
}

func TestREADME(t *testing.T) {
	read := func(t *testing.T, name string) string {
		t.Helper()

		data, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		return string(data)
	}

	t.Run("Go code compiles", func(t *testing.T) {
		blocks, unclosed := goBlocks(read(t, "README.md"))
		if unclosed {
			t.Error("a code block is never closed")
		}
		if len(blocks) == 0 {
			t.Fatal("README.md has no Go code block")
		}
		for i, block := range blocks {
			if !strings.HasPrefix(block, "package main\n") || !strings.Contains(block, "\nfunc main() {") {
				t.Errorf("Go block %d is not a complete program", i+1)
				continue
			}
			dir := t.TempDir()
			file := filepath.Join(dir, "main.go")
			if err := os.WriteFile(file, []byte(block), 0o600); err != nil {
				t.Fatal(err)
			}
			// Run from this folder, so that the import is this module.
			output, err := exec.Command("go", "build", "-o", filepath.Join(dir, "program"), file).CombinedOutput()
			if err != nil {
				t.Errorf("Go block %d does not build: %v\n%s", i+1, err, output)
			}
		}
	})

	t.Run("covers", func(t *testing.T) {
		blocks, _ := goBlocks(read(t, "README.md"))
		code := strings.Join(blocks, "")
		for _, want := range []string{
			`os.Getenv("RECORDLARK_URL")`, `os.Getenv("RECORDLARK_API_KEY")`,
			".Record(", ".RecordAndWait(", ".Close(", "OnError:", "Redact:",
		} {
			if !strings.Contains(code, want) {
				t.Errorf("no Go block of README.md has %s", want)
			}
		}
	})

	t.Run("matches go.mod", func(t *testing.T) {
		goMod := read(t, "go.mod")
		module := moduleLine.FindStringSubmatch(goMod)
		version := goVersionLine.FindStringSubmatch(goMod)
		if module == nil || version == nil {
			t.Fatal("go.mod has no module or go line")
		}
		readme := read(t, "README.md")
		for _, want := range []string{"go get " + module[1], "go run " + module[1] + "/example@latest", "Go " + version[1]} {
			if !strings.Contains(readme, want) {
				t.Errorf("README.md does not say %q", want)
			}
		}
	})

	t.Run("licence", func(t *testing.T) {
		licence := strings.Join(strings.Fields(read(t, "LICENSE")), " ")
		for _, want := range []string{
			"MIT License Copyright (c) ",
			"Permission is hereby granted, free of charge, to any person obtaining a copy of this software " +
				`and associated documentation files (the "Software"), to deal in the Software without restriction, ` +
				"including without limitation the rights to use, copy, modify, merge, publish, distribute, " +
				"sublicense, and/or sell copies of the Software, and to permit persons to whom the Software is " +
				"furnished to do so, subject to the following conditions:",
			"The above copyright notice and this permission notice shall be included in all copies or " +
				"substantial portions of the Software.",
			`THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING ` +
				"BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND " +
				"NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, " +
				"DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, " +
				"OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.",
		} {
			if !strings.Contains(licence, want) {
				t.Errorf("LICENSE does not hold %q", want)
			}
		}
	})
}
