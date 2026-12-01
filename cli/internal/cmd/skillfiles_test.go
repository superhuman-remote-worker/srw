package cmd

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"

	"github.com/superhuman-remote-worker/srw/cli/internal/exit"
)

// A skills entry {file: PATH} is read next to the manifest and sent inline
// (knowledge-base/knowledge/features/expert_skills.md, R4).

const skillMD = "---\nname: interview-notes\ndescription: Turns transcripts into notes.\n---\nBody line one.\nBody line two.\n"

const expertWithSkillFolder = `# The reviewer expert
apiVersion: srw/v1alpha1
kind: Expert
metadata:
  name: reviewer
spec:
  runtime:
    adapter: srw/v1
    config:
      config:
        skills:
          - $ref: code-review
          - file: skills/interview-notes
            trigger: phase_start:tactical
`

func writeTree(t *testing.T, root string, files map[string]string) {
	t.Helper()
	for name, content := range files {
		path := filepath.Join(root, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func sentSkills(t *testing.T, source string) []any {
	t.Helper()
	var document map[string]any
	if err := yaml.Unmarshal([]byte(source), &document); err != nil {
		t.Fatalf("the sent text is not YAML: %v\n%s", err, source)
	}
	spec := document["spec"].(map[string]any)
	runtime := spec["runtime"].(map[string]any)
	config := runtime["config"].(map[string]any)["config"].(map[string]any)
	return config["skills"].([]any)
}

func TestASkillFolderIsSentInline(t *testing.T) {
	h := newHarness(t)
	h.login()
	sent := h.record("POST /api/manifests/validate", 200, map[string]any{"valid": true, "documents": []any{}})
	dir := t.TempDir()
	writeTree(t, dir, map[string]string{
		"expert.yaml":                                  expertWithSkillFolder,
		"skills/interview-notes/SKILL.md":              skillMD,
		"skills/interview-notes/references/a.md":       "reference",
		"skills/interview-notes/.DS_Store":             "junk",
		"skills/interview-notes/__pycache__/x.pyc.txt": "junk",
	})
	if _, errOut, code := h.run("", "validate", "-f", filepath.Join(dir, "expert.yaml")); code != 0 {
		t.Fatal(errOut)
	}
	body := (*sent)[0]
	if body["format"] != "yaml" {
		t.Errorf("format: %v", body["format"])
	}
	source := body["source"].(string)
	if strings.Contains(source, "file: skills/") {
		t.Errorf("the file entry is still there:\n%s", source)
	}
	if !strings.Contains(source, "# The reviewer expert") {
		t.Errorf("the comment is gone:\n%s", source)
	}
	skills := sentSkills(t, source)
	if skills[0].(map[string]any)["$ref"] != "code-review" {
		t.Errorf("the first entry changed: %v", skills[0])
	}
	entry := skills[1].(map[string]any)
	if entry["trigger"] != "phase_start:tactical" || entry["file"] != nil {
		t.Errorf("the binding is kept and the file key goes: %v", entry)
	}
	files := entry["inline"].(map[string]any)["files"].([]any)
	if len(files) != 2 {
		t.Fatalf("hidden files and __pycache__ are skipped: %v", files)
	}
	first, second := files[0].(map[string]any), files[1].(map[string]any)
	if first["path"] != "SKILL.md" || first["content"] != skillMD {
		t.Errorf("SKILL.md first, text exact: %v", first)
	}
	if second["path"] != "references/a.md" || second["content"] != "reference" {
		t.Errorf("references: %v", second)
	}
}

func TestAJSONManifestWithAFolderIsSentAsYAML(t *testing.T) {
	h := newHarness(t)
	h.login()
	sent := h.record("POST /api/manifests/validate", 200, map[string]any{"valid": true, "documents": []any{}})
	dir := t.TempDir()
	writeTree(t, dir, map[string]string{
		"expert.json": `{"apiVersion": "srw/v1alpha1", "kind": "Expert", "metadata": {"name": "r"},
		  "spec": {"runtime": {"adapter": "srw/v1", "config": {"config": {"skills": [{"file": "s"}]}}}}}`,
		"s/SKILL.md": skillMD,
	})
	if _, errOut, code := h.run("", "validate", "-f", filepath.Join(dir, "expert.json")); code != 0 {
		t.Fatal(errOut)
	}
	body := (*sent)[0]
	if body["format"] != "yaml" {
		t.Errorf("format: %v", body["format"])
	}
	if files := sentSkills(t, body["source"].(string))[0].(map[string]any)["inline"]; files == nil {
		t.Errorf("not inlined: %v", body["source"])
	}
}

func TestAManifestWithoutFoldersIsUntouched(t *testing.T) {
	h := newHarness(t)
	h.login()
	sent := h.record("POST /api/manifests/validate", 200, map[string]any{"valid": true, "documents": []any{}})
	text := "# keep me\napiVersion: srw/v1alpha1\nkind: Expert\nmetadata: {name: r}\nspec:\n  description: a file of notes\n"
	file := manifestFileIn(t, "a.yaml", text)
	if _, errOut, code := h.run("", "validate", "-f", file); code != 0 {
		t.Fatal(errOut)
	}
	if (*sent)[0]["source"] != text {
		t.Errorf("changed: %q", (*sent)[0]["source"])
	}
}

func TestSkillFolderRules(t *testing.T) {
	h := newHarness(t)
	h.login()
	h.record("POST /api/manifests/validate", 200, map[string]any{})
	manifest := func(path string) string {
		return strings.Replace(expertWithSkillFolder, "skills/interview-notes", path, 1)
	}
	outside := t.TempDir()
	writeTree(t, outside, map[string]string{"x/SKILL.md": skillMD})
	dir := t.TempDir()
	writeTree(t, dir, map[string]string{
		"leaves.yaml":      manifest("../x"),
		"absolute.yaml":    manifest(filepath.Join(outside, "x")),
		"missing.yaml":     manifest("skills/none"),
		"no-skill-md.yaml": manifest("empty"),
		"empty/notes.md":   "no SKILL.md here",
		"binary.yaml":      manifest("bin"),
		"bin/SKILL.md":     skillMD,
		"bin/logo.png":     "\xff\xfe\x00",
		"link.yaml":        manifest("link"),
	})
	if err := os.Symlink(filepath.Join(outside, "x"), filepath.Join(dir, "link")); err != nil {
		t.Fatal(err)
	}
	for name, args := range map[string][]string{
		"a path that leaves the folder": {"validate", "-f", filepath.Join(dir, "leaves.yaml")},
		"an absolute path":              {"validate", "-f", filepath.Join(dir, "absolute.yaml")},
		"a missing folder":              {"validate", "-f", filepath.Join(dir, "missing.yaml")},
		"a folder without SKILL.md":     {"validate", "-f", filepath.Join(dir, "no-skill-md.yaml")},
		"a binary file":                 {"validate", "-f", filepath.Join(dir, "binary.yaml")},
		"a link out of the folder":      {"validate", "-f", filepath.Join(dir, "link.yaml")},
	} {
		before := len(h.requests)
		if _, errOut, code := h.run("", args...); code != exit.Usage || len(h.requests) != before {
			t.Errorf("%s: code %d, requests %d, %s", name, code, len(h.requests)-before, errOut)
		}
	}
	// Standard input has no folder to read from.
	before := len(h.requests)
	if _, errOut, code := h.run(expertWithSkillFolder, "validate", "-f", "-"); code != exit.Usage || len(h.requests) != before || !strings.Contains(errOut, "standard input") {
		t.Errorf("stdin: code %d, %s", code, errOut)
	}
}
