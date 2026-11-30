package cmd

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"unicode/utf8"

	"go.yaml.in/yaml/v3"

	"github.com/superhuman-remote-worker/srw/cli/internal/exit"
)

// maxSkillFiles is the server's limit of files in one skill.
const maxSkillFiles = 100

// A skill entry on an expert may name a folder next to the manifest:
//
//	skills:
//	  - file: skills/interview-notes
//
// The server never reads a file, so the client reads the folder and sends it
// inline, the way kubectl create configmap --from-file and Kustomize's
// configMapGenerator turn files into data before anything reaches the
// cluster (knowledge-base/knowledge/features/expert_skills.md, R4):
//
//	skills:
//	  - inline:
//	      files:
//	        - path: SKILL.md
//	          content: ...
//
// Only a manifest that names a skill folder is parsed and written again
// (comments mostly survive, the layout may change). Every other manifest is
// still sent exactly as it was read.

// inlineSkillFolders rewrites the files that name skill folders. dirs holds
// the folder of each file, "" for standard input.
func inlineSkillFolders(files []manifestFile, dirs []string) ([]manifestFile, error) {
	out := make([]manifestFile, len(files))
	total := 0
	for index, file := range files {
		out[index] = file
		if strings.Contains(file.Source, "file") {
			rewritten, changed, err := inlineSkillFoldersIn(file, dirs[index])
			if err != nil {
				return nil, err
			}
			if changed {
				out[index] = rewritten
			}
		}
		total += len(out[index].Source)
	}
	if total > maxManifestBytes {
		return nil, exit.Usagef("the manifests exceed 1 MiB together once their skill folders are inlined; send them in several calls or make the skills smaller")
	}
	return out, nil
}

func inlineSkillFoldersIn(file manifestFile, dir string) (manifestFile, bool, error) {
	decoder := yaml.NewDecoder(strings.NewReader(file.Source))
	var documents []*yaml.Node
	for {
		var document yaml.Node
		err := decoder.Decode(&document)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			// The server reports a manifest it cannot read, with the file's
			// name and the place. Leave the text to it.
			return file, false, nil
		}
		documents = append(documents, &document)
	}
	changed := false
	for _, document := range documents {
		done, err := rewriteSkillEntries(document, dir, file.Name)
		if err != nil {
			return file, false, err
		}
		changed = changed || done
	}
	if !changed {
		return file, false, nil
	}
	var buffer bytes.Buffer
	encoder := yaml.NewEncoder(&buffer)
	encoder.SetIndent(2)
	for _, document := range documents {
		if err := encoder.Encode(document); err != nil {
			return file, false, exit.Usagef("%s: cannot write the inlined skill folders: %v", file.Name, err)
		}
	}
	if err := encoder.Close(); err != nil {
		return file, false, exit.Usagef("%s: cannot write the inlined skill folders: %v", file.Name, err)
	}
	// JSON is YAML; what is sent now is YAML either way.
	return manifestFile{Name: file.Name, Source: buffer.String(), Format: "yaml"}, true, nil
}

// rewriteSkillEntries walks a document and replaces every skills entry of
// the form {file: PATH, ...} with {inline: {files: [...]}, ...}.
func rewriteSkillEntries(node *yaml.Node, dir, name string) (bool, error) {
	changed := false
	switch node.Kind {
	case yaml.DocumentNode, yaml.SequenceNode:
		for _, child := range node.Content {
			done, err := rewriteSkillEntries(child, dir, name)
			if err != nil {
				return false, err
			}
			changed = changed || done
		}
	case yaml.MappingNode:
		for index := 0; index+1 < len(node.Content); index += 2 {
			key, value := node.Content[index], node.Content[index+1]
			if key.Value == "skills" && value.Kind == yaml.SequenceNode {
				for _, entry := range value.Content {
					done, err := inlineSkillEntry(entry, dir, name)
					if err != nil {
						return false, err
					}
					changed = changed || done
				}
			}
			done, err := rewriteSkillEntries(value, dir, name)
			if err != nil {
				return false, err
			}
			changed = changed || done
		}
	}
	return changed, nil
}

func inlineSkillEntry(entry *yaml.Node, dir, name string) (bool, error) {
	if entry.Kind != yaml.MappingNode {
		return false, nil
	}
	at := -1
	for index := 0; index+1 < len(entry.Content); index += 2 {
		switch entry.Content[index].Value {
		case "file":
			at = index
		case "$ref", "inline":
			// Not a folder entry; the server refuses two sources.
			return false, nil
		}
	}
	if at < 0 {
		return false, nil
	}
	value := entry.Content[at+1]
	if value.Kind != yaml.ScalarNode || value.Tag == "!!null" {
		return false, nil
	}
	if dir == "" {
		return false, exit.Usagef("%s names the skill folder %q; a manifest read from standard input has no folder to read it from, so give it with -f FILE", name, value.Value)
	}
	files, err := readSkillFolder(dir, value.Value, name)
	if err != nil {
		return false, err
	}
	list := &yaml.Node{Kind: yaml.SequenceNode, Tag: "!!seq"}
	for _, file := range files {
		content := &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: file.content}
		if strings.Contains(file.content, "\n") {
			content.Style = yaml.LiteralStyle
		}
		list.Content = append(list.Content, &yaml.Node{
			Kind: yaml.MappingNode,
			Tag:  "!!map",
			Content: []*yaml.Node{
				{Kind: yaml.ScalarNode, Tag: "!!str", Value: "path"},
				{Kind: yaml.ScalarNode, Tag: "!!str", Value: file.path},
				{Kind: yaml.ScalarNode, Tag: "!!str", Value: "content"},
				content,
			},
		})
	}
	entry.Content[at] = &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: "inline"}
	entry.Content[at+1] = &yaml.Node{
		Kind: yaml.MappingNode,
		Tag:  "!!map",
		Content: []*yaml.Node{
			{Kind: yaml.ScalarNode, Tag: "!!str", Value: "files"},
			list,
		},
	}
	return true, nil
}

type skillFile struct {
	path    string
	content string
}

// readSkillFolder reads a skill folder named relative to the manifest's
// folder. Like Kustomize's default, the folder may not leave the manifest's
// folder, by a path or by a link.
func readSkillFolder(dir, relative, name string) ([]skillFile, error) {
	cleaned := filepath.Clean(filepath.FromSlash(strings.TrimSpace(relative)))
	if relative == "" || filepath.IsAbs(cleaned) || cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, ".."+string(filepath.Separator)) {
		return nil, exit.Usagef("%s: the skill folder %q must be a path inside the manifest's folder", name, relative)
	}
	root, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return nil, exit.Usagef("%s: cannot read the manifest's folder: %v", name, unwrapPath(err))
	}
	folder, err := filepath.EvalSymlinks(filepath.Join(dir, cleaned))
	if err != nil {
		return nil, exit.Usagef("%s: cannot read the skill folder %q: %v", name, relative, unwrapPath(err))
	}
	if !within(root, folder) {
		return nil, exit.Usagef("%s: the skill folder %q leaves the manifest's folder", name, relative)
	}
	info, err := os.Stat(folder)
	if err != nil || !info.IsDir() {
		return nil, exit.Usagef("%s: %q is not a folder", name, relative)
	}
	var files []skillFile
	err = filepath.WalkDir(folder, func(current string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		base := entry.Name()
		if current != folder && (strings.HasPrefix(base, ".") || base == "__pycache__") {
			if entry.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if entry.IsDir() {
			return nil
		}
		resolved, err := filepath.EvalSymlinks(current)
		if err != nil {
			return err
		}
		if !within(folder, resolved) {
			return fmt.Errorf("%s leaves the skill folder", current)
		}
		if info, err := os.Stat(resolved); err != nil || !info.Mode().IsRegular() {
			return nil
		}
		data, err := readLimited(resolved)
		if err != nil {
			return err
		}
		if len(data) > maxManifestBytes {
			return fmt.Errorf("%s is larger than 1 MiB", current)
		}
		rel, err := filepath.Rel(folder, current)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if !utf8.Valid(data) {
			return fmt.Errorf("%s is not UTF-8 text; skills hold text files only", rel)
		}
		files = append(files, skillFile{path: rel, content: string(data)})
		if len(files) > maxSkillFiles {
			return fmt.Errorf("more than %d files; a skill holds at most %d", maxSkillFiles, maxSkillFiles)
		}
		return nil
	})
	if err != nil {
		return nil, exit.Usagef("%s: the skill folder %q: %v", name, relative, err)
	}
	sort.SliceStable(files, func(i, j int) bool {
		if files[i].path == "SKILL.md" || files[j].path == "SKILL.md" {
			return files[i].path == "SKILL.md"
		}
		return files[i].path < files[j].path
	})
	if len(files) == 0 || files[0].path != "SKILL.md" {
		return nil, exit.Usagef("%s: the skill folder %q has no SKILL.md", name, relative)
	}
	return files, nil
}

// within reports whether target is root or inside it.
func within(root, target string) bool {
	rel, err := filepath.Rel(root, target)
	if err != nil {
		return false
	}
	rel = filepath.ToSlash(rel)
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, "../") && !path.IsAbs(rel))
}
