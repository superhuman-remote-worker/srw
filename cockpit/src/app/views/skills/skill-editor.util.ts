export interface SkillFile {
  path: string;
  content: string;
}

export const NEW_SKILL_TEMPLATE = `---
name: my-skill
description: Use when ... (third person; state when to use it).
---

# My Skill

## Overview
What this is, in one or two sentences.

## Steps
1. ...
`;

/** Array form (editor state) -> record form (API payload). */
export function filesToRecord(files: SkillFile[]): Record<string, string> {
  const out: Record<string, string> = {};
  for (const f of files) out[f.path] = f.content;
  return out;
}

/** Record form -> array form, SKILL.md first then the rest alphabetically. */
export function recordToFiles(rec: Record<string, string>): SkillFile[] {
  return Object.keys(rec)
    .sort((a, b) =>
      a === 'SKILL.md' ? -1 : b === 'SKILL.md' ? 1 : a.localeCompare(b),
    )
    .map((path) => ({path, content: rec[path]}));
}

export function hasSkillMd(files: SkillFile[]): boolean {
  return files.some((f) => f.path === 'SKILL.md');
}

/** A skill name (`skill_format._NAME_RE` on the server). */
export const SKILL_NAME_PATTERN = /^[a-z][a-z0-9_-]*$/;

/**
 * Why a new file path cannot be added, as an i18n key, or null when it can.
 * The client mirror of `validate_skill_path` (src/shared/runtime/core/
 * skill_format.py): relative, no `.`/`..`/empty segment, no backslash, no
 * trailing slash — plus "not already in the skill". An empty path is not an
 * error; it simply cannot be added yet.
 */
export function skillFilePathError(path: string, files: readonly SkillFile[]): string | null {
  if (!path) return null;
  if (
    path.trim() !== path ||
    path.startsWith('/') ||
    path.endsWith('/') ||
    path.includes('\\') ||
    path.split('/').some((seg) => seg === '' || seg === '.' || seg === '..')
  ) {
    return 'skills.filePathInvalid';
  }
  if (files.some((f) => f.path === path)) return 'skills.filePathTaken';
  return null;
}

/**
 * The `name` in a SKILL.md frontmatter, or null when there is no frontmatter,
 * no name, or the name is not a valid skill name. A light read for the editor
 * (the line `name: x`, quotes allowed); the server parses the YAML on save.
 */
export function skillNameFromFiles(files: readonly SkillFile[]): string | null {
  const md = files.find((f) => f.path === 'SKILL.md')?.content;
  if (md === undefined) return null;
  const front = /^---\r?\n([\s\S]*?)\r?\n---/.exec(md);
  if (!front) return null;
  const line = /^name:[ \t]*(.*?)[ \t]*$/m.exec(front[1]);
  if (!line) return null;
  const name = line[1].replace(/^(['"])(.*)\1$/, '$2').trim();
  return SKILL_NAME_PATTERN.test(name) ? name : null;
}
