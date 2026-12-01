import {describe, expect, it} from 'vitest';
import {
  filesToRecord,
  hasSkillMd,
  NEW_SKILL_TEMPLATE,
  recordToFiles,
  skillFilePathError,
  skillNameFromFiles,
} from './skill-editor.util';

describe('skill-editor.util', () => {
  it('round-trips files array <-> record', () => {
    const arr = [
      {path: 'SKILL.md', content: 'a'},
      {path: 'references/x.md', content: 'b'},
    ];
    expect(recordToFiles(filesToRecord(arr))).toEqual(arr);
  });

  it('recordToFiles always sorts SKILL.md first', () => {
    const rec = {'references/x.md': 'b', 'SKILL.md': 'a'};
    expect(recordToFiles(rec)[0].path).toBe('SKILL.md');
  });

  it('hasSkillMd detects the canonical file', () => {
    expect(hasSkillMd([{path: 'SKILL.md', content: 'x'}])).toBe(true);
    expect(hasSkillMd([{path: 'references/x.md', content: 'x'}])).toBe(false);
  });

  it('the new-skill template is a valid SKILL.md skeleton', () => {
    expect(NEW_SKILL_TEMPLATE).toContain('---');
    expect(NEW_SKILL_TEMPLATE).toContain('name:');
    expect(NEW_SKILL_TEMPLATE).toContain('description:');
  });

  it('skillFilePathError mirrors the server path rules and refuses a taken path', () => {
    const files = [{path: 'SKILL.md', content: ''}];
    expect(skillFilePathError('', files)).toBeNull();
    expect(skillFilePathError('references/guide.md', files)).toBeNull();
    expect(skillFilePathError('SKILL.md', files)).toBe('skills.filePathTaken');
    for (const bad of ['/abs.md', '../up.md', 'a/./b.md', 'a//b.md', 'dir/', 'a\\b.md', 'x.md ']) {
      expect(skillFilePathError(bad, files), bad).toBe('skills.filePathInvalid');
    }
  });

  it('skillNameFromFiles reads the frontmatter name, quotes allowed', () => {
    const md = (front: string) => [{path: 'SKILL.md', content: `---\n${front}\n---\nBody`}];
    expect(skillNameFromFiles(md('name: interview-notes\ndescription: d'))).toBe('interview-notes');
    expect(skillNameFromFiles(md('description: d\nname: "quoted_name"'))).toBe('quoted_name');
    expect(skillNameFromFiles([{path: 'SKILL.md', content: NEW_SKILL_TEMPLATE}])).toBe('my-skill');
  });

  it('skillNameFromFiles is null without SKILL.md, frontmatter or a valid name', () => {
    expect(skillNameFromFiles([])).toBeNull();
    expect(skillNameFromFiles([{path: 'SKILL.md', content: 'name: x'}])).toBeNull();
    expect(skillNameFromFiles([{path: 'SKILL.md', content: '---\ndescription: d\n---\n'}])).toBeNull();
    expect(skillNameFromFiles([{path: 'SKILL.md', content: '---\nname: Not A Slug\n---\n'}])).toBeNull();
  });
});
