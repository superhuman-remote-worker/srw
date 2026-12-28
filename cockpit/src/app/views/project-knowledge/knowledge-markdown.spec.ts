import {TestBed} from '@angular/core/testing';
import {afterEach, beforeEach, describe, expect, it} from 'vitest';
import {MARKED_EXTENSIONS, MARKED_OPTIONS, MarkdownService, SANITIZE, provideMarkdown} from 'ngx-markdown';
import {KnowledgeTarget} from '../../core/models/knowledge.model';
import {citationExtension} from '../../core/markdown/citation-extension';
import {externalImageExtension} from '../../core/markdown/external-image-extension';
import {KnowledgeMarkdownService, indexKnowledgeTargets} from './knowledge-markdown';
import {markdownLinkExtension} from '../../core/markdown/link-extension';
import {sanitizeMarkdownHtml} from '../../core/markdown/markdown-sanitizer';
import {mathExtension} from '../../core/markdown/math-extension';

describe('Knowledge Markdown', () => {
  let notes: KnowledgeMarkdownService;

  beforeEach(() => {
    TestBed.configureTestingModule({
      providers: [
        KnowledgeMarkdownService,
        provideMarkdown({
          markedOptions: {provide: MARKED_OPTIONS, useValue: {gfm: true, breaks: true}},
          markedExtensions: [
            externalImageExtension(), markdownLinkExtension(), citationExtension(), mathExtension(),
          ].map(useValue => ({provide: MARKED_EXTENSIONS, multi: true, useValue})),
          sanitize: {provide: SANITIZE, useValue: sanitizeMarkdownHtml},
        }),
      ],
    });
    notes = TestBed.inject(KnowledgeMarkdownService);
  });

  afterEach(() => TestBed.resetTestingModule());

  it('keeps chat prose, code, tables, links and image placeholders unchanged', async () => {
    const chat = TestBed.inject(MarkdownService);
    const text = [
      'Here ![[x]] and [[1, 2], [3]].',
      '`![[x]] [[1, 2], [3]]`',
      '~~~\n![[x]] [[1, 2], [3]]\n~~~',
      '| Matrix | Picture |\n|---|---|\n| [[1, 2], [3]] | ![[x]] |',
      '[Report](../report.pdf) [List](list.pdf) ![Soup](soup.png)',
    ].join('\n\n');
    const before = await chat.parse(text);
    const html = notes.parse(text);
    expect(html.match(/data-kb-ref=/g)).toHaveLength(5);
    expect(html).toContain('<code>![[x]] [[1, 2], [3]]</code>');
    expect(await chat.parse(text)).toBe(before);
    expect(before).not.toContain('data-kb-ref');
    const doc = new DOMParser().parseFromString(before, 'text/html');
    expect(doc.querySelector('p')?.textContent).toBe('Here ![[x]] and [[1, 2], [3]].');
    expect(Array.from(doc.querySelectorAll('td'), td => td.textContent))
      .toEqual(['[[1, 2], [3]]', '![[x]]']);
    expect(doc.querySelectorAll('.citation-ref')).toHaveLength(2);
    expect(before).toContain('workspace-file-link');
    expect(before).toContain('external-image-placeholder');
    expect(before).not.toContain('../report.pdf');
  });

  it('keeps local destinations and labels apart without emitting active content', () => {
    const html = notes.parse([
      '![Bowl|300](<../Bö wl &amp; salt.png#page=3> "Soup")',
      '![[bowl.png|230]] and [[recipe.pdf#page=3|Recipe]]',
      '[Report](../a%20b.pdf#page=3)',
      '![Outside](https://images.example/bowl.png)',
      '<img src="https://images.example/raw.png"> ![[<img src=x>|<b>]]',
      '[Section](#heading) [Web](https://example.test/)',
    ].join('\n\n'));
    expect(html).not.toMatch(/<img|<b>|onerror=/);
    expect(html).toContain('external-image-placeholder');
    expect(html).toContain('href="https://example.test/"');
    expect(notes.references).toEqual([
      {ref: '../Bö wl &amp; salt.png', markdown: true, embed: true, label: 'Bowl', width: 300},
      {ref: 'bowl.png', fragment: '', markdown: false, embed: true, label: '', width: 230},
      {ref: 'recipe.pdf', fragment: 'page=3', markdown: false, embed: false, label: 'Recipe'},
      {ref: '../a%20b.pdf', fragment: 'page=3', markdown: true, embed: false, label: 'Report'},
      {ref: '<img src=x>', fragment: '', markdown: false, embed: true, label: '<b>'},
      {ref: '', fragment: 'heading', markdown: true, embed: false, label: 'Section'},
    ]);
  });

  it('matches exact refs first and refuses ambiguous aliases or the wrong form', () => {
    const target = (ref: string, markdown = true, embed = true): KnowledgeTarget => ({
      ref, markdown, embed, path: 'knowledge/' + ref, kind: 'file', id: null, version: 'v', size: 2,
    });
    const first = target('Süße & salty.png');
    const second = target('S%C3%BC%C3%9Fe%20&%20salty.png');
    const wiki = target(first.ref, false);
    const link = target(first.ref, true, false);
    const ref = {ref: 'Süße%20&amp;%20salty.png', markdown: true, embed: true, label: ''};
    expect(indexKnowledgeTargets([first])(ref)).toBe(first);
    const lookup = indexKnowledgeTargets([second, first, wiki, link]);
    expect(lookup(ref)).toBeNull();
    expect(lookup({...ref, ref: first.ref})).toBe(first);
    expect(lookup({...ref, ref: second.ref})).toBe(second);
    expect(lookup({...ref, markdown: false})).toBe(wiki);
    expect(lookup({...ref, embed: false})).toBe(link);
    expect(lookup({...ref, markdown: false, embed: false})).toBeUndefined();
  });
});
