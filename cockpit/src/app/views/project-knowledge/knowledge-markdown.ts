import {Injectable, inject} from '@angular/core';
import {Marked, MarkedExtension} from 'marked';
import {MARKED_EXTENSIONS, MarkdownService} from 'ngx-markdown';
import {KnowledgeTarget} from '../../core/models/knowledge.model';
import {sanitizeMarkdownHtml} from '../../core/markdown/markdown-sanitizer';

export type KnowledgeReference = Pick<KnowledgeTarget, 'ref' | 'markdown' | 'embed'> & {
  label: string;
  width?: number;
  fragment?: string;
};

function localRef(address: string): string {
  const ref = address.split('#', 1)[0].trim();
  return /^(?:[a-z][a-z0-9+.-]*:|\/\/)/i.test(ref) ? '' : ref;
}

function escapeText(text: string): string {
  return text.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
}

/** Keep addresses out of attributes. Each marker indexes this render's tokens. */
function knowledgeExtension(references: KnowledgeReference[]): MarkedExtension {
  function marker(reference: KnowledgeReference, fallback: string): string {
    if (reference.embed) {
      const size = (reference.markdown ? /\|(\d+)$/ : /(?:^|\|)(\d+)$/).exec(reference.label);
      const width = Number(size?.[1]);
      if (size && Number.isSafeInteger(width) && width > 0) {
        reference.width = width;
        reference.label = reference.label.slice(0, size.index);
      }
    }
    const index = references.push(reference) - 1;
    return `<span data-kb-ref="${index}">${fallback}</span>`;
  }

  return {
    renderer: {
      image({href, text}) {
        const ref = localRef(href);
        if (!ref) return false;
        return marker({ref, markdown: true, embed: true, label: text}, escapeText(href));
      },
      link({href, text, tokens}) {
        const ref = localRef(href);
        if (!ref && !href.startsWith('#')) return false;
        const fragment = href.split('#').slice(1).join('#');
        return marker({ref, fragment, markdown: true, embed: false, label: text},
          this.parser.parseInline(tokens) || escapeText(href));
      },
    },
    extensions: [{
      name: 'knowledgeWikiLink',
      level: 'inline',
      start(src) {
        const start = src.search(/!?\[\[/);
        return start < 0 ? undefined : start;
      },
      tokenizer(src) {
        const match = /^(!?)\[\[([^\[\]\n|]+?)(?:\\?\|([^\[\]\n]*))?\]\](?!\()/.exec(src);
        if (!match) return;
        const ref = localRef(match[2]);
        if (!ref && !match[2].trim().startsWith('#')) return;
        const fragment = match[2].split('#').slice(1).join('#');
        return {
          type: 'knowledgeWikiLink', raw: match[0],
          ref, fragment, embed: !!match[1], label: match[3] ?? '',
        };
      },
      renderer(token) {
        const {ref, fragment, embed, label} = token;
        return marker({ref, fragment, embed, label, markdown: false}, escapeText(token.raw));
      },
    }],
  };
}

export function localReferences(text: string, extensions: MarkedExtension[] = []): Set<string> {
  const references: KnowledgeReference[] = [];
  new Marked(...extensions, knowledgeExtension(references)).parse(text, {async: false, gfm: true, breaks: true});
  return new Set(references.map(link => link.ref).filter(Boolean));
}

/** Mark each occurrence in a copy. Only a parsed destination can select a source offset. */
export function renameReference(body: string, from: string, to: string, extensions: MarkedExtension[]): string {
  if (from === to) return body;
  let prefix = 'kb-ref-';
  while (body.includes(prefix)) prefix += '-';
  const tag = (_: string, offset: number) => prefix + offset;
  const destinations = localReferences(body.replaceAll(from, tag), extensions);
  return body.replaceAll(from, (text, offset) => destinations.has(tag(text, offset)) ? to : text);
}

/** A local Marked instance keeps wiki syntax and relative paths out of chat. */
@Injectable()
export class KnowledgeMarkdownService extends MarkdownService {
  readonly references: KnowledgeReference[] = [];
  private readonly parser = new Marked(
    ...inject<MarkedExtension[]>(MARKED_EXTENSIONS),
    knowledgeExtension(this.references),
  );

  override parse(markdown: string): string {
    this.references.length = 0;
    const {gfm, breaks} = this.options;
    return sanitizeMarkdownHtml(this.parser.parse(markdown, {gfm, breaks, async: false}));
  }
}

function decoded(ref: string): string {
  const text = ref.replace(/&amp;/g, '&');
  try {
    return decodeURI(text);
  } catch {
    return text;
  }
}

/** Prefer a literal spelling. Two distinct files may have the same decoded name. */
export function indexKnowledgeTargets(targets: KnowledgeTarget[]) {
  const exact = new Map<string, KnowledgeTarget>();
  const normalized = new Map<string, KnowledgeTarget | null>();
  const key = ({markdown, embed}: KnowledgeReference | KnowledgeTarget, ref: string) =>
    `${markdown}:${embed}:${ref}`;
  for (const target of targets) {
    exact.set(key(target, target.ref), target);
    const alias = key(target, decoded(target.ref));
    normalized.set(alias, normalized.has(alias) ? null : target);
  }
  return (reference: KnowledgeReference) =>
    exact.get(key(reference, reference.ref)) ?? normalized.get(key(reference, decoded(reference.ref)));
}
