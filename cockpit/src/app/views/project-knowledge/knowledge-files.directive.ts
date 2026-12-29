import {
  ComponentRef, Directive, ElementRef, Input, OnChanges, OnDestroy, SimpleChanges,
  ViewContainerRef, inject, signal,
} from '@angular/core';
import {MarkdownComponent, MarkdownService} from 'ngx-markdown';
import {Subscription, map, of} from 'rxjs';
import {KnowledgeMarkdownService, indexKnowledgeTargets} from './knowledge-markdown';
import {Note} from '../../core/models/knowledge.model';
import {newRequestId} from '../../core/util/request-id';
import {KnowledgeService} from '../../core/services/knowledge.service';
import {Preview, previewLookup} from './draft-files';
import {KnowledgeFile, KnowledgeFileQueue} from './knowledge-file';
import {KnowledgeFileComponent} from './knowledge-file.component';

@Directive({
  selector: 'markdown[appKnowledgeFiles]',
  exportAs: 'appKnowledgeFiles',
  providers: [
    KnowledgeMarkdownService,
    {provide: MarkdownService, useExisting: KnowledgeMarkdownService},
  ],
})
export class KnowledgeFilesDirective implements OnChanges, OnDestroy {
  @Input('appKnowledgeFiles') projectId!: string;
  @Input() filesSupported = true;
  @Input() knowledgeNote!: Pick<Note, 'id' | 'body'> & Partial<Pick<Note, 'path' | 'version' | 'index'>> & {draftPreview?: Preview};
  readonly unavailable = signal(false);

  private readonly api = inject(KnowledgeService);
  private readonly parser = inject(KnowledgeMarkdownService);
  private readonly markdown = inject(MarkdownComponent, {self: true});
  private readonly host = inject<ElementRef<HTMLElement>>(ElementRef).nativeElement;
  private readonly views = inject(ViewContainerRef);
  private readonly ready = this.markdown.ready.subscribe(() => this.render());
  private files!: KnowledgeFileQueue;
  private readonly headings = new Map<string, HTMLElement>();
  private requests = new Subscription();

  ngOnChanges(changes: SimpleChanges): void {
    // Equal text in two different folders can point to different files.
    const previous = changes['knowledgeNote']?.previousValue;
    const note = this.knowledgeNote;
    if (previous?.body === note.body && (previous.id !== note.id || previous.path !== note.path ||
        previous.draftPreview !== note.draftPreview || changes['projectId'])) {
      this.markdown.loadContent();
    }
  }

  ngOnDestroy(): void {
    this.ready.unsubscribe();
    this.clear();
  }

  private clear(): void {
    this.requests.unsubscribe();
    this.files?.dispose();
    this.headings.clear();
    this.views.clear();
  }

  private render(): void {
    this.clear();
    this.unavailable.set(false);
    this.requests = new Subscription();
    this.files = new KnowledgeFileQueue(this.api, this.projectId, {
      root: this.host.closest('app-project-detail-page'), rootMargin: '300px 0px',
    });

    for (const heading of this.host.querySelectorAll<HTMLElement>('h1, h2, h3, h4, h5, h6')) {
      heading.id = 'kb-heading-' + newRequestId();
      heading.tabIndex = -1;
      const title = headingKey(heading.textContent ?? '');
      if (!this.headings.has(title)) this.headings.set(title, heading);
    }

    const cards: ComponentRef<KnowledgeFileComponent>[] = [];
    for (const marker of this.host.querySelectorAll<HTMLElement>('span[data-kb-ref]')) {
      const ref = this.parser.references[Number(marker.dataset['kbRef'])];
      if (!ref || marker.closest('pre, code')) continue;
      const label = ref.markdown && !ref.embed ? marker.textContent : ref.label;
      const card = this.views.createComponent(KnowledgeFileComponent, {
        projectableNodes: [Array.from(marker.childNodes)],
      });
      card.setInput('reference', {...ref, label});
      card.setInput('file', new KnowledgeFile('', () => this.resolve(cards)));
      marker.replaceWith(card.location.nativeElement);
      if (!ref.ref || (ref.fragment && ref.ref === this.knowledgeNote.id)) this.anchor(card);
      else cards.push(card);
    }
    if (cards.length) this.resolve(cards);
  }

  private anchor(card: ComponentRef<KnowledgeFileComponent>) {
    const ref = card.instance.reference;
    let text = ref.fragment ?? '';
    try { text = decodeURIComponent(text); } catch { /* Literal percent sign. */ }
    const element = this.headings.get(headingKey(text));
    if (element) {
      const url = new URL(this.host.ownerDocument.location.href);
      url.hash = element.id;
      card.setInput('heading', {element, href: url.href});
    } else {
      card.setInput('reference', {...ref, label: ref.label || text || '#'});
      card.instance.file.state.set('unavailable');
    }
  }

  private resolve(cards: ComponentRef<KnowledgeFileComponent>[]): void {
    for (const card of cards) card.instance.file.state.set('loading');
    const {id, draftPreview: preview} = this.knowledgeNote;
    const resolve = preview ? previewLookup(preview) : null;
    const targets = id ? this.api.targets(this.projectId, id, this.knowledgeNote) : of([]);
    this.requests.add(targets
      .pipe(map(rows => rows && indexKnowledgeTargets(rows)))
      .subscribe({
        next: lookup => {
          for (const card of cards) {
            const ref = card.instance.reference;
            const candidate = resolve?.(ref.ref);
            const local = candidate?.local;
            if (!lookup && !candidate) {
              card.instance.file.state.set('unavailable');
              continue;
            }
            const saved = lookup?.(ref);
            const target = local || !saved?.kind ? candidate : saved;
            if (target?.kind === 'note' && target.id) {
              if (ref.fragment && target.id === id) this.anchor(card);
              else card.setInput('link', {project: this.projectId, id: target.id});
              continue;
            }
            if (target?.kind !== 'file' || !target.path) {
              card.instance.file.state.set('missing');
              continue;
            }

            const file = this.files.get(target.path);
            if (ref.embed && !preview) card.setInput('project', this.projectId);
            card.setInput('file', file);
            if (local && file.state() === 'idle') file.received(local);
            if (ref.embed && !local) this.files.observe(card.location.nativeElement, file);
          }
        },
        error: () => {
          this.unavailable.set(!this.filesSupported);
          const retry = this.filesSupported && this.knowledgeNote.index?.text !== 'pending';
          for (const card of cards) card.instance.file.state.set(retry ? 'failed' : 'unavailable');
        },
      }));
  }
}

function headingKey(text: string) {
  return text.normalize('NFC').trim().toLowerCase().replace(/\s+/g, '-');
}
