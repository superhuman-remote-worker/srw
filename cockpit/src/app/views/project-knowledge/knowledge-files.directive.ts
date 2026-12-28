import {
  ComponentRef, Directive, ElementRef, Input, OnChanges, OnDestroy, SimpleChanges,
  ViewContainerRef, inject, signal,
} from '@angular/core';
import {MarkdownComponent, MarkdownService} from 'ngx-markdown';
import {EMPTY, Subject, Subscription, catchError, map, mergeMap, of, tap} from 'rxjs';
import {KnowledgeMarkdownService, indexKnowledgeTargets} from './knowledge-markdown';
import {Note} from '../../core/models/knowledge.model';
import {KnowledgeService} from '../../core/services/knowledge.service';
import {Preview, previewLookup} from './draft-files';
import {KnowledgeFile} from './knowledge-file';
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
  @Input() knowledgeNote!: Pick<Note, 'id' | 'body'> & {path?: string; draftPreview?: Preview};
  readonly unavailable = signal(false);

  private readonly api = inject(KnowledgeService);
  private readonly parser = inject(KnowledgeMarkdownService);
  private readonly markdown = inject(MarkdownComponent, {self: true});
  private readonly host = inject<ElementRef<HTMLElement>>(ElementRef).nativeElement;
  private readonly views = inject(ViewContainerRef);
  private readonly ready = this.markdown.ready.subscribe(() => this.render());
  private readonly files = new Map<string, KnowledgeFile>();
  private readonly queue = new Subject<KnowledgeFile>();
  private readonly pictures = new Map<Element, KnowledgeFile>();
  private observer?: IntersectionObserver;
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
    this.observer?.disconnect();
    this.pictures.clear();
    this.views.clear();
    for (const file of this.files.values()) file.dispose();
    this.files.clear();
  }

  private render(): void {
    this.clear();
    this.unavailable.set(false);
    this.requests = new Subscription();
    this.requests.add(this.queue.pipe(
      mergeMap(file => this.api.file(this.projectId, file.path).pipe(
        tap(blob => file.received(blob)),
        catchError(error => {
          file.failed(error.status === 404);
          return EMPTY;
        }),
      ), 3),
    ).subscribe());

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
      cards.push(card);
    }
    if (cards.length) this.resolve(cards);
  }

  private resolve(cards: ComponentRef<KnowledgeFileComponent>[]): void {
    for (const card of cards) card.instance.file.state.set('loading');
    const {id, draftPreview: preview} = this.knowledgeNote;
    const resolve = preview ? previewLookup(preview) : null;
    const targets = id ? this.api.targets(this.projectId, id) : of([]);
    this.requests.add(targets
      .pipe(map(indexKnowledgeTargets))
      .subscribe({
        next: lookup => {
          for (const card of cards) {
            const ref = card.instance.reference;
            const candidate = resolve?.(ref.ref);
            const local = candidate?.local;
            const saved = lookup(ref);
            const target = local || !saved?.kind ? candidate : saved;
            if (target?.kind === 'note' && target.id) {
              card.setInput('link', {project: this.projectId, id: target.id});
              continue;
            }
            if (target?.kind !== 'file' || !target.path) {
              card.instance.file.state.set('missing');
              continue;
            }

            const file = this.files.get(target.path) ??
              new KnowledgeFile(target.path, item => this.queue.next(item));
            this.files.set(file.path, file);
            card.setInput('file', file);
            if (local && file.state() === 'idle') file.received(local);
            if (ref.embed && !local) this.observe(card.location.nativeElement, file);
          }
        },
        error: () => {
          this.unavailable.set(!this.filesSupported);
          for (const card of cards) card.instance.file.state.set(this.filesSupported ? 'failed' : 'unavailable');
        },
      }));
  }

  private observe(element: HTMLElement, file: KnowledgeFile): void {
    if (typeof IntersectionObserver === 'undefined') {
      if (file.state() === 'idle') file.load();
      return;
    }
    this.observer ??= new IntersectionObserver(entries => {
      for (const entry of entries) {
        const picture = this.pictures.get(entry.target);
        if (!entry.isIntersecting || !picture) continue;
        this.observer?.unobserve(entry.target);
        this.pictures.delete(entry.target);
        if (picture.state() === 'idle') picture.load();
      }
    }, {root: this.host.closest('app-project-detail-page'), rootMargin: '300px 0px'});
    this.pictures.set(element, file);
    this.observer.observe(element);
  }
}
