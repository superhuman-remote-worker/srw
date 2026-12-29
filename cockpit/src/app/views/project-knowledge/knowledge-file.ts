import {signal} from '@angular/core';
import {EMPTY, Subject, Subscription, catchError, mergeMap, tap} from 'rxjs';
import {FileEntry} from '../../core/models/knowledge.model';
import {KnowledgeService} from '../../core/services/knowledge.service';
import {rasterImageType} from '../../ui/external-image';

type FileState = 'idle' | 'loading' | 'missing' | 'failed' | 'unsupported' | 'unavailable' | 'ready';

export function canPreview(entry: FileEntry): boolean {
  if (entry.size == null || entry.size > 25 * 1024 * 1024) return false;
  // Older file lists only give a path. The response type is checked again before display.
  const extension = entry.path.split('.').pop()!.toLowerCase();
  return !!rasterImageType(entry.media_type ?? 'image/' + (extension === 'jpg' ? 'jpeg' : extension));
}

export class KnowledgeFile {
  readonly state = signal<FileState>('idle');
  readonly name: string;
  url?: string;
  private attachment?: Blob;
  private downloadUrl?: string;
  private saveWhenReady = false;

  constructor(readonly path: string, private readonly request: (file: KnowledgeFile) => void) {
    this.name = path.split('/').pop()!;
  }

  load(): void {
    if (this.state() === 'loading' || this.url || this.attachment) return;
    this.state.set('loading');
    this.request(this);
  }

  received(blob: Blob): void {
    const type = rasterImageType(blob.type);
    if (type) {
      if (!blob.size) return this.failed();
      this.url = URL.createObjectURL(new Blob([blob], {type}));
      this.state.set('ready');
    } else {
      this.attachment = new Blob([blob], {type: 'application/octet-stream'});
      this.state.set('unsupported');
    }
    if (this.saveWhenReady) this.download();
  }

  failed(missing = false): void {
    this.dispose();
    this.state.set(missing ? 'missing' : 'failed');
  }

  download(): void {
    if (this.attachment) this.downloadUrl ??= URL.createObjectURL(this.attachment);
    const url = this.url ?? this.downloadUrl;
    this.saveWhenReady = !url;
    if (!url) return this.load();

    const link = document.createElement('a');
    link.href = url;
    link.download = this.name;
    link.click();
  }

  dispose(): void {
    if (this.url) URL.revokeObjectURL(this.url);
    if (this.downloadUrl) URL.revokeObjectURL(this.downloadUrl);
    this.url = undefined;
    this.downloadUrl = undefined;
    this.attachment = undefined;
    this.saveWhenReady = false;
  }
}

/** All occurrences of a path in a view share the request and its result. */
export class KnowledgeFileQueue {
  private readonly files = new Map<string, KnowledgeFile>();
  private readonly queue = new Subject<KnowledgeFile | Element>();
  private readonly pictures = new Map<Element, KnowledgeFile>();
  private readonly visible = new Set<Element>();
  private readonly requests: Subscription;
  private observer?: IntersectionObserver;

  constructor(api: KnowledgeService, projectId: string, private readonly options?: IntersectionObserverInit) {
    this.requests = this.queue.pipe(
      mergeMap(item => {
        const file = item instanceof KnowledgeFile ? item : this.startPreview(item);
        if (!file) return EMPTY;
        return api.file(projectId, file.path).pipe(
          tap(blob => file.received(blob)),
          catchError(error => {
            file.failed(error.status === 404);
            return EMPTY;
          }),
        );
      }, 3),
    ).subscribe();
  }

  get size() { return this.files.size; }

  get(path: string) {
    const file = this.files.get(path) ?? new KnowledgeFile(path, item => this.queue.next(item));
    this.files.set(path, file);
    return file;
  }

  dispose() {
    this.requests.unsubscribe();
    this.observer?.disconnect();
    this.pictures.clear();
    this.visible.clear();
    for (const file of this.files.values()) file.dispose();
    this.files.clear();
  }

  observe(element: HTMLElement, file: KnowledgeFile): void {
    if (typeof IntersectionObserver === 'undefined') {
      if (file.state() === 'idle') file.load();
      return;
    }
    this.observer ??= new IntersectionObserver(entries => {
      for (const {target, isIntersecting} of entries) {
        if (!isIntersecting) this.visible.delete(target);
        else if (this.pictures.has(target)) {
          this.visible.add(target);
          this.queue.next(target);
        }
      }
    }, this.options);
    this.pictures.set(element, file);
    this.observer.observe(element);
  }

  private startPreview(element: Element) {
    // A tile can scroll out of sight while all three requests are busy.
    if (!this.visible.delete(element)) return;
    this.observer!.unobserve(element);
    const file = this.pictures.get(element)!;
    this.pictures.delete(element);
    if (file.state() !== 'idle') return;
    file.state.set('loading');
    return file;
  }
}
