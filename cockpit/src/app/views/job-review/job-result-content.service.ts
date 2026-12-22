import {Injectable, OnDestroy, Signal, WritableSignal, inject, signal} from '@angular/core';
import {ApiService} from '../../core/services/api.service';
import type {DeskItem} from './job-result-presentation';

export type ItemContent =
  | {state: 'loading'}
  | {state: 'failed'}
  | {state: 'ready'; url: string; text: string | null};

/**
 * The only types an object URL is given. A `blob:` URL inherits the Cockpit's
 * origin, so an SVG or HTML blob opened from one would run as the Cockpit;
 * everything outside this list becomes a plain download.
 */
const VIEWABLE_TYPES = /^(image\/(png|jpeg|gif|webp)|application\/pdf|audio\/[\w.+-]+|video\/[\w.+-]+)$/;

const TEXT_PREVIEWS: ReadonlySet<string> = new Set(['markdown', 'text', 'html']);

/** Files fetched at once: thumbnails must not hold up the item someone opened. */
const PARALLEL = 3;

/** A text in the encoding the server found, UTF-8 when the browser lacks it. */
async function decode(blob: Blob, charset: string | null): Promise<string> {
  const bytes = await blob.arrayBuffer();
  try {
    return new TextDecoder(charset ?? 'utf-8').decode(bytes);
  } catch {
    return new TextDecoder().decode(bytes);
  }
}

/**
 * Fetches and keeps the files of one job's result while its page is open.
 * Provided by the page component, so leaving it frees every object URL.
 */
@Injectable()
export class JobResultContentService implements OnDestroy {
  private readonly api = inject(ApiService);
  private jobId: string | null = null;
  private readonly entries = new Map<string, WritableSignal<ItemContent>>();
  private readonly urls: string[] = [];
  private readonly waiting = new Map<string, {use: (url: string) => void; failed: () => void}>();
  private queue: {item: DeskItem; urgent: boolean}[] = [];
  private running = 0;
  /** Answers for a job that is no longer open are dropped. */
  private generation = 0;

  ngOnDestroy(): void {
    this.reset(null);
  }

  reset(jobId: string | null): void {
    this.generation += 1;
    this.jobId = jobId;
    this.entries.clear();
    this.waiting.clear();
    this.queue = [];
    this.running = 0;
    for (const url of this.urls.splice(0)) URL.revokeObjectURL(url);
  }

  /**
   * The item's content, fetched on the first call. Read from templates and
   * computeds, so the request itself starts in a microtask, outside them.
   * `urgent` is what someone is looking at: it does not wait for thumbnails.
   */
  get(item: DeskItem, urgent = false): Signal<ItemContent> {
    let entry = this.entries.get(item.id);
    if (!entry) {
      entry = signal<ItemContent>({state: 'loading'});
      this.entries.set(item.id, entry);
      this.queue.push({item, urgent});
      this.schedule();
    } else if (urgent) {
      const queued = this.queue.find((request) => request.item.id === item.id);
      if (queued && !queued.urgent) {
        queued.urgent = true;
        this.schedule();
      }
    }
    return entry;
  }

  /** Fetches an item without a preview for saving, and calls back with its URL. */
  whenReady(item: DeskItem, use: (url: string) => void, failed: () => void): void {
    this.waiting.set(item.id, {use, failed});
    const content = this.get(item, true)();
    if (content.state === 'failed') this.retry(item);
  }

  retry(item: DeskItem): void {
    this.entries.get(item.id)?.set({state: 'loading'});
    this.fetch(item);
  }

  private schedule(): void {
    const generation = this.generation;
    queueMicrotask(() => {
      if (generation === this.generation) this.pump();
    });
  }

  private pump(): void {
    const urgent = this.queue.filter((request) => request.urgent);
    this.queue = this.queue.filter((request) => !request.urgent);
    for (const request of urgent) this.fetch(request.item);
    while (this.running < PARALLEL && this.queue.length > 0) this.fetch(this.queue.shift()!.item);
  }

  private fetch(item: DeskItem): void {
    const jobId = this.jobId;
    const generation = this.generation;
    if (!jobId) return;
    this.running += 1;
    const settle = (content: ItemContent): void => {
      if (generation !== this.generation) return;
      this.running -= 1;
      this.entries.get(item.id)?.set(content);
      const waiting = this.waiting.get(item.id);
      this.waiting.delete(item.id);
      if (content.state === 'ready') waiting?.use(content.url);
      else waiting?.failed();
      this.pump();
    };
    this.api.getJobResultItem(jobId, item.id).subscribe({
      next: ({blob, charset}) => {
        if (generation !== this.generation) return;
        const type = item.mediaType && VIEWABLE_TYPES.test(item.mediaType)
          ? item.mediaType
          : 'application/octet-stream';
        const url = URL.createObjectURL(new Blob([blob], {type}));
        this.urls.push(url);
        if (item.preview && TEXT_PREVIEWS.has(item.preview)) {
          decode(blob, charset).then(
            (text) => settle({state: 'ready', url, text}),
            () => settle({state: 'failed'}),
          );
        } else {
          settle({state: 'ready', url, text: null});
        }
      },
      error: () => settle({state: 'failed'}),
    });
  }
}
