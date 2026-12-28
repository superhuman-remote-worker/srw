import {signal} from '@angular/core';
import {rasterImageType} from '../../ui/external-image';

type FileState = 'idle' | 'loading' | 'missing' | 'failed' | 'unsupported' | 'unavailable' | 'ready';

/** All occurrences of a path in one note share the request and its result. */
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
