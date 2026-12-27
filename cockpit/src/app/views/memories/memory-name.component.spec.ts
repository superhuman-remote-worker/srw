import {signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {provideRouter} from '@angular/router';
import {TranslocoTestingModule} from '@jsverse/transloco';
import {describe, expect, it} from 'vitest';
import type {WorkMemory} from '../../core/models/api.model';
import {MemoryNameComponent} from './memory-name.component';
import en from '../../../assets/i18n/en.json';

function mount(memory: WorkMemory | null, projectId: string | null = 'p1') {
  TestBed.configureTestingModule({
    imports: [MemoryNameComponent, TranslocoTestingModule.forRoot({
      langs: {en}, translocoConfig: {availableLangs: ['en'], defaultLang: 'en'}, preloadLangs: true,
    })],
    providers: [provideRouter([])],
  });
  const fixture = TestBed.createComponent(MemoryNameComponent);
  Object.assign(fixture.componentInstance, {memory: signal(memory), projectId: signal(projectId)});
  fixture.detectChanges();
  return fixture.nativeElement as HTMLElement;
}

describe('MemoryNameComponent', () => {
  it('links the name to what it remembers', () => {
    const link = mount({id: 'a', name: 'Anna', deleted: false}).querySelector('a')!;
    expect(link.textContent).toBe('Anna');
    expect(link.getAttribute('href')).toBe('/projects/p1?tab=memories&memory=a');
    expect(link.title).toBe('Memory: Anna');
  });

  it('says that a memory was deleted, and links nowhere', () => {
    const host = mount({id: 'a', name: 'Anna', deleted: true});
    expect(host.querySelector('a')).toBeNull();
    expect(host.textContent?.trim()).toBe('Anna (deleted)');
  });

  it('does not call a memory deleted because its project is not known', () => {
    const host = mount({id: 'a', name: 'Anna', deleted: false}, null);
    expect(host.querySelector('a')).toBeNull();
    expect(host.textContent?.trim()).toBe('Anna');
  });

  it('shows nothing for nobody in particular', () => {
    expect(mount(null).textContent?.trim()).toBe('');
  });
});
