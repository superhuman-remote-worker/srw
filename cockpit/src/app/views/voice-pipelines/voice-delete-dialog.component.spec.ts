import {CUSTOM_ELEMENTS_SCHEMA, signal, ɵresolveComponentResources} from '@angular/core';
import {HttpErrorResponse} from '@angular/common/http';
import {TestBed} from '@angular/core/testing';
import {TranslocoPipe, TranslocoService, TranslocoTestingModule} from '@jsverse/transloco';
import {Subject, of, throwError} from 'rxjs';
import {afterEach, beforeAll, describe, expect, it, vi} from 'vitest';
import en from '../../../assets/i18n/en.json';
import {VoiceUse} from '../../core/models/voice.model';
import {ApiService} from '../../core/services/api.service';
import {VoiceDeleteDialogComponent, VoiceToDelete} from './voice-delete-dialog.component';

const VOICE: VoiceToDelete = {id: 'x-1', uid: 'm-1', name: 'Front desk'};
const USES: VoiceUse[] = [{type: 'automation', id: 'a-1', label: 'Reception'}];

describe('VoiceDeleteDialogComponent', () => {
  beforeAll(() => ɵresolveComponentResources(() => Promise.resolve('')));
  afterEach(() => TestBed.resetTestingModule());

  function mount(uses: unknown = of([])) {
    const api = {
      getVoiceUses: vi.fn().mockReturnValue(uses),
      getResource: vi.fn().mockReturnValue(of({resourceVersion: 7})),
      deleteResource: vi.fn().mockReturnValue(of({deleted: true, uid: 'm-1'})),
    };
    TestBed.configureTestingModule({
      imports: [VoiceDeleteDialogComponent, TranslocoTestingModule.forRoot({langs: {en}, translocoConfig: {availableLangs: ['en'], defaultLang: 'en'}})],
      providers: [{provide: ApiService, useValue: api}],
    });
    TestBed.overrideComponent(VoiceDeleteDialogComponent, {set: {imports: [TranslocoPipe], schemas: [CUSTOM_ELEMENTS_SCHEMA]}});
    TestBed.inject(TranslocoService).setTranslation(en, 'en');
    const fixture = TestBed.createComponent(VoiceDeleteDialogComponent);
    Object.defineProperty(fixture.componentInstance, 'voice', {value: signal(VOICE)});
    const deleted = vi.fn();
    fixture.componentInstance.deleted.subscribe(deleted);
    fixture.detectChanges();
    const root = fixture.nativeElement as HTMLElement;
    const button = () => root.querySelector('app-button[variant="danger"]') as (HTMLElement & {disabled: boolean}) | null;
    const press = () => {
      button()!.dispatchEvent(new CustomEvent('clicked'));
      fixture.detectChanges();
    };
    return {api, fixture, root, button, press, deleted};
  }

  it('deletes a voice nobody uses, at the version it stands at now', () => {
    const {api, root, press, deleted} = mount();
    expect(api.getVoiceUses).toHaveBeenCalledExactlyOnceWith('x-1');
    expect(root.textContent).toContain('Delete “Front desk”?');
    press();
    expect(api.deleteResource).toHaveBeenCalledExactlyOnceWith('m-1', 7);
    expect(deleted).toHaveBeenCalledOnce();
  });

  it('shows where a voice is still used instead of a button that cannot work', () => {
    const {root, button} = mount(of(USES));
    expect((root.querySelector('app-voice-uses') as unknown as {uses: VoiceUse[]}).uses).toEqual(USES);
    expect(root.textContent).toContain('“Front desk” is still used.');
    expect(button()).toBeNull();
  });

  it('waits for what uses the voice', () => {
    const read = new Subject<VoiceUse[]>();
    const {fixture, button} = mount(read);
    expect(button()!.disabled).toBe(true);
    read.next([]);
    fixture.detectChanges();
    expect(button()!.disabled).toBe(false);
  });

  it.each([['a server that does not say', of(null)], ['an answer that fails', throwError(() => new Error('down'))]])(
    'leaves it to the server after %s, and shows its refusal', (_, uses) => {
      const {api, root, button, press, deleted} = mount(uses);
      expect(button()!.disabled).toBe(false);
      const message = 'Repoint active Expert references and defaults before deleting this resource.';
      const detail = {message, blockers: USES};
      api.deleteResource.mockReturnValue(throwError(() => new HttpErrorResponse({status: 409, error: {detail}})));
      api.getVoiceUses.mockReturnValue(of(USES));
      press();
      expect(root.querySelector('[role="alert"]')?.textContent).toBe(message);
      expect(root.querySelector('app-voice-uses')).not.toBeNull();
      expect(button()).toBeNull();
      expect(deleted).not.toHaveBeenCalled();
    });
});
