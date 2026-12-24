import {CUSTOM_ELEMENTS_SCHEMA, signal, ɵresolveComponentResources} from '@angular/core';
import {HttpErrorResponse} from '@angular/common/http';
import {TestBed} from '@angular/core/testing';
import {TranslocoPipe, TranslocoService, TranslocoTestingModule} from '@jsverse/transloco';
import {Subject, of, throwError} from 'rxjs';
import {afterEach, beforeAll, describe, expect, it, vi} from 'vitest';
import en from '../../../assets/i18n/en.json';
import {ApiService} from '../../core/services/api.service';
import {VoiceSharingComponent} from './voice-sharing.component';

describe('VoiceSharingComponent', () => {
  beforeAll(() => ɵresolveComponentResources(() => Promise.resolve('')));
  afterEach(() => TestBed.resetTestingModule());

  function mount(answer: unknown, shared = false) {
    const api = {shareVoice: vi.fn().mockReturnValue(answer)};
    TestBed.configureTestingModule({
      imports: [VoiceSharingComponent, TranslocoTestingModule.forRoot({langs: {en}, translocoConfig: {availableLangs: ['en'], defaultLang: 'en'}})],
      providers: [{provide: ApiService, useValue: api}],
    });
    TestBed.overrideComponent(VoiceSharingComponent, {set: {imports: [TranslocoPipe], schemas: [CUSTOM_ELEMENTS_SCHEMA]}});
    TestBed.inject(TranslocoService).setTranslation(en, 'en');
    const fixture = TestBed.createComponent(VoiceSharingComponent);
    Object.defineProperty(fixture.componentInstance, 'voice', {value: signal('x-41')});
    Object.defineProperty(fixture.componentInstance, 'shared', {value: signal(shared)});
    const changed = vi.fn();
    fixture.componentInstance.changed.subscribe(changed);
    fixture.detectChanges();
    const root = fixture.nativeElement as HTMLElement;
    const toggle = root.querySelector('app-switch') as HTMLElement & {disabled: boolean};
    return {api, changed, fixture, root, toggle};
  }

  it('shares at once and hands on the version of its resource', () => {
    const answer = new Subject<number | null>();
    const {api, changed, fixture, toggle} = mount(answer);
    fixture.componentInstance['share'](true, {checked: {set: vi.fn()}});
    fixture.detectChanges();
    expect(api.shareVoice).toHaveBeenCalledExactlyOnceWith('x-41', true);
    expect(toggle.disabled).toBe(true);
    expect(changed).not.toHaveBeenCalled();
    answer.next(23);
    fixture.detectChanges();
    expect(changed).toHaveBeenCalledExactlyOnceWith({shared: true, version: 23});
    expect(toggle.disabled).toBe(false);
  });

  it.each([
    ['who still speaks with it', 409, {message: 'Somebody else uses this voice.', blockers: [{type: 'default', id: 'live_voice', label: 'Live voice'}]}, 'Somebody else uses this voice.', 1],
    ['a sentence alone', 403, 'Only an admin can share a voice.', 'Only an admin can share a voice.', 0],
    ['nothing', 500, undefined, en.voicePipelines.sharing.failed, 0],
  ])('goes back when it is refused and says %s', (_, status, detail, words, places) => {
    const {changed, fixture, root} = mount(throwError(() => new HttpErrorResponse({status, error: {detail}})), true);
    const back = vi.fn();
    fixture.componentInstance['share'](false, {checked: {set: back}});
    fixture.detectChanges();
    expect(back).toHaveBeenCalledExactlyOnceWith(true);
    expect(changed).not.toHaveBeenCalled();
    expect(root.querySelector('[role="alert"]')!.textContent).toContain(words);
    const uses = root.querySelector('app-voice-uses') as unknown as {uses: unknown[]} | null;
    expect(uses?.uses.length ?? 0).toBe(places);
  });

  it('forgets a refusal with the next try', () => {
    const {api, fixture, root} = mount(throwError(() => new HttpErrorResponse({status: 403, error: {detail: 'No.'}})));
    fixture.componentInstance['share'](true, {checked: {set: vi.fn()}});
    api.shareVoice.mockReturnValue(of(8));
    fixture.componentInstance['share'](true, {checked: {set: vi.fn()}});
    fixture.detectChanges();
    expect(root.querySelector('[role="alert"]')).toBeNull();
  });
});
