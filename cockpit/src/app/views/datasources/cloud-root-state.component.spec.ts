import {CUSTOM_ELEMENTS_SCHEMA, signal, ɵresolveComponentResources} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {provideRouter, RouterLink} from '@angular/router';
import {TranslocoPipe, TranslocoTestingModule} from '@jsverse/transloco';
import {afterEach, beforeAll, describe, expect, it, vi} from 'vitest';
import en from '../../../assets/i18n/en.json';
import {CloudRootState, CloudRootStatus} from '../../core/models/api.model';
import {CloudRootService} from '../../core/services/cloud-root.service';
import {CloudRootStateComponent} from './cloud-root-state.component';

describe('CloudRootStateComponent', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });
  afterEach(() => TestBed.resetTestingModule());

  async function render(state: CloudRootState | null, reason: string | null = null) {
    const service = {
      status: signal(state ? ({state, reason} as CloudRootStatus) : null),
      load: vi.fn(),
    };
    TestBed.configureTestingModule({
      imports: [
        CloudRootStateComponent,
        TranslocoTestingModule.forRoot({langs: {en}, translocoConfig: {availableLangs: ['en'], defaultLang: 'en'}}),
      ],
      providers: [provideRouter([]), {provide: CloudRootService, useValue: service}],
    });
    // The badge binds signal inputs, which this JIT pipeline cannot; it
    // renders as an inert element here.
    TestBed.overrideComponent(CloudRootStateComponent, {
      set: {imports: [TranslocoPipe, RouterLink], schemas: [CUSTOM_ELEMENTS_SCHEMA]},
    });
    await TestBed.compileComponents();
    const fixture = TestBed.createComponent(CloudRootStateComponent);
    fixture.detectChanges();
    await fixture.whenStable();
    fixture.detectChanges();
    const root = fixture.nativeElement as HTMLElement;
    const link = root.querySelector('a');
    return {
      service,
      badge: root.querySelector('app-badge')?.textContent?.trim() ?? null,
      link: link && {text: link.textContent?.trim(), href: link.getAttribute('href')},
    };
  }

  it.each([
    ['not_connected', 'Not connected', 'Connect your cloud'],
    ['failed', 'Not connected', 'Connect your cloud'],
    ['revoked', 'Disconnected', 'Reconnect your cloud'],
  ] as const)('says %s and links to the page that connects it', async (state, badge, text) => {
    const shown = await render(state);
    expect(shown.service.load).toHaveBeenCalledOnce();
    expect(shown.badge).toBe(badge);
    expect(shown.link).toEqual({text, href: '/datasources'});
  });

  it.each([
    ['connected', null, 'Connected'],
    ['connecting', null, 'Connecting'],
    ['unsupported', 'grant_mode_off', 'Not available'],
  ] as const)('shows %s without a link', async (state, reason, badge) => {
    const shown = await render(state, reason);
    expect(shown.badge).toBe(badge);
    expect(shown.link).toBeNull();
  });

  it('shows nothing before the first answer or without a main cloud', async () => {
    expect((await render(null)).badge).toBeNull();
    TestBed.resetTestingModule();
    expect((await render('unsupported', 'no_main_cloud')).badge).toBeNull();
  });
});
