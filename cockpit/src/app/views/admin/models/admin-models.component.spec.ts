import {CUSTOM_ELEMENTS_SCHEMA, signal, ɵresolveComponentResources} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {provideRouter, RouterLink} from '@angular/router';
import {TranslocoPipe, TranslocoTestingModule} from '@jsverse/transloco';
import {beforeAll, beforeEach, describe, expect, it, vi} from 'vitest';
import en from '../../../../assets/i18n/en.json';
import {ReadinessService, SystemReadiness} from '../../../core/services/readiness.service';
import {UserService} from '../../../core/services/user.service';
import {ReadinessGateBannerComponent} from '../../../shell/readiness-gate-banner/readiness-gate-banner.component';
import {AdminModelsComponent} from './admin-models.component';

const ready: SystemReadiness = {
  ready: true, missing_capabilities: [], missing_defaults: [], missing_providers: [],
  optional_capability_fallbacks: {embedding: 'disabled', rerank: 'disabled'},
};

describe('Model setup', () => {
  const state = signal(ready);
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });
  beforeEach(() => {
    state.set(ready);
    TestBed.configureTestingModule({
      imports: [
        ReadinessGateBannerComponent,
        AdminModelsComponent,
        TranslocoTestingModule.forRoot({
          langs: {en},
          translocoConfig: {availableLangs: ['en'], defaultLang: 'en'},
        }),
      ],
      providers: [
        provideRouter([]),
        {provide: UserService, useValue: {isAuthenticated: () => true, currentUser: () => ({is_admin: true})}},
        {provide: ReadinessService, useValue: {readiness: state, loaded: () => true, load: vi.fn()}},
      ],
    });
    TestBed.overrideComponent(AdminModelsComponent, {
      set: {imports: [RouterLink, TranslocoPipe], schemas: [CUSTOM_ELEMENTS_SCHEMA]},
    });
  });

  it('offers subscription and provider setup even with an empty proxy already seeded', () => {
    state.set({...ready, ready: false, missing_capabilities: ['chat', 'auxiliary']});
    const fixture = TestBed.createComponent(ReadinessGateBannerComponent);
    fixture.detectChanges();
    const root: HTMLElement = fixture.nativeElement;
    expect(root.querySelector('a[href="/admin/subscriptions"]')).toBeTruthy();
    expect(root.querySelector('a[href="/admin/models"]')).toBeTruthy();
    expect(root.querySelector('a[href="/admin/models?tab=catalog"]')).toBeTruthy();
    state.set(ready);
    fixture.detectChanges();
    expect(root.querySelector('[role=alert]')).toBeNull();
  });

  it('reports the affected features in Models until both vector roles arrive', () => {
    const fixture = TestBed.createComponent(AdminModelsComponent);
    const root: HTMLElement = fixture.nativeElement;
    fixture.detectChanges();
    expect(root.querySelector('[role=status]')?.textContent).toMatch(/semantic search/i);
    state.set({...ready, optional_capability_fallbacks: {rerank: 'disabled'}});
    fixture.detectChanges();
    const notice = root.querySelector('[role=status]')?.textContent;
    expect(notice).toMatch(/memory recall/i);
    expect(notice).not.toMatch(/semantic search/i);
    state.set({...ready, optional_capability_fallbacks: {}});
    fixture.detectChanges();
    expect(root.querySelector('[role=status]')).toBeNull();
  });

  it('refreshes the automatically chosen defaults when opening the tab after import', () => {
    const fixture = TestBed.createComponent(AdminModelsComponent);
    fixture.detectChanges();
    const root: HTMLElement = fixture.nativeElement;
    expect(root.querySelector('app-admin-defaults')).toBeNull();
    fixture.componentInstance.tab.set('defaults');
    fixture.detectChanges();
    expect(root.querySelector('app-admin-defaults')).toBeTruthy();
  });
});
