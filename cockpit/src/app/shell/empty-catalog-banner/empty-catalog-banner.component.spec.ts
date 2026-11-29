import {signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {provideRouter} from '@angular/router';
import {TranslocoTestingModule} from '@jsverse/transloco';
import {afterEach, describe, expect, it, vi} from 'vitest';
import en from '../../../assets/i18n/en.json';
import {ModelService} from '../../core/services/model.service';
import {UserService} from '../../core/services/user.service';
import {EmptyCatalogBannerComponent} from './empty-catalog-banner.component';

function mount(opts: {filtered: boolean; isAdmin: boolean; models?: unknown[]}) {
  TestBed.configureTestingModule({
    imports: [
      EmptyCatalogBannerComponent,
      TranslocoTestingModule.forRoot({
        langs: {en},
        translocoConfig: {availableLangs: ['en'], defaultLang: 'en'},
      }),
    ],
    providers: [
      provideRouter([]),
      {
        provide: ModelService,
        useValue: {
          load: vi.fn(),
          loaded: signal(true),
          models: signal(opts.models ?? []),
          filtered: signal(opts.filtered),
        },
      },
      {
        provide: UserService,
        useValue: {
          isAuthenticated: signal(true),
          currentUser: signal({is_admin: opts.isAdmin}),
        },
      },
    ],
  });
  const fixture = TestBed.createComponent(EmptyCatalogBannerComponent);
  fixture.detectChanges();
  return (fixture.nativeElement as HTMLElement).querySelector('.banner-text')?.textContent?.trim() ?? null;
}

describe('EmptyCatalogBannerComponent', () => {
  afterEach(() => TestBed.resetTestingModule());

  it('says no model is available to this user when the server left some out', () => {
    expect(mount({filtered: true, isAdmin: false})).toBe(en.emptyCatalog.bannerNoneAllowed);
  });

  it('keeps the "nothing configured" copy for an empty catalog', () => {
    expect(mount({filtered: false, isAdmin: false})).toBe(en.emptyCatalog.bannerUser);
  });

  it('shows nothing while the user has models', () => {
    expect(mount({filtered: true, isAdmin: false, models: [{group: 'G', models: ['m']}]})).toBeNull();
  });
});
