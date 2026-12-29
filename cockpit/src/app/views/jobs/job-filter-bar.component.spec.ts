import {CUSTOM_ELEMENTS_SCHEMA, signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {provideTransloco, Translation, TranslocoDirective} from '@jsverse/transloco';
import {of} from 'rxjs';
import {describe, expect, it} from 'vitest';

import de from '../../../assets/i18n/de-DE.json';
import en from '../../../assets/i18n/en.json';
import {JobFilterBarComponent} from './job-filter-bar.component';
import {
  DEFAULT_JOB_FILTERS,
  JobListFilters,
  KNOWN_JOB_ORIGINS,
  KNOWN_JOB_STATUSES,
  activeFilterTokens,
} from './job-filters';

const CATALOGUES = {en, 'de-DE': de};

function render(lang: keyof typeof CATALOGUES, filters: JobListFilters): HTMLElement {
  TestBed.configureTestingModule({
    providers: [
      provideTransloco({
        config: {availableLangs: ['en', 'de-DE'], defaultLang: lang, prodMode: true},
        loader: class {
          getTranslation(name: string) {
            return of(CATALOGUES[name as keyof typeof CATALOGUES] as Translation);
          }
        },
      }),
    ],
  });
  TestBed.overrideComponent(JobFilterBarComponent, {
    set: {imports: [TranslocoDirective], schemas: [CUSTOM_ELEMENTS_SCHEMA], styleUrl: undefined, styles: []},
  });
  const fixture = TestBed.createComponent(JobFilterBarComponent);
  // JIT cannot bind signal inputs, so they are replaced on the instance.
  Object.assign(fixture.componentInstance, {
    filters: signal(filters),
    tokens: signal(activeFilterTokens(filters, new Map())),
  });
  fixture.detectChanges();
  return fixture.nativeElement;
}

describe.each(['en', 'de-DE'] as const)('JobFilterBarComponent in %s', (lang) => {
  const words = CATALOGUES[lang].jobs;

  it('names every status in words, on its chip and once it is applied', () => {
    const page = render(lang, {...DEFAULT_JOB_FILTERS, status: [...KNOWN_JOB_STATUSES]});
    const chips = [...page.querySelectorAll('.job-chip')].slice(1).map((e) => e.textContent!.trim());
    const applied = [...page.querySelectorAll('.job-token')];

    KNOWN_JOB_STATUSES.forEach((status, i) => {
      const label = words.status[status as keyof typeof words.status];
      expect(label, status).toBeTruthy();
      expect(chips[i]).toContain(label);
      expect(applied[i].textContent).toContain(`: ${label}`);
      expect(applied[i].getAttribute('aria-label')).toContain(`: ${label}`);
    });
  });

  it('names every applied source in the words of the filter panel', () => {
    const page = render(lang, {...DEFAULT_JOB_FILTERS, origin: [...KNOWN_JOB_ORIGINS]});
    const applied = [...page.querySelectorAll('.job-token')].map((e) => e.textContent);
    KNOWN_JOB_ORIGINS.forEach((origin, i) => {
      const label = words.origin[origin as keyof typeof words.origin];
      expect(label, origin).toBeTruthy();
      expect(applied[i]).toContain(`: ${label}`);
    });
  });
});
