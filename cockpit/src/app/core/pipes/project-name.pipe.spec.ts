import {ChangeDetectionStrategy, Component, signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {TranslocoService, TranslocoTestingModule} from '@jsverse/transloco';
import {describe, expect, it} from 'vitest';
import {UserService} from '../services/user.service';
import {ProjectNamePipe} from './project-name.pipe';

const OWN = '9f1c2d3e-0000-4000-8000-000000000001';

@Component({
  standalone: true,
  imports: [ProjectNamePipe],
  changeDetection: ChangeDetectionStrategy.OnPush,
  template: `<span id="own">{{ "Ada's Project" | projectName: own }}</span><span id="other">{{ "Bob's Project" | projectName: other }}</span>`,
})
class HostComponent {
  readonly own = OWN;
  readonly other = '9f1c2d3e-0000-4000-8000-000000000002';
}

function render(ownDefault: string | null) {
  TestBed.configureTestingModule({
    imports: [
      HostComponent,
      TranslocoTestingModule.forRoot({
        langs: {en: {projects: {personalName: 'Personal project'}}, de: {projects: {personalName: 'Persönliches Projekt'}}},
        translocoConfig: {availableLangs: ['en', 'de'], defaultLang: 'en'},
        preloadLangs: true,
      }),
    ],
    providers: [{provide: UserService, useValue: {currentUser: signal(ownDefault ? {default_project_id: ownDefault} : null)}}],
  });
  const fixture = TestBed.createComponent(HostComponent);
  fixture.detectChanges();
  const text = (id: string) => (fixture.nativeElement as HTMLElement).querySelector(`#${id}`)!.textContent;
  return {fixture, text};
}

describe('ProjectNamePipe', () => {
  it('names the caller\'s own generated personal project and leaves another user\'s alone', () => {
    const {text} = render(OWN);
    expect(text('own')).toBe('Personal project');
    expect(text('other')).toBe("Bob's Project");
  });

  it('shows the stored name before anyone is signed in', () => {
    expect(render(null).text('own')).toBe("Ada's Project");
  });

  it('follows the language, even in an OnPush view', () => {
    const {fixture, text} = render(OWN);
    TestBed.inject(TranslocoService).setActiveLang('de');
    fixture.detectChanges();
    expect(text('own')).toBe('Persönliches Projekt');
  });
});
