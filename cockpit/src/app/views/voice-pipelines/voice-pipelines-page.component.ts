import {ChangeDetectionStrategy, Component} from '@angular/core';
import {CustomizeTabsComponent} from '../../shell/customize-tabs/customize-tabs.component';
import {VoicePipelinesListComponent} from './voice-pipelines-list.component';

/** `/voice-pipelines`: the sixth Customize tab (browser_live_talk.md §4.10). */
@Component({
  selector: 'app-voice-pipelines-page',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [CustomizeTabsComponent, VoicePipelinesListComponent],
  template: `
    <div class="page">
      <app-customize-tabs />
      <main class="page-content"><app-voice-pipelines-list /></main>
    </div>
  `,
  styles: [`
    :host { display: block; height: 100%; }
    .page { display: flex; flex-direction: column; height: 100%; }
    .page-content { flex: 1; overflow: hidden; }
  `],
})
export class VoicePipelinesPageComponent {}
