import {ChangeDetectionStrategy, Component, computed, inject, OnInit} from '@angular/core';
import {RouterLink} from '@angular/router';
import {TranslocoPipe} from '@jsverse/transloco';
import {AppBadgeComponent} from '../../ui/badge';
import {CloudRootService} from '../../core/services/cloud-root.service';
import {cloudRootTone, cloudRootVisible} from './cloud-root-card.component';

/**
 * Whether the reader's own "My cloud" is connected, for a list that shows the
 * connector away from its card (a project's Connectors tab): the state, and a
 * link to the Connectors page, where it is connected, while it is not.
 */
@Component({
  selector: 'app-cloud-root-state',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [TranslocoPipe, RouterLink, AppBadgeComponent],
  template: `
    @if (status(); as s) {
      @if (visible(s)) {
        <app-badge [tone]="tone(s.state)" size="xs" [attr.data-cloud-root-state]="s.state">
          {{ 'cloudRoot.state.' + s.state | transloco }}
        </app-badge>
        @if (linkKey(); as key) {
          <a routerLink="/datasources" data-connect-cloud>{{ key | transloco }}</a>
        }
      }
    }
  `,
  styles: [`
    :host { display: inline-flex; flex-wrap: wrap; align-items: baseline; gap: 2px 8px; }
    a { font-size: 13px; color: var(--accent-color); }
  `],
})
export class CloudRootStateComponent implements OnInit {
  private readonly cloudRoot = inject(CloudRootService);
  readonly status = this.cloudRoot.status;
  protected readonly visible = cloudRootVisible;
  protected readonly tone = cloudRootTone;

  readonly linkKey = computed(() => {
    switch (this.status()?.state) {
      case 'not_connected':
      case 'failed':
        return 'cloudRoot.connectLink';
      case 'revoked':
        return 'cloudRoot.reconnectLink';
      default:
        return null;
    }
  });

  ngOnInit(): void {
    this.cloudRoot.load();
  }
}
