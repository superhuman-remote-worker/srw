import {ChangeDetectionStrategy, Component, input} from '@angular/core';
import {TranslocoPipe} from '@jsverse/transloco';
import {AppIconComponent} from '../../ui/icon';

export interface SlashCommand {
    command: string;
    descriptionKey: string;
}

@Component({
    selector: 'app-session-help',
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [TranslocoPipe, AppIconComponent],
    template: `
      <section>
        <h3>{{ 'chat.help.writing' | transloco }}</h3>
        <dl>
          <div><dt><kbd>/</kbd></dt><dd>{{ 'chat.help.menu' | transloco }}</dd></div>
          <div><dt><kbd>↑</kbd></dt><dd>{{ 'chat.help.older' | transloco }}</dd></div>
          <div><dt><kbd>↓</kbd></dt><dd>{{ 'chat.help.newer' | transloco }}</dd></div>
          <div><dt><kbd>Esc</kbd></dt><dd>{{ 'chat.help.escape' | transloco }}</dd></div>
          <div>
            <dt><kbd>Enter</kbd></dt>
            <dd>{{ (touch() ? 'chat.help.newline' : 'chat.help.enter') | transloco }}</dd>
          </div>
          @if (!touch()) {
            <div><dt><kbd>Shift</kbd> <kbd>Enter</kbd></dt><dd>{{ 'chat.help.newline' | transloco }}</dd></div>
          }
        </dl>

        <h3>{{ 'chat.help.running' | transloco }}</h3>
        <dl>
          @if (steer()) {
            <div><dt>{{ 'chat.composer.steer' | transloco }}</dt><dd>{{ 'chat.help.steer' | transloco }}</dd></div>
          }
          <div><dt>{{ 'chat.composer.queue' | transloco }}</dt><dd>{{ 'chat.help.queue' | transloco }}</dd></div>
          <div><dt>{{ 'chat.composer.stop' | transloco }}</dt><dd>{{ 'chat.help.stop' | transloco }}</dd></div>
          <div>
            <dt><app-icon size="sm" aria-hidden="true">chevron_right</app-icon>{{ 'chat.help.activity' | transloco }}</dt>
            <dd>{{ 'chat.help.inspect' | transloco }}</dd>
          </div>
        </dl>
      </section>

      <section class="commands">
        <h3>{{ 'chat.help.commands' | transloco }}</h3>
        @if (available()) {
          <p>{{ (touch() ? 'chat.help.tap' : 'chat.help.keyboard') | transloco }}</p>
        } @else {
          <p>{{ 'chat.help.localOnly' | transloco }}</p>
        }
        <dl>
          @for (cmd of commands(); track cmd.command) {
            <div>
              <dt>
                <code>{{ cmd.command }}</code>
                @if (available()?.includes(cmd) === false) {
                  <span class="unavailable">{{ 'chat.help.unavailable' | transloco }}</span>
                }
              </dt>
              <dd>
                {{ cmd.descriptionKey | transloco }}
                @if (cmd.command === '/compact') {
                  <samp>{{ 'chat.help.compactExample' | transloco }}</samp>
                }
              </dd>
            </div>
          }
        </dl>
      </section>
    `,
    styles: `
      :host {
        display: grid;
        grid-template-columns: 1fr 1.15fr;
        gap: 24px;
        color: var(--text-secondary);
        font-size: 13px;
        line-height: 1.45;
      }
      section { min-width: 0; }
      h3 { margin: 0 0 8px; font-size: 14px; font-weight: 600; color: var(--text-primary); }
      p { margin: 0 0 8px; }
      dl { margin: 0; }
      dl + h3 { margin-top: 20px; }
      dl div {
        display: grid;
        grid-template-columns: 96px minmax(0, 1fr);
        align-items: baseline;
        gap: 10px;
        padding: 6px 0;
      }
      dt {
        color: var(--text-primary);
        font-weight: 500;
        display: flex;
        align-items: center;
        gap: 3px;
      }
      dd { margin: 0; }
      kbd {
        font: 500 11px/19px var(--font-mono, monospace);
        min-width: 21px;
        padding: 0 4px;
        background: var(--surface-0);
        border: 1px solid var(--border-color);
        border-radius: var(--radius-tag);
        text-align: center;
        box-shadow: 0 1px 0 var(--border-color);
      }
      .commands { border-left: 1px solid var(--border-hairline); padding-left: 24px; }
      .commands dt { display: grid; }
      .unavailable { font-size: 11px; color: var(--text-secondary); }
      .commands dl div + div { border-top: 1px solid var(--border-hairline); }
      code, samp { font: 500 12px/1.5 var(--font-mono, monospace); overflow-wrap: anywhere; }
      code { color: var(--accent-color); }
      samp { display: block; margin-top: 4px; color: var(--text-primary); }
      @media (max-width: 700px) {
        :host { grid-template-columns: 1fr; }
        .commands {
          grid-row: 1;
          padding: 0 0 14px;
          border-left: none;
          border-bottom: 1px solid var(--border-hairline);
        }
      }
    `,
})
export class SessionHelpComponent {
    readonly commands = input.required<readonly SlashCommand[]>();
    readonly available = input.required<readonly SlashCommand[] | null>();
    readonly touch = input.required<boolean>();
    readonly steer = input.required<boolean>();
}
