import { ChangeDetectionStrategy, Component, computed, inject, input, output } from '@angular/core';
import { NgTemplateOutlet } from '@angular/common';
import { RouterLink } from '@angular/router';
import { TranslocoPipe, TranslocoService } from '@jsverse/transloco';
import { AppIconComponent } from '../../../ui/icon';
import { CloudFolderBinding, CloudFolderProblem } from '../../../core/util/cloud-mount-status';
import { CloudUploads, listCloudUploads } from '../../../core/util/cloud-uploads';
import { accessLevelLabelKey } from '../../../core/models/platform-connector';
import { ChatPreferencesService } from '../../../core/services/chat-preferences.service';

/**
 * This session's cloud folders, each with its binding state (main cloud
 * slices 3 to 6): every attached cloud connector binds on its own, so each
 * one says what it is, the level it is bound at, and whether it is mounted.
 * One that did not mount, or was left out, is shown in the warning tone and
 * says why; nothing takes its place. A protected session's folder links to
 * the review banner above it.
 *
 * A protected session whose cloud layer did not come up runs with no cloud
 * folder at all (decision 42): one line says the protected cloud is
 * unavailable, and why.
 *
 * Its title line folds it to that one line, and the fold holds on this
 * device (ChatPreferencesService): the notice sits above the transcript in
 * every session. Folded, it keeps its tone, so a folder that is not
 * available still shows.
 *
 * Without `folders` (an older caller) it lists only the folders that are not
 * available (connector drivers D7). Its own component, like the cloud review
 * banner, so no rules land in persistent-chat.component.scss.
 */
@Component({
  selector: 'app-cloud-folders-notice',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [NgTemplateOutlet, TranslocoPipe, AppIconComponent, RouterLink],
  template: `
    @if (folders().length || problems().length || agentOutdated() || lostUploads().length || putAside().length) {
      <div
        class="cfn"
        [class.cfn--ok]="!warns()"
        [class.cfn--folded]="folded()"
        role="status"
        data-testid="cloud-folders-notice"
        [attr.aria-label]="'chat.cloudFolders.regionLabel' | transloco"
      >
        <app-icon size="sm" class="cfn__icon" aria-hidden="true">{{
          warns() ? 'cloud_off' : 'cloud_done'
        }}</app-icon>
        <div class="cfn__body">
          <button
            type="button"
            class="cfn__head"
            data-cloud-folders-toggle
            [attr.aria-expanded]="!folded()"
            (click)="toggleFolded()"
          >
            @if (protectedCloud() && problems().length) {
              <span class="cfn__title" data-testid="cloud-folders-protected">
                {{ 'chat.cloudFolders.protectedTitle' | transloco }}
                <span class="cfn__sep" aria-hidden="true">·</span>
                {{ 'chat.cloudFolders.reason.' + problems()[0].reason | transloco }}
              </span>
            } @else {
              <span class="cfn__title">
                {{ (problems().length ? 'chat.cloudFolders.title' : 'chat.cloudFolders.regionLabel') | transloco }}
              </span>
            }
            <app-icon size="sm" class="cfn__chevron" aria-hidden="true">{{
              folded() ? 'expand_more' : 'expand_less'
            }}</app-icon>
          </button>
          @if (folded()) {
            <!-- Folded: the title line alone. -->
          } @else if (protectedCloud() && problems().length) {
            <p class="cfn__meta">{{ 'chat.cloudFolders.protectedMeta' | transloco }}</p>
          } @else if (folders().length) {
            <ul class="cfn__list">
              @for (folder of folders(); track $index) {
                <li
                  class="cfn__folder"
                  [class.cfn__folder--down]="folder.state === 'unavailable' || folder.state === 'excluded'"
                  data-cloud-folder
                  [attr.data-state]="folder.state"
                >
                  <!-- Pieces are joined by text, not by whitespace between
                       elements (stripped at compile): the line reads the
                       same to a screen reader as it looks. -->
                  @if (folder.path) {
                    <span class="cfn__name">{{ folder.path }}</span>
                    @if (kindKey(folder); as kind) {
                      {{ ' · ' }}<span class="cfn__kind">{{ kind | transloco }}</span>
                    }
                  } @else if (folder.title) {
                    <span class="cfn__label">{{ folder.title }}</span>
                  } @else if (folder.kind) {
                    <span class="cfn__label">{{ 'chat.cloudFolders.notAttachedKind.' + folder.kind | transloco }}</span>
                  } @else {
                    <span class="cfn__label">{{ 'chat.cloudFolders.notAttached' | transloco }}</span>
                  }
                  @if (levelKey(folder); as level) {
                    {{ ' ' }}<span class="cfn__level" data-level>{{ level | transloco }}</span>
                  }
                  {{ ' · ' }}
                  @if (folder.reason) {
                    <span data-reason>{{ 'chat.cloudFolders.reason.' + folder.reason | transloco }}</span>
                    @if (connectLinkKey(folder); as linkKey) {
                      <!-- My cloud is connected by its user, in Settings →
                           Connectors; it mounts at the session's next start. -->
                      {{ ' ' }}<a class="cfn__review" routerLink="/datasources" data-connect-cloud>{{ linkKey | transloco }}</a>
                    }
                  } @else {
                    <span data-folder-state>{{ 'chat.cloudFolders.state.' + folder.state | transloco }}</span>
                  }
                  @if (folder.level === 'protected' && folder.state !== 'unavailable') {
                    {{ ' ' }}<button type="button" class="cfn__review" data-review (click)="showReview.emit()">
                      {{ 'chat.cloudFolders.review' | transloco }}
                    </button>
                  }
                </li>
              }
            </ul>
          } @else if (problems().length) {
            <ul class="cfn__list">
              @for (problem of problems(); track $index) {
                <li>
                  @if (problem.path) {
                    <span class="cfn__name">{{ problem.path }}</span>
                  } @else if (problem.kind) {
                    <span class="cfn__name">{{
                      'chat.cloudFolders.notAttachedKind.' + problem.kind | transloco
                    }}</span>
                  } @else {
                    <span class="cfn__name">{{ 'chat.cloudFolders.notAttached' | transloco }}</span>
                  }
                  <span class="cfn__sep" aria-hidden="true">·</span>
                  {{ 'chat.cloudFolders.reason.' + problem.reason | transloco }}
                </li>
              }
            </ul>
          }
          @if (agentOutdated() && !folded()) {
            <p class="cfn__meta">{{ 'chat.cloudFolders.agentOutdated' | transloco }}</p>
          }
          @for (folder of putAside(); track $index) {
            <!-- Folded too: nothing uploads them, and the person may want them. -->
            <p class="cfn__meta" data-testid="cloud-files-put-aside">
              {{ 'sessions.uploads.putAside' | transloco: { folder: folder.folder, place: folder.keptIn } }}
            </p>
            <ul class="cfn__list">
              <ng-container *ngTemplateOutlet="names; context: { $implicit: folder }" />
            </ul>
          }
          @if (later(); as files) {
            <!-- Folded too: they need a message. -->
            <p class="cfn__meta" data-testid="cloud-uploads-later">
              {{ 'sessions.uploads.later' | transloco: { files } }}
            </p>
          }
          @if (gone().length) {
            <!-- Folded too: the person must learn which files did not make it. -->
            <p class="cfn__meta" data-testid="cloud-uploads-lost">
              {{ 'chat.cloudFolders.uploadsLost' | transloco }}
            </p>
            <ul class="cfn__list">
              @for (folder of gone(); track $index) {
                <ng-container *ngTemplateOutlet="names; context: { $implicit: folder }" />
                @if (folder.keptIn) {
                  <li data-testid="cloud-uploads-kept">{{ 'sessions.uploads.keptIn' | transloco: { folder: folder.folder, place: folder.keptIn } }}</li>
                }
              }
            </ul>
          }
        </div>
      </div>
    }
    <ng-template #names let-folder>
      @for (file of folder.files; track $index) {
        <li class="cfn__name">{{ folder.folder }}/{{ file }}</li>
      }
      @if (folder.count === null) {
        <li>{{ 'sessions.uploads.unknownIn' | transloco: { folder: folder.folder } }}</li>
      } @else if (folder.count > folder.files.length) {
        <li>
          {{ 'chat.cloudFolders.moreFiles' | transloco: { folder: folder.folder, count: folder.count - folder.files.length } }}
        </li>
      }
    </ng-template>
  `,
  styleUrl: './cloud-folders-notice.component.scss',
})
export class CloudFoldersNoticeComponent {
  problems = input<CloudFolderProblem[]>([]);
  /** Every attached cloud folder with its binding state; empty for a
   *  caller that passes only the problems. */
  folders = input<CloudFolderBinding[]>([]);
  /** A protected session runs without its cloud (decision 42). */
  protectedCloud = input<boolean>(false);
  agentOutdated = input<boolean>(false);
  /** Files a forced End went on without, and files that the next message
   *  uploads (`waits`). */
  lostUploads = input<CloudUploads[]>([]);
  readonly gone = computed(() => this.lostUploads().filter(({ waits }) => !waits));
  readonly later = computed(() => {
    const later = this.lostUploads().filter(({ waits }) => waits);
    return later.length
      ? listCloudUploads(later, (key, params) => this.transloco.translate(key, params))
      : '';
  });
  /** Files of detached folders that are in the home folder of a session that
   *  runs (`keptIn`). */
  putAside = input<CloudUploads[]>([]);
  readonly warns = computed(
    () =>
      !!this.problems().length ||
      this.agentOutdated() ||
      !!this.lostUploads().length ||
      !!this.putAside().length,
  );
  /** The protected folder's link to its review: the host points at the
   *  review banner, the one place the review opens from. */
  showReview = output<void>();

  private readonly transloco = inject(TranslocoService);
  private readonly prefs = inject(ChatPreferencesService);
  readonly folded = this.prefs.cloudFoldersFolded;

  toggleFolded(): void {
    this.prefs.setCloudFoldersFolded(!this.folded());
  }

  /** What a mounted folder is ("Project folder", "My cloud"), or null. */
  kindKey(folder: CloudFolderBinding): string | null {
    return folder.kind ? `chat.cloudFolders.kind.${folder.kind}` : null;
  }

  /** "Connect your cloud" for a root left out because its user has not
   *  connected it, or the cloud stopped accepting the connection. */
  connectLinkKey(folder: CloudFolderBinding): string | null {
    if (folder.reason === 'cloud_not_connected') return 'cloudRoot.connectLink';
    if (folder.reason === 'cloud_grant_revoked') return 'cloudRoot.reconnectLink';
    return null;
  }

  levelKey(folder: CloudFolderBinding): string | null {
    return accessLevelLabelKey(folder.level);
  }
}
