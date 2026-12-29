import {ChangeDetectionStrategy, Component, input} from '@angular/core';
import {TranslocoPipe} from '@jsverse/transloco';
import {MarkdownComponent} from 'ngx-markdown';
import {Note} from '../../core/models/knowledge.model';
import {ExternalImageDirective} from '../../ui/external-image';
import {Preview} from './draft-files';
import {KnowledgeFilesDirective} from './knowledge-files.directive';

@Component({
  selector: 'app-knowledge-body',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [TranslocoPipe, MarkdownComponent, ExternalImageDirective, KnowledgeFilesDirective],
  template: `
    <markdown class="note-body" #files="appKnowledgeFiles" [data]="note().body" [appKnowledgeFiles]="project()"
      [knowledgeNote]="note()" [filesSupported]="filesSupported()" />
    @if (files.unavailable()) { <p class="quiet">{{ 'knowledge.targetsUnavailable' | transloco }}</p> }
  `,
  styleUrl: './knowledge-body.scss',
})
export class KnowledgeBodyComponent {
  readonly filesSupported = input(true);
  readonly project = input.required<string>();
  readonly note = input.required<Pick<Note, 'id' | 'body'> & {draftPreview?: Preview}>();
}
