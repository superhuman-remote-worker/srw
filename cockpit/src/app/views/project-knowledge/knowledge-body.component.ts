import {ChangeDetectionStrategy, Component, input} from '@angular/core';
import {MarkdownComponent} from 'ngx-markdown';
import {Note} from '../../core/models/knowledge.model';
import {ExternalImageDirective} from '../../ui/external-image';
import {Preview} from './draft-files';
import {KnowledgeFilesDirective} from './knowledge-files.directive';

@Component({
  selector: 'app-knowledge-body',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [MarkdownComponent, ExternalImageDirective, KnowledgeFilesDirective],
  template: `
    <markdown [data]="note().body" [appKnowledgeFiles]="project()" [knowledgeNote]="note()" />
  `,
  styleUrl: './knowledge-body.scss',
})
export class KnowledgeBodyComponent {
  readonly project = input.required<string>();
  readonly note = input.required<Pick<Note, 'id' | 'body'> & {draftPreview?: Preview}>();
}
