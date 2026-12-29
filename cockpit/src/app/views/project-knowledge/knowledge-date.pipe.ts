import {Pipe} from '@angular/core';
import {TranslocoDatePipe} from '@jsverse/transloco-locale';

@Pipe({name: 'knowledgeDate', pure: false})
export class KnowledgeDatePipe extends TranslocoDatePipe {
  override transform(date: string | number | Date | null): string {
    if (date == null || date === '') return '';
    const locale = this.getLocale();
    return super.transform(date, {
      day: '2-digit', month: 'short', year: 'numeric', hour: '2-digit', minute: '2-digit', hour12: false,
    }, locale.startsWith('en') ? 'en-GB' : locale);
  }
}
