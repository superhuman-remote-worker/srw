import {Injectable} from '@angular/core';
import {Subject} from 'rxjs';

/**
 * Opens the search dialog from anywhere. The dialog itself stands once in the
 * app shell and listens; without it (signed out, not approved) nothing happens.
 *
 * A Subject on purpose: it reaches the dialog inside the tap that called
 * `open()`, and an iPhone shows its keyboard only for a field that gets the
 * focus there.
 */
@Injectable({providedIn: 'root'})
export class SearchDialogService {
  private readonly requests = new Subject<void>();
  readonly opened = this.requests.asObservable();

  open(): void {
    this.requests.next();
  }
}
