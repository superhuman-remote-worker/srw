import {ElementRef, Injector, afterNextRender} from '@angular/core';

/**
 * Puts the cursor into the first field a save was refused for, once it is
 * drawn: on a long form it can stand far from the Save button.
 */
export function focusRefused(host: ElementRef<HTMLElement> | null, injector: Injector): void {
  if (!host) return;
  afterNextRender({read: () => host.nativeElement.querySelector<HTMLElement>('[aria-invalid="true"]')?.focus()}, {injector});
}
