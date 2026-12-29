import {
  Directive,
  ElementRef,
  HostListener,
  afterRenderEffect,
  inject,
  input,
} from '@angular/core';
import {AppMenuComponent, MenuPlacement, menuFocusTarget} from './menu.component';

@Directive({
  selector: '[appMenuTrigger]',
  standalone: true,
})
export class AppMenuTriggerDirective {
  appMenuTrigger = input.required<AppMenuComponent>();
  menuPlacement = input<MenuPlacement>('bottom-start');

  private host = inject(ElementRef<HTMLElement>);

  constructor() {
    // On what takes the focus, which is where a screen reader looks for them.
    afterRenderEffect(() => {
      const expanded = this.appMenuTrigger().isOpen();
      const target = menuFocusTarget(this.host.nativeElement);
      target.setAttribute('aria-haspopup', 'menu');
      target.setAttribute('aria-expanded', String(expanded));
    });
  }

  @HostListener('click', ['$event'])
  protected onClick(event: MouseEvent): void {
    event.stopPropagation();
    this.appMenuTrigger().toggle(this.host.nativeElement, this.menuPlacement());
  }

  @HostListener('keydown.arrowdown', ['$event'])
  protected onArrowDown(event: Event): void {
    event.preventDefault();
    this.appMenuTrigger().open(this.host.nativeElement, this.menuPlacement());
  }
}
