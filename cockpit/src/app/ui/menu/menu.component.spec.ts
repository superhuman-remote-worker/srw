import {ElementRef, ɵresolveComponentResources} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {afterEach, beforeEach, describe, expect, it} from 'vitest';
import {AppMenuComponent} from './menu.component';

describe('AppMenuComponent', () => {
  function setup() {
    const fixture = TestBed.createComponent(AppMenuComponent);
    const menu = fixture.componentInstance;
    const panel = fixture.nativeElement.querySelector('.app-menu__panel') as HTMLElement;
    // Vitest compiles without the signal queries: give the menu what they find.
    Object.assign(menu, {panelRef: () => new ElementRef(panel), items: () => []});
    fixture.detectChanges();
    const anchor = document.body.appendChild(document.createElement('button'));
    const shown = () => {
      fixture.detectChanges();
      return panel.hasAttribute('data-open');
    };
    return {anchor, menu, shown};
  }

  beforeEach(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  afterEach(() => {
    TestBed.resetTestingModule();
    document.body.replaceChildren();
  });

  it('shows its panel while it is open', () => {
    const {anchor, menu, shown} = setup();
    expect(shown()).toBe(false);
    menu.open(anchor);
    expect(shown()).toBe(true);
    menu.close();
    expect(shown()).toBe(false);
  });

  it('is gone when it opens and closes before the page renders', () => {
    const {anchor, menu, shown} = setup();
    menu.open(anchor);
    menu.close();
    expect(menu.isOpen()).toBe(false);
    expect(shown()).toBe(false);
  });

  it('opens again when all of it happens before the page renders', () => {
    const {anchor, menu, shown} = setup();
    menu.open(anchor);
    menu.close();
    menu.open(anchor);
    expect(shown()).toBe(true);
  });
});
