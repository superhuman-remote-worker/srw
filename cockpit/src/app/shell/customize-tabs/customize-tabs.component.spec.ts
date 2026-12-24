import {Injector, runInInjectionContext} from '@angular/core';
import {afterEach, describe, expect, it, vi} from 'vitest';
import {CustomizeTabsComponent} from './customize-tabs.component';

describe('CustomizeTabsComponent', () => {
  afterEach(() => vi.unstubAllGlobals());

  function create() {
    const injector = Injector.create({providers: []});
    const component = runInInjectionContext(injector, () => new CustomizeTabsComponent()) as unknown as {
      tabs: {path: string; labelKey: string}[];
      revealIfActive(active: boolean, link: HTMLElement): void;
    };
    return {component, injector};
  }

  it('keeps the tab the person is on in view while its text grows, and no other one', () => {
    let grow = () => undefined as void;
    const disconnect = vi.fn();
    vi.stubGlobal('ResizeObserver', class {
      constructor(callback: () => void) { grow = callback; }
      observe = vi.fn();
      disconnect = disconnect;
    });
    const {component, injector} = create();
    const link = Object.assign(document.createElement('a'), {scrollIntoView: vi.fn()});
    component.revealIfActive(false, link);
    grow();
    expect(link.scrollIntoView).not.toHaveBeenCalled();
    component.revealIfActive(true, link);
    grow();
    expect(link.scrollIntoView).toHaveBeenCalledTimes(2);
    expect(link.scrollIntoView).toHaveBeenLastCalledWith({block: 'nearest', inline: 'nearest'});
    injector.destroy();
    expect(disconnect).toHaveBeenCalledOnce();
  });

  it('puts Workspaces second, between Experts and Skills', () => {
    const {tabs} = create().component;
    expect(tabs.map((t) => t.path)).toEqual(['/experts', '/workspaces', '/skills', '/datasources', '/contacts', '/voice-pipelines']);
    expect(tabs[1].labelKey).toBe('nav.workspaces');
  });
});
