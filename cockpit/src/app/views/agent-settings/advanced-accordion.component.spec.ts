import {beforeAll, describe, expect, it} from 'vitest';
import {signal, ɵresolveComponentResources} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {TranslocoService, TranslocoTestingModule} from '@jsverse/transloco';
import {of} from 'rxjs';
import en from '../../../assets/i18n/en.json';
import {ModelService} from '../../core/services/model.service';
import {AdvancedAccordionComponent} from './advanced-accordion.component';

/**
 * Create the component under TestBed with its `backendOverride` input stubbed
 * by a writable signal.
 *
 * The backend selector itself is a level-1 control owned by
 * ExecutionGroupComponent (see execution-group.component.spec.ts) — this
 * section only consumes the choice, so the tests drive it through the input.
 * Signal inputs cannot be set through `setInput()` in this pipeline, so the
 * input is replaced by a closure over a real signal to stay reactive; same
 * workaround, and same reason, as live-mode.spec.ts.
 */
function createComponent() {
  const mockTransloco = {
    translate: (key: string) => key,
    langChanges$: of('en'),
    getActiveLang: () => 'en',
  };

  TestBed.configureTestingModule({
    providers: [
      AdvancedAccordionComponent,
      {provide: TranslocoService, useValue: mockTransloco},
    ],
  });

  const component = TestBed.inject(AdvancedAccordionComponent);
  const backend = signal<string | null>(null);
  Object.defineProperty(component, 'backendOverride', {value: () => backend()});
  return {component, backend};
}

describe('AdvancedAccordionComponent — lite workspace gating', () => {
  it('isLiteBackend / isNoneBackend track the backend chosen in Execution', () => {
    const {component, backend} = createComponent();
    // No override resolves to the 'sandbox' config default.
    expect(component.isLiteBackend()).toBe(false);
    expect(component.isNoneBackend()).toBe(false);

    backend.set('vm');
    expect(component.isLiteBackend()).toBe(false);

    backend.set('virtual');
    expect(component.isLiteBackend()).toBe(true);
    expect(component.isNoneBackend()).toBe(false);

    backend.set('none');
    expect(component.isLiteBackend()).toBe(true);
    expect(component.isNoneBackend()).toBe(true);
  });

  it('omits shell/git overrides for a virtual backend but keeps file limits', () => {
    const {component, backend} = createComponent();
    backend.set('virtual');
    component.gitVersioning.set(true);
    component.shellMode.set('persistent');
    component.maxReadWords.set(5000);

    const o = component.getOverrides() as Record<string, any>;
    // `workspace.backend` is the Execution group's to emit, not this one's.
    expect(o['workspace'].backend).toBeUndefined();
    expect(o['workspace'].git_versioning).toBeUndefined();
    expect(o['workspace'].max_read_words).toBe(5000); // virtual keeps file tools
    expect(o['shell']).toBeUndefined();
    // No `browser` fragment on any tier: this group's two browser toggles were
    // `browse_website` knobs and nothing read them.
    expect(o['browser']).toBeUndefined();
  });

  it('omits file-size limits for a none backend', () => {
    const {component, backend} = createComponent();
    backend.set('none');
    component.maxReadWords.set(5000);
    component.maxWriteWords.set(2000);

    const o = component.getOverrides() as Record<string, any>;
    expect(o['workspace']).toBeUndefined();
  });

  it('keeps shell and git overrides for a sandbox backend', () => {
    const {component, backend} = createComponent();
    backend.set('sandbox');
    component.shellMode.set('persistent');
    component.gitVersioning.set(true);

    const o = component.getOverrides() as Record<string, any>;
    expect(o['shell'].mode).toBe('persistent');
    expect(o['workspace'].git_versioning).toBe(true);
  });
});

describe('AdvancedAccordionComponent — VM sizing', () => {
  it('emits VM sizing whenever the effective backend is vm', () => {
    const {component, backend} = createComponent();
    backend.set('vm');
    component.vmCpuCores.set(4);
    component.vmMemory.set(8);

    const o = component.getOverrides() as Record<string, any>;
    expect(o['workspace'].vm).toEqual({cpu_cores: 4, memory: '8Gi'});
  });

  it('emits the VM disk size next to cores and memory', () => {
    const {component, backend} = createComponent();
    backend.set('vm');
    component.vmDiskSize.set(120);

    const o = component.getOverrides() as Record<string, any>;
    expect(o['workspace'].vm).toEqual({disk_size: '120Gi'});
  });

  it('leaves disk_size out until the user sets it', () => {
    const {component, backend} = createComponent();
    backend.set('vm');
    component.vmMemory.set(8);

    const o = component.getOverrides() as Record<string, any>;
    expect(o['workspace'].vm).toEqual({memory: '8Gi'});
    expect(component.resolvedVmDiskSize()).toBeNull();
  });

  it('turns a numeric 100 into 100Gi for both VM fields', () => {
    const {component, backend} = createComponent();
    backend.set('vm');
    component.vmMemory.set(100);
    component.vmDiskSize.set(100);

    expect(component.vmSizingValid()).toBe(true);
    expect((component.getOverrides() as any).workspace.vm).toEqual({memory: '100Gi', disk_size: '100Gi'});
  });

  it('displays existing quantities in GiB and refuses unitless defaults', () => {
    const {component, backend} = createComponent();
    const config = signal<Record<string, unknown>>({workspace: {vm: {memory: '512Mi', disk_size: '2Ti'}}});
    Object.defineProperty(component, 'config', {value: () => config()});
    backend.set('vm');

    expect(component.resolvedVmMemory()).toBe(0.5);
    expect(component.resolvedVmDiskSize()).toBe(2048);
    expect(component.getOverrides()).toEqual({});

    config.set({workspace: {vm: {memory: '100'}}});
    expect(component.vmSizingValid()).toBe(false);
    component.vmMemory.set(100);
    expect(component.vmSizingValid()).toBe(true);
  });

  it('blocks zero, fractions, and non-finite VM sizes', () => {
    const {component, backend} = createComponent();
    backend.set('vm');
    for (const invalid of [0, -1, 1.5, Number.POSITIVE_INFINITY]) {
      component.vmMemory.set(invalid);
      expect(component.vmSizingValid()).toBe(false);
    }
    component.vmMemory.set(8);
    component.vmDiskSize.set(0);
    expect(component.vmSizingValid()).toBe(false);
    backend.set('sandbox');
    expect(component.vmSizingValid()).toBe(true);
  });

  it('drops VM sizing once the backend moves off vm', () => {
    const {component, backend} = createComponent();
    backend.set('vm');
    component.vmCpuCores.set(4);

    backend.set('sandbox');
    const o = component.getOverrides() as Record<string, any>;
    expect(o['workspace']?.vm).toBeUndefined();
  });

  it('neither shows nor emits VM sizing when the picker owns the workspace', () => {
    const {component, backend} = createComponent();
    backend.set('vm');
    Object.defineProperty(component, 'vmSizing', {value: () => false});
    component.vmCpuCores.set(4);
    expect(component.getOverrides()['workspace']).toBeUndefined();
    expect(component.vmSizingValid()).toBe(true);
  });
});

/**
 * The auxiliary Model field used to fall back to a hardcoded
 * `RedHatAI/gemma-4-31B-it-FP8-Dynamic`, as its value and its placeholder, on
 * every install whose config named no auxiliary model, including installs
 * that never run that model
 * (auxiliary_model_field_shows_stale_gemma_default.md). Mounted for real, with
 * every section open (`flat`), so the assertion is on what is on screen.
 */
describe('AdvancedAccordionComponent — auxiliary model field', () => {
  beforeAll(async () => {
    // The icon component in its imports has a styleUrl; resolve it the way
    // the other mounted specs in this folder do.
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  async function mount(config: Record<string, unknown>) {
    TestBed.resetTestingModule();
    TestBed.configureTestingModule({
      imports: [
        AdvancedAccordionComponent,
        TranslocoTestingModule.forRoot({
          langs: {en},
          translocoConfig: {availableLangs: ['en'], defaultLang: 'en'},
        }),
      ],
      providers: [{provide: ModelService, useValue: {reasoningByModel: signal({})}}],
    });
    const fixture = TestBed.createComponent(AdvancedAccordionComponent);
    // Signal inputs cannot be set through setInput() in this pipeline.
    Object.defineProperty(fixture.componentInstance, 'flat', {value: () => true});
    Object.defineProperty(fixture.componentInstance, 'config', {value: () => config});
    fixture.detectChanges();
    await fixture.whenStable();
    fixture.detectChanges();
    const root = fixture.nativeElement as HTMLElement;
    const field = root.querySelector<HTMLInputElement>('input[type="text"]');
    if (!field) throw new Error('no auxiliary model field');
    return {fixture, root, field};
  }

  /** Everything on screen, including what inputs show as values and placeholders. */
  function onScreen(root: HTMLElement): string {
    const inputs = Array.from(root.querySelectorAll('input'))
      .map((input) => `${input.value} ${input.placeholder}`);
    return [root.textContent ?? '', ...inputs].join(' ');
  }

  it('never renders the literal Gemma id when the config names no auxiliary model', async () => {
    const {root, field, fixture} = await mount({});

    expect(onScreen(root)).not.toMatch(/gemma/i);
    expect(field.value).toBe('');
    expect(field.placeholder).toBe(en.advanced.hints.auxModelFromDeployment);
    expect(fixture.componentInstance.resolvedAuxModel()).toBeNull();
    // An untouched field sends nothing: the deployment's pin applies at dispatch.
    expect(fixture.componentInstance.getOverrides()['auxiliary']).toBeUndefined();
  });

  it('shows the auxiliary model the config carries', async () => {
    const {field} = await mount({auxiliary: {model: 'openrouter/anthropic/claude-sonnet-5.5'}});

    expect(field.value).toBe('openrouter/anthropic/claude-sonnet-5.5');
  });
});

/**
 * A New Job prefill (a changed expert, or a default expert that resolves after
 * the user already picked) drops the picked reasoning level: levels do not
 * carry over between model families. It says so, like the session form does.
 * Rendered, so the assertions cover the notice and its text on screen.
 */
describe('AdvancedAccordionComponent — a reasoning pick lost to a prefill', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  function mount() {
    TestBed.resetTestingModule();
    TestBed.configureTestingModule({
      imports: [
        AdvancedAccordionComponent,
        TranslocoTestingModule.forRoot({
          langs: {en},
          translocoConfig: {availableLangs: ['en'], defaultLang: 'en'},
        }),
      ],
      providers: [{provide: ModelService, useValue: {reasoningByModel: signal({})}}],
    });
    const fixture = TestBed.createComponent(AdvancedAccordionComponent);
    // Signal inputs cannot be set through setInput() in this pipeline.
    Object.defineProperty(fixture.componentInstance, 'flat', {value: () => true});
    fixture.detectChanges();
    const root = fixture.nativeElement as HTMLElement;
    const component = fixture.componentInstance;
    return {
      component,
      reset: () => root.querySelector<HTMLButtonElement>('.field-row .reset-btn')!,
      prefill: (llm: Record<string, unknown>) => {
        component.prefillFromConfig({llm});
        fixture.detectChanges();
      },
      pick: (level: string) => {
        component.onReasoningChange(level);
        fixture.detectChanges();
      },
      render: () => fixture.detectChanges(),
      notice: () => root.querySelector('.reasoning-reset-notice span')?.textContent?.trim() ?? null,
    };
  }

  it('says that the pick did not carry over, and still resets it', () => {
    const {component, prefill, pick, notice} = mount();
    prefill({});
    pick('high');
    expect(notice()).toBeNull();

    prefill({});

    expect(component.reasoning()).toBeNull();
    expect(notice()).toBe(en.agentSettings.model.reasoningResetNotice);
  });

  it('says so too when the next expert brings its own level', () => {
    const {component, prefill, pick, notice} = mount();
    pick('high');

    prefill({reasoning_level: 'low'});

    expect(component.reasoning()).toBe('low');
    expect(notice()).toBe(en.agentSettings.model.reasoningResetNotice);
  });

  it('stays quiet when no pick was lost', () => {
    const {component, prefill, pick, notice} = mount();
    // A level an expert brought is not the user's pick.
    prefill({reasoning_level: 'high'});
    prefill({reasoning_level: 'low'});
    expect(notice()).toBeNull();

    // Opening the select while it shows no level picks nothing.
    prefill({});
    component.pinReasoning();
    prefill({reasoning_level: 'low'});
    expect(notice()).toBeNull();

    // The next expert has the picked level.
    pick('high');
    prefill({reasoning_level: 'high'});
    expect(notice()).toBeNull();

    // The user reset the whole section; the prefill after it is part of that.
    pick('medium');
    component.resetAll();
    prefill({reasoning_level: 'low'});
    expect(notice()).toBeNull();
  });

  it('goes away with the next pick or reset, and stays through a second prefill', () => {
    const {component, reset, prefill, pick, render, notice} = mount();
    pick('high');
    prefill({});
    prefill({});
    expect(notice()).not.toBeNull();

    pick('low');
    expect(notice()).toBeNull();

    prefill({reasoning_level: 'medium'});
    expect(notice()).not.toBeNull();
    reset().click();
    render();
    expect(notice()).toBeNull();

    pick('high');
    prefill({reasoning_level: 'medium'});
    expect(notice()).not.toBeNull();
    // Opening the select confirms the level it shows. Called directly: like
    // signal inputs, the directive's signal output is not wired up here.
    component.pinReasoning();
    render();
    expect(notice()).toBeNull();
  });
});

describe('AdvancedAccordionComponent — what an untouched inference field shows', () => {
  function build(inputs: Record<string, unknown>) {
    TestBed.resetTestingModule();
    TestBed.configureTestingModule({
      providers: [{provide: ModelService, useValue: {reasoningByModel: signal({
        'claude-opus-5': {method: 'effort_enum', default: 'xhigh', options: ['low', 'high', 'xhigh']},
        'minimax-m2': {method: 'none', default: null, options: []},
      })}}],
    });
    const component = TestBed.runInInjectionContext(() => new AdvancedAccordionComponent());
    for (const [name, value] of Object.entries({
      settingsMatrix: {default: {temperature: 0}, 'claude-opus-5': {temperature: 1}},
      config: {llm: {model: 'gpt-5.4', temperature: 0.2, top_k: 7, reasoning_level: 'high'}},
      modelOverride: 'claude-opus-5',
      ...inputs,
    })) Object.defineProperty(component, name, {value: () => value});
    return component;
  }

  it("the Expert's own values while they stand", () => {
    const component = build({standingInference: {temperature: 0.2, top_k: 7, reasoning_level: 'high'}});
    expect([component.resolvedTemp(), component.resolvedTopK(), component.resolvedReasoning()]).toEqual([0.2, 7, 'high']);
  });

  it("the model's own once a model change replaced them", () => {
    const component = build({droppedInference: ['temperature', 'top_k']});
    expect([component.resolvedTemp(), component.resolvedTopK(), component.resolvedReasoning()]).toEqual([1, null, 'xhigh']);
  });

  it('no level for a model without one', () => {
    expect(build({modelOverride: 'minimax-m2'}).resolvedReasoning()).toBeNull();
  });
});
