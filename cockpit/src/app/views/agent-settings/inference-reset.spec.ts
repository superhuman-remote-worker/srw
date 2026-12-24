import {signal} from '@angular/core';
import {describe, expect, it} from 'vitest';
import {InferenceReset, StartingInference} from './inference-reset';

const effort = (options: string[]) => ({method: 'effort_enum', default: 'high', options});

function setup(start: StartingInference = {model: 'claude-sonnet-5', llm: {}}) {
  const model = signal<string | null>('claude-sonnet-5');
  const picks = {
    temperature: signal<number | null>(null),
    top_p: signal<number | null>(null),
    reasoning_level: signal<string | null>(null),
  };
  const reset = new InferenceReset({
    model, start: () => start, picks: () => picks,
    reasoning: () => ({
      'gpt-5.6': effort(['low', 'medium', 'high']),
      'claude-opus-5': effort(['low', 'medium', 'high', 'xhigh', 'max']),
      'minimax-m2': {method: 'none', default: null, options: []},
    }),
  });
  const change = (to: string | null) => {
    const from = model();
    model.set(to);
    reset.modelChanged(from);
  };
  return {picks, reset, change};
}

describe('InferenceReset', () => {
  it('takes pinned values back when the family changes, and Undo returns them', () => {
    const {picks, reset, change} = setup();
    picks.temperature.set(0.2);
    picks.top_p.set(0.5);
    change('gpt-5.6');
    expect([picks.temperature(), picks.top_p()]).toEqual([null, null]);
    expect(reset.notice()).toEqual({count: 2, model: 'gpt-5.6'});
    reset.undo();
    expect([picks.temperature(), picks.top_p()]).toEqual([0.2, 0.5]);
    expect(reset.notice()).toBeNull();
  });

  it('resets nothing within the family', () => {
    const {picks, reset, change} = setup({model: 'claude-sonnet-5', llm: {top_k: 4}});
    picks.temperature.set(0.2);
    picks.reasoning_level.set('max');
    change('claude-sonnet-5-5');
    expect([picks.temperature(), picks.reasoning_level()]).toEqual([0.2, 'max']);
    expect(reset.standing()).toEqual({top_k: 4});
    expect(reset.notice()).toBeNull();
  });

  it('keeps a reasoning level the new model offers, and drops one it does not', () => {
    const {picks, reset, change} = setup();
    picks.reasoning_level.set('max');
    change('claude-opus-5');
    expect(picks.reasoning_level()).toBe('max');
    change('gpt-5.6');
    expect(picks.reasoning_level()).toBeNull();
    expect(reset.notice()).toEqual({count: 1, model: 'gpt-5.6'});
    // A model nobody described: nothing says it lacks the level.
    picks.reasoning_level.set('high');
    change('llama-unknown');
    expect(picks.reasoning_level()).toBe('high');
  });

  it("the starting values go with their model: the template's own, not only picks", () => {
    const {reset, change} = setup({
      model: 'claude-sonnet-5', llm: {model: 'claude-sonnet-5', temperature: 0.1, reasoning_level: 'low'},
    });
    change('gpt-5.6');
    expect(reset.dropped()).toEqual(['temperature']);
    expect(reset.standing()).toEqual({model: 'claude-sonnet-5', reasoning_level: 'low'});
    expect(reset.notice()).toEqual({count: 1, model: 'gpt-5.6'});
    reset.undo();
    expect(reset.dropped()).toEqual([]);
    // The next change starts over.
    change('minimax-m2');
    expect(reset.dropped()).toEqual(['temperature', 'reasoning_level']);
  });

  it('going back to the first model brings everything back', () => {
    const {picks, reset, change} = setup({model: 'claude-sonnet-5', llm: {top_k: 4}});
    picks.temperature.set(0.2);
    change('gpt-5.6');
    change('minimax-m2');
    expect(reset.notice()).toEqual({count: 2, model: 'minimax-m2'});
    change('claude-sonnet-5');
    expect(picks.temperature()).toBe(0.2);
    expect(reset.dropped()).toEqual([]);
    expect(reset.notice()).toBeNull();
  });

  it('going back after Undo loses nothing: the starting values hold again', () => {
    const {picks, reset, change} = setup({model: 'claude-sonnet-5', llm: {temperature: 0.1}});
    change('gpt-5.6');
    reset.undo();
    expect(picks.temperature()).toBe(0.1);
    change('claude-sonnet-5');
    expect(picks.temperature()).toBeNull();
    expect(reset.standing()).toEqual({temperature: 0.1});
    expect(reset.notice()).toBeNull();
  });

  it('a value set again after the reset is no longer counted, nor overwritten by Undo', () => {
    const {picks, reset, change} = setup({model: 'claude-sonnet-5', llm: {temperature: 0.1}});
    picks.temperature.set(0.2);
    picks.top_p.set(0.5);
    change('gpt-5.6');
    picks.temperature.set(0.9);
    expect(reset.notice()).toEqual({count: 1, model: 'gpt-5.6'});
    reset.undo();
    expect([picks.temperature(), picks.top_p()]).toEqual([0.9, 0.5]);
  });

  it('starts over with the form', () => {
    const {picks, reset, change} = setup();
    picks.temperature.set(0.2);
    change('gpt-5.6');
    reset.clear();
    expect(reset.notice()).toBeNull();
    change('claude-sonnet-5');
    expect(picks.temperature()).toBeNull();
  });
});
