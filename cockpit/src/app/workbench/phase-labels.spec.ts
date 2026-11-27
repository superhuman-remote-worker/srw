import {readFileSync} from 'node:fs';
import {fileURLToPath} from 'node:url';
import {dirname, join} from 'node:path';
import {describe, expect, it} from 'vitest';

// A job without phases never leaves its first phase, so an agent that
// labelled every row with the current phase wrote "strategic" on all of
// them: Chat History showed "#13 STRATEGIC iter 12" and an expanded Agent
// Activity row "Phase: strategic (0)" on a job whose setting says "no
// phases". The agent no longer labels such a job's rows, and the two panels
// show a stored label only for a job that plans in phases
// (JobContextService.plansInPhases; the components' `showPhase`).
//
// Templates cannot be rendered with bound inputs in this pipeline, so the
// three places a phase reaches the screen are read as text.

const app = join(dirname(fileURLToPath(import.meta.url)), '..');
const read = (rel: string) => readFileSync(join(app, rel), 'utf8');

describe('a stored phase label is shown only for a job that plans in phases', () => {
  const chat = read('views/chat-history/chat-history.component.ts');
  const activity = read('workbench/components/agent-activity/agent-activity.component.ts');

  it('Chat History: the badge of a turn', () => {
    const badge = chat.indexOf('[tone]="phaseTone(t.entry.phase)"');
    expect(badge).toBeGreaterThan(-1);
    const guard = chat.lastIndexOf('@if (', badge);
    expect(chat.slice(guard, badge)).toContain('@if (showPhase() && t.entry.phase) {');
    // No badge for a turn without a phase: there is no "unknown" phase.
    expect(chat).not.toContain('phaseUnknown');
  });

  it('Agent Activity: the "Phase:" line of an expanded row', () => {
    const line = activity.indexOf('<span class="detail-label">Phase:</span>');
    expect(line).toBeGreaterThan(-1);
    const guard = activity.lastIndexOf('@if (', line);
    // `phaseLabel` gives the label only when the row's phase is one: a
    // phase_complete row carries an object there (agent-activity spec).
    expect(activity.slice(guard, line)).toContain(
      '@if (showPhase() && phaseLabel(detail); as phase) {',
    );
  });

  it('Agent Activity: the phase tint of a row', () => {
    expect(activity).toContain(`[class.phase-strategic]="showPhase() && entry.phase === 'strategic'"`);
    expect(activity).toContain(`[class.phase-tactical]="showPhase() && entry.phase === 'tactical'"`);
  });

  it('both panels ask the job list, not the row', () => {
    for (const source of [chat, activity]) {
      expect(source).toContain(
        'readonly showPhase = computed(() => this.jobContext.plansInPhases(this.data.currentJobId()));',
      );
    }
  });
});
