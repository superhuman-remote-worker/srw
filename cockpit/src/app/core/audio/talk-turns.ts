import { LiveTalkLine } from './live-talk-client';

/**
 * How long each answer took in a talk that tries a voice out,
 * knowledge-base/knowledge/features/browser_live_talk.md §4.11 step 3.
 *
 * The voice gateway measures its own voices and tells the page (`timing` in
 * docs/voice-gateway.md, the same numbers as in its log). GPT-Live tells a page
 * nothing, so there the page takes the times itself, from the last moment it
 * heard the person: right to about a tenth of a second.
 */
export interface TalkTurn {
  turn: number;
  /** What the person said, as a place in the talk's lines; null while it is not written yet. */
  line: number | null;
  /** From the end of what the person said to the voice's first sound. */
  firstMs: number | null;
  /** The same to the agent's answer, when the voice asked it. */
  answerMs: number | null;
  delegated: boolean;
  /** What the first sound waited for. Null: only this page measured, from outside. */
  stages: TalkStages | null;
  /** On top of it: from the first sound's arrival here to the loudspeaker. */
  pageMs: number | null;
}

export interface TalkStages {
  /** Until it was clear that the person had finished. */
  turnMs: number | null;
  /** The part of it that the recognition took. */
  hearingMs: number | null;
  /** The talking model, to its first words. */
  modelMs: number | null;
  /** The speech model, to its first sound. */
  voiceMs: number | null;
}

/** A sound that comes sooner after the person was heard is no answer to them. */
const TOO_SOON_MS = 100;

const ms = (value: unknown): number | null => (typeof value === 'number' ? value : null);

/** Keeps the turns of one talk. Every change makes a new list. */
export class TalkTurns {
  turns: readonly TalkTurn[] = [];
  /** Of the direct way's turns: when the person was last heard, and when the voice asked the agent. */
  private readonly times = new Map<number, { heardAt: number; askedAt: number | null }>();

  /** `answerDelayMs`: how long the test's stand-in for the agent waits. */
  constructor(private readonly answerDelayMs: number) {}

  /** The gateway's `timing`; the same turn comes again when more is known. */
  told(message: Record<string, unknown>, lines: readonly LiveTalkLine[]): void {
    const turn = ms(message['turn']);
    if (turn === null) return;
    const times = {
      firstMs: ms(message['first_audio_ms']),
      answerMs: ms(message['answer_ms']),
      delegated: message['delegated'] === true,
      stages: {
        turnMs: ms(message['turn_wait_ms']),
        hearingMs: ms(message['stt_ms']),
        modelMs: ms(message['llm_first_text_ms']),
        voiceMs: ms(message['tts_first_audio_ms']),
      },
    };
    if (this.turns.some((known) => known.turn === turn)) this.change(turn, times);
    else this.add({ turn, line: null, pageMs: null, ...times }, lines);
  }

  /** The gateway's voice begins to sound; the first time after a turn's `timing` is its answer. */
  sounded(waitedMs: number): void {
    const last = this.turns.at(-1);
    if (last?.stages && last.pageMs === null) this.change(last.turn, { pageMs: waitedMs });
  }

  /** GPT-Live begins to sound, at `now`; the person was last heard at `heardAt`. */
  soundedDirectly(now: number, heardAt: number | null, lines: readonly LiveTalkLine[]): void {
    const asked = this.turns.filter((turn) => turn.delegated && turn.answerMs === null).at(-1);
    const { askedAt = null, heardAt: askedFrom = 0 } = (asked && this.times.get(asked.turn)) ?? {};
    if (asked && askedAt !== null && now - askedAt >= this.answerDelayMs) {
      const answerMs = Math.round(now - askedFrom);
      this.change(asked.turn, { answerMs, firstMs: asked.firstMs ?? answerMs });
      return;
    }
    if (heardAt === null || now - heardAt < TOO_SOON_MS) return;
    const turn = this.of(heardAt, lines);
    if (turn.firstMs === null) this.change(turn.turn, { firstMs: Math.round(now - heardAt) });
  }

  /** GPT-Live asks the agent. */
  asked(now: number, heardAt: number | null, lines: readonly LiveTalkLine[]): void {
    const turn = heardAt === null ? this.turns.at(-1) : this.of(heardAt, lines);
    if (!turn) return;
    this.times.get(turn.turn)!.askedAt = now;
    this.change(turn.turn, { delegated: true });
  }

  /** The talk's lines have grown: what a turn answers may be written now. */
  written(lines: readonly LiveTalkLine[]): void {
    const last = this.turns.at(-1);
    if (last?.line !== null) return;
    const line = this.said(lines);
    if (line !== null) this.change(last.turn, { line });
  }

  /** The turn that began when the person was heard last. */
  private of(heardAt: number, lines: readonly LiveTalkLine[]): TalkTurn {
    const last = this.turns.at(-1);
    if (last && this.times.get(last.turn)?.heardAt === heardAt) return last;
    const turn = (last?.turn ?? 0) + 1;
    this.times.set(turn, { heardAt, askedAt: null });
    return this.add(
      { turn, line: null, firstMs: null, answerMs: null, delegated: false, stages: null, pageMs: null },
      lines,
    );
  }

  private add(turn: TalkTurn, lines: readonly LiveTalkLine[]): TalkTurn {
    const before = this.turns.at(-1);
    // Nothing was ever written of what it answered: it stays where the talk had got to.
    if (before?.line === null) this.change(before.turn, { line: Math.max(0, lines.length - 1) });
    this.turns = [...this.turns, turn];
    this.written(lines);
    return this.turns.at(-1)!;
  }

  /** What the person said last, unless an earlier turn has answered it. */
  private said(lines: readonly LiveTalkLine[]): number | null {
    const line = lines.map(({ speaker }) => speaker).lastIndexOf('user');
    const taken = this.turns.reduce((most, turn) => Math.max(most, turn.line ?? -1), -1);
    return line > taken ? line : null;
  }

  private change(turn: number, change: Partial<TalkTurn>): void {
    this.turns = this.turns.map((known) => (known.turn === turn ? { ...known, ...change } : known));
  }
}
