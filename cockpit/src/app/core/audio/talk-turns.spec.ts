import { describe, expect, it } from 'vitest';
import { LiveTalkLine } from './live-talk-client';
import { TalkTurns } from './talk-turns';

const line = (speaker: 'user' | 'assistant', text = 'x'): LiveTalkLine => ({ id: '', speaker, text, final: true });
const HELLO = line('assistant', 'Hello.');
const ROOM = line('user', 'Is a room free?');
const MOMENT = line('assistant', 'One moment.');
const THANKS = line('user', 'Thank you.');

/** As the gateway sends it, every number another one. */
const TIMING = {
  type: 'timing', turn: 1, turn_wait_ms: 412, stt_ms: 131, llm_first_token_ms: 207, llm_first_text_ms: 253,
  tts_first_audio_ms: 188, first_audio_ms: 853, delegated: false, answer_ms: null,
};

describe("the gateway's own times", () => {
  it('stand under what the person said, stage by stage', () => {
    const talk = new TalkTurns(7000);
    talk.told(TIMING, [HELLO, ROOM]);
    expect(talk.turns).toEqual([
      {
        turn: 1, line: 1, firstMs: 853, answerMs: null, delegated: false, pageMs: null,
        stages: { turnMs: 412, hearingMs: 131, modelMs: 253, voiceMs: 188 },
      },
    ]);
  });

  it('grow when the turn comes again, and stay in their place', () => {
    const talk = new TalkTurns(7000);
    talk.told(TIMING, [HELLO, ROOM]);
    talk.told({ ...TIMING, delegated: true }, [HELLO, ROOM, MOMENT]);
    talk.told({ ...TIMING, delegated: true, answer_ms: 8461 }, [HELLO, ROOM, MOMENT, THANKS]);
    expect(talk.turns).toHaveLength(1);
    expect(talk.turns[0]).toMatchObject({ line: 1, delegated: true, answerMs: 8461, firstMs: 853 });
  });

  it('get what this page added, from the first sound after them', () => {
    const talk = new TalkTurns(7000);
    talk.sounded(91); // the greeting answers nobody
    talk.told(TIMING, [HELLO, ROOM]);
    expect(talk.turns[0].pageMs).toBeNull();
    talk.sounded(64);
    talk.sounded(33); // its second sentence
    expect(talk.turns[0].pageMs).toBe(64);
  });

  it('a message without a turn is none', () => {
    const talk = new TalkTurns(7000);
    talk.told({ type: 'something_later' }, [ROOM]);
    expect(talk.turns).toEqual([]);
  });
});

describe('the times this page takes of GPT-Live', () => {
  it('from the last moment the person was heard', () => {
    const talk = new TalkTurns(7000);
    talk.soundedDirectly(1_000, null, [HELLO]); // the greeting
    talk.soundedDirectly(5_640, 5_000, [HELLO, ROOM]);
    talk.soundedDirectly(8_000, 5_000, [HELLO, ROOM, MOMENT]); // it goes on after a pause
    expect(talk.turns).toEqual([
      { turn: 1, line: 1, firstMs: 640, answerMs: null, delegated: false, stages: null, pageMs: null },
    ]);
  });

  it("the agent's answer is the first new sound after the test's wait", () => {
    const talk = new TalkTurns(7000);
    talk.soundedDirectly(5_640, 5_000, [ROOM]);
    talk.asked(6_100, 5_000, [ROOM]);
    talk.soundedDirectly(9_000, 5_000, [ROOM, MOMENT]); // "still looking"
    expect(talk.turns[0]).toMatchObject({ delegated: true, answerMs: null });
    talk.soundedDirectly(13_900, 5_000, [ROOM, MOMENT]);
    expect(talk.turns).toHaveLength(1);
    expect(talk.turns[0]).toMatchObject({ firstMs: 640, answerMs: 8_900 });
  });

  it('also when the person said something in between', () => {
    const talk = new TalkTurns(7000);
    talk.asked(5_200, 5_000, [ROOM]);
    talk.soundedDirectly(5_800, 5_000, [ROOM]);
    talk.soundedDirectly(9_500, 9_000, [ROOM, MOMENT, THANKS]);
    talk.soundedDirectly(12_500, 9_000, [ROOM, MOMENT, THANKS]);
    expect(talk.turns).toMatchObject([
      { line: 0, firstMs: 800, delegated: true, answerMs: 7_500 },
      { line: 2, firstMs: 500, delegated: false, answerMs: null },
    ]);
  });

  it('a voice that is silent until the answer has one time', () => {
    const talk = new TalkTurns(200);
    talk.asked(5_200, 5_000, [ROOM]);
    talk.soundedDirectly(5_900, 5_000, [ROOM]);
    expect(talk.turns[0]).toMatchObject({ firstMs: 900, answerMs: 900 });
  });

  it('a voice that sounds while the person speaks answers nothing', () => {
    const talk = new TalkTurns(7000);
    talk.soundedDirectly(5_050, 5_000, [ROOM]);
    expect(talk.turns).toEqual([]);
  });
});

describe('the place of a turn whose words come later than its sound', () => {
  it('is what the person said, once it is written', () => {
    const talk = new TalkTurns(7000);
    talk.soundedDirectly(5_640, 5_000, [HELLO]);
    expect(talk.turns[0].line).toBeNull();
    talk.written([HELLO, MOMENT]);
    expect(talk.turns[0].line).toBeNull();
    talk.written([HELLO, MOMENT, ROOM]);
    expect(talk.turns[0].line).toBe(2);
  });

  it('is not what an earlier turn has answered', () => {
    const talk = new TalkTurns(7000);
    talk.soundedDirectly(5_640, 5_000, [ROOM]);
    talk.soundedDirectly(9_300, 9_000, [ROOM, MOMENT]);
    expect(talk.turns.map(({ line: place }) => place)).toEqual([0, null]);
    talk.written([ROOM, MOMENT, THANKS]);
    expect(talk.turns.map(({ line: place }) => place)).toEqual([0, 2]);
  });

  it('does not take the next words when it never got any', () => {
    const talk = new TalkTurns(7000);
    talk.soundedDirectly(5_640, 5_000, [HELLO]);
    talk.soundedDirectly(9_300, 9_000, [HELLO, MOMENT]);
    talk.written([HELLO, MOMENT, ROOM]);
    expect(talk.turns.map(({ line: place }) => place)).toEqual([1, 2]);
  });
});
