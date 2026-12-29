import { describe, expect, it } from 'vitest';
import { loudness, pitch, sine, voiceFrames, workletProcessor } from './fixtures/live-audio.fixture';

/**
 * The sound's part of a live talk, run as the browser runs it: 128 samples at a
 * time, at the device's own rate. Judged by sound: pitch, length, loudness.
 */
const RATES = [16_000, 24_000, 44_100, 48_000, 96_000];

interface Report {
  played: number;
  input: number;
  voice: number;
}

function thread(sampleRate: number, bufferMs = 60) {
  const frames: ArrayBuffer[] = [];
  const reports: Report[] = [];
  const flushed: number[] = [];
  const processor = workletProcessor(sampleRate, bufferMs, (data) => {
    if (data instanceof ArrayBuffer) frames.push(data);
    else if ('flushed' in (data as object)) flushed.push((data as { flushed: number }).flushed);
    else reports.push(data as Report);
  });
  let time = 0;
  return {
    frames,
    reports,
    flushed,
    tell: processor.tell,
    /** `null`: nobody is connected to the input. */
    run(ms: number, person: ((seconds: number) => number) | null = () => 0): Float32Array {
      const played: number[] = [];
      const until = time + (ms / 1000) * sampleRate;
      for (; time < until; time += 128) {
        const input = Float32Array.from({ length: 128 }, (_, i) => person?.((time + i) / sampleRate) ?? 0);
        const output = new Float32Array(128);
        processor.process(person ? [[input]] : [[]], [[output]]);
        played.push(...output);
      }
      return Float32Array.from(played);
    },
    sent(): Float32Array {
      return Float32Array.from(frames.flatMap((frame) => [...new Int16Array(frame)]), (v) => v / 32768);
    },
  };
}

const middle = (samples: Float32Array) =>
  samples.subarray(Math.round(samples.length * 0.2), Math.round(samples.length * 0.8));

describe.each(RATES)('the microphone at %i Hz', (rate) => {
  it('goes out as 16 kHz with its pitch, its loudness and its length', () => {
    const audio = thread(rate);
    audio.run(2000, sine(441.7, 0.4));
    const sent = audio.sent();
    expect(audio.frames.every((frame) => frame.byteLength === 640)).toBe(true);
    // Two seconds, less the frame that is not full yet.
    expect(sent.length).toBeGreaterThan(32_000 - 2 * 320);
    expect(sent.length).toBeLessThanOrEqual(32_100);
    expect(pitch(middle(sent), 16_000)).toBeCloseTo(441.7, 1);
    expect(loudness(middle(sent))).toBeCloseTo(0.4 / Math.SQRT2, 2);
  });
});

describe('the microphone', () => {
  it('loses what 16 kHz cannot carry instead of folding it back as another tone', () => {
    const audio = thread(48_000);
    // Without a filter 11 kHz comes out as a clear 5 kHz.
    audio.run(1000, sine(11_000, 0.8));
    expect(loudness(middle(audio.sent()))).toBeLessThan(0.001);
  });

  it('is cut at full loudness, not wrapped around to the other side', () => {
    const audio = thread(48_000);
    audio.run(500, sine(200, 1.6));
    const steps = audio.sent().reduce((most, v, i, all) => Math.max(most, i ? Math.abs(v - all[i - 1]) : 0), 0);
    expect(steps).toBeLessThan(0.3);
  });

  it('sends silence while it is muted, and while nobody is connected', () => {
    const audio = thread(48_000);
    audio.tell({ mute: true });
    audio.run(200, sine(440));
    expect(audio.frames.length).toBeGreaterThanOrEqual(9);
    expect(loudness(audio.sent())).toBe(0);
    expect(audio.reports.every((report) => report.input === 0)).toBe(true);

    audio.tell({ mute: false });
    audio.run(200, sine(440));
    expect(loudness(audio.sent().subarray(-3200))).toBeGreaterThan(0.3);

    const alone = thread(48_000);
    alone.run(1000, null);
    expect(alone.frames.length).toBeGreaterThanOrEqual(49);
  });
});

describe.each(RATES)('the voice on a device of %i Hz', (rate) => {
  it('plays with its pitch, its loudness and its length, and counts all of it as played', () => {
    const audio = thread(rate);
    for (const frame of voiceFrames(523.3, 1000, 0.6)) audio.tell(frame);
    const heard = audio.run(1200);
    const first = heard.findIndex((v) => v !== 0);
    const last = heard.findLastIndex((v) => v !== 0);
    expect((last - first) / rate).toBeCloseTo(1, 2);
    const tone = middle(heard.subarray(first, last));
    expect(pitch(tone, rate)).toBeCloseTo(523.3, 1);
    expect(loudness(tone)).toBeCloseTo(0.6 / Math.SQRT2, 2);
    expect(audio.reports.at(-1)!.played).toBe(16_000);
  });
});

describe('the voice', () => {
  it('adds no higher tones when it is played at 48 kHz', () => {
    const audio = thread(48_000);
    for (const frame of voiceFrames(3000, 1000, 0.6)) audio.tell(frame);
    const tone = middle(audio.run(1000));
    // What is left after taking the tone itself out again.
    const at = (wave: (x: number) => number) =>
      (2 / tone.length) * tone.reduce((sum, v, i) => sum + v * wave((2 * Math.PI * 3000 * i) / 48_000), 0);
    const [a, b] = [at(Math.sin), at(Math.cos)];
    const rest = tone.map((v, i) => {
      const x = (2 * Math.PI * 3000 * i) / 48_000;
      return v - a * Math.sin(x) - b * Math.cos(x);
    });
    expect(loudness(rest)).toBeLessThan(0.002);
  });

  it('waits for 60 ms of sound before it plays, and plays a shorter sound all the same', () => {
    const audio = thread(48_000);
    const [frame] = voiceFrames(500, 20);
    audio.tell(frame);
    expect(loudness(audio.run(50))).toBe(0);
    expect(loudness(audio.run(50))).toBeGreaterThan(0.05);
    expect(audio.reports.at(-1)!.played).toBe(320);
  });

  it('plays on without a gap when sound arrives while it speaks', () => {
    const audio = thread(48_000);
    const frames = voiceFrames(500, 1000);
    for (const frame of frames.splice(0, 5)) audio.tell(frame);
    const heard: number[] = [];
    while (frames.length) {
      audio.tell(frames.shift());
      heard.push(...audio.run(20));
    }
    // A gap or a repeated piece would put a crossing in the wrong place.
    const tone = Float32Array.from(heard).subarray(4000);
    expect(pitch(tone, 48_000)).toBeCloseTo(500, 1);
  });

  it('keeps everything when the gateway runs far ahead', () => {
    const audio = thread(48_000);
    for (const frame of voiceFrames(500, 4000)) audio.tell(frame);
    const heard = audio.run(4200);
    expect(pitch(heard.subarray(9600, 180_000), 48_000)).toBeCloseTo(500, 1);
    expect(audio.reports.at(-1)!.played).toBe(64_000);
  });

  it('drops what is queued on a flush, softly, and says how much was heard', () => {
    const audio = thread(48_000);
    for (const frame of voiceFrames(500, 1000)) audio.tell(frame);
    audio.run(300);
    audio.tell('flush');
    const after = audio.run(100);
    expect(audio.flushed).toHaveLength(1);
    expect(audio.flushed[0] / 16).toBeGreaterThan(290);
    expect(audio.flushed[0] / 16).toBeLessThan(310);
    // Quiet within 5 ms, and faded: no jump larger than the tone's own.
    expect(loudness(after.subarray(240))).toBe(0);
    const jumps = after.map((v, i) => (i ? Math.abs(v - after[i - 1]) : 0));
    expect(Math.max(...jumps)).toBeLessThan(0.05);
    expect(audio.reports.at(-1)!.played).toBe(audio.flushed[0]);
  });

  it('plays what comes after a flush in full, also when it is there already', () => {
    const audio = thread(48_000);
    for (const frame of voiceFrames(500, 1000)) audio.tell(frame);
    audio.run(300);
    audio.tell('flush');
    for (const frame of voiceFrames(800, 200)) audio.tell(frame);
    const next = audio.run(400).subarray(500);
    expect(pitch(next.subarray(0, 9000), 48_000)).toBeCloseTo(800, 0);
    expect(audio.reports.at(-1)!.played).toBe(audio.flushed[0] + 3200);
  });

  it('answers a flush at once when nothing plays', () => {
    const audio = thread(48_000);
    audio.tell('flush');
    expect(audio.flushed).toEqual([0]);
  });

  it('reports 20 times a second how loud both sides are', () => {
    const audio = thread(48_000);
    for (const frame of voiceFrames(500, 1000, 0.5)) audio.tell(frame);
    audio.run(1000, sine(300, 0.2));
    expect(audio.reports.length).toBeGreaterThanOrEqual(18);
    expect(audio.reports.length).toBeLessThanOrEqual(21);
    expect(audio.reports[10].voice).toBeCloseTo(0.5 / Math.SQRT2, 1);
    expect(audio.reports[10].input).toBeCloseTo(0.2 / Math.SQRT2, 1);
  });

  it('stops when it is told to', () => {
    const processor = workletProcessor(48_000);
    processor.tell('stop');
    expect(processor.process([[new Float32Array(128)]], [[new Float32Array(128)]])).toBe(false);
  });
});
