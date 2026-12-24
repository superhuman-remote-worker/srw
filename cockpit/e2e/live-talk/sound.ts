/** Sound for the live-talk lane: a tone to speak, and what a tone's pitch is. */

/** What the person says and what the voice answers: far enough apart to tell them. */
export const SPOKEN_HZ = 440;
export const VOICE_HZ = 700;

/** `seconds` of a sine as a WAV file, 48 kHz mono. Whole seconds loop without a click. */
export function wav(hz: number, seconds: number): Buffer {
  const rate = 48_000;
  const samples = rate * seconds;
  const file = Buffer.alloc(44 + samples * 2);
  file.write('RIFF', 0);
  file.writeUInt32LE(36 + samples * 2, 4);
  file.write('WAVEfmt ', 8);
  file.writeUInt32LE(16, 16);
  file.writeUInt16LE(1, 20); // PCM
  file.writeUInt16LE(1, 22); // mono
  file.writeUInt32LE(rate, 24);
  file.writeUInt32LE(rate * 2, 28);
  file.writeUInt16LE(2, 32);
  file.writeUInt16LE(16, 34);
  file.write('data', 36);
  file.writeUInt32LE(samples * 2, 40);
  for (let i = 0; i < samples; i++) {
    file.writeInt16LE(Math.round(Math.sin((2 * Math.PI * hz * i) / rate) * 0.5 * 32_767), 44 + i * 2);
  }
  return file;
}

export function fromPcm16(bytes: Buffer): Float32Array {
  return Float32Array.from({length: bytes.length >> 1}, (_, i) => bytes.readInt16LE(i * 2) / 32_768);
}

export function loudness(samples: ArrayLike<number>): number {
  let sum = 0;
  for (let i = 0; i < samples.length; i++) sum += samples[i] * samples[i];
  return Math.sqrt(sum / Math.max(1, samples.length));
}

/**
 * The strongest pitch between 80 and 2000 Hz, to 1 Hz: the largest response of
 * a sine and a cosine laid over the sound, first in steps of 5 Hz over 0.2 s
 * (short enough that none falls between two steps), then of 1 Hz over 0.5 s.
 * It holds with noise, where counting zero crossings does not.
 */
export function pitch(samples: ArrayLike<number>, rate: number): number {
  const strongest = (seconds: number, from: number, to: number, step: number) => {
    const length = Math.min(samples.length, Math.round(rate * seconds));
    let found = from;
    let most = -1;
    for (let hz = from; hz <= to; hz += step) {
      let re = 0;
      let im = 0;
      for (let i = 0; i < length; i++) {
        const turn = (2 * Math.PI * hz * i) / rate;
        re += samples[i] * Math.cos(turn);
        im += samples[i] * Math.sin(turn);
      }
      if (re * re + im * im > most) [found, most] = [hz, re * re + im * im];
    }
    return found;
  };
  const near = strongest(0.2, 80, 2000, 5);
  return strongest(0.5, near - 5, near + 5, 1);
}
