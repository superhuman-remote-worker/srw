/**
 * A voice gateway for the live-talk lane: the audio socket's contract, version
 * 1 (docs/voice-gateway.md), spoken over a WebSocket written out here, so the
 * lane needs no package the Cockpit does not have.
 *
 * It answers no question by itself. A test tells it what to say and which
 * sound to send, and reads back everything the page sent, sound included.
 */
import {createHash} from 'node:crypto';

const RATE = 16_000;
const FRAME_MS = 20;
const FRAME_SAMPLES = (RATE * FRAME_MS) / 1000;
/** The real gateway sends this far ahead of the page's ear. */
const LEAD_MS = 200;
const AUDIO = {type: 'audio/pcm', rate: RATE, channels: 1};

export class FakeGateway {
  constructor() {
    this.reset();
  }

  /** `refuse`: a close code to answer every hello with. */
  reset({refuse = null} = {}) {
    for (const talk of this.talks ?? []) talk.drop();
    this.refuse = refuse;
    /** Tickets that open a talk, each one once. */
    this.tickets = new Set();
    this.talks = [];
  }

  /** The talk that was opened last. */
  get talk() {
    return this.talks.at(-1);
  }

  /** What a test reads: every connection, without its sound. */
  view() {
    return this.talks.map((talk) => ({
      origin: talk.origin,
      messages: talk.messages,
      bytes: talk.sound.reduce((sum, chunk) => sum + chunk.length, 0),
      frameSizes: [...new Set(talk.sound.map((chunk) => chunk.length))],
      firstSoundAt: talk.firstSoundAt,
      lastSoundAt: talk.lastSoundAt,
      closed: talk.closed,
      closeCode: talk.closeCode,
    }));
  }

  /** Takes an HTTP upgrade for `/live-audio`. */
  accept(req, socket) {
    const key = req.headers['sec-websocket-key'];
    if (!key) return socket.destroy();
    const proof = createHash('sha1').update(`${key}258EAFA5-E914-47DA-95CA-C5AB0DC85B11`).digest('base64');
    socket.write(
      'HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n' +
        `Sec-WebSocket-Accept: ${proof}\r\n\r\n`,
    );
    socket.setNoDelay(true);
    this.talks.push(new Talk(this, socket, req.headers['origin'] ?? null));
  }
}

class Talk {
  messages = [];
  sound = [];
  firstSoundAt = null;
  lastSoundAt = null;
  closed = false;
  closeCode = null;
  /** The gateway has said goodbye; the page's goodbye is the answer to it. */
  closing = false;

  constructor(gateway, socket, origin) {
    this.gateway = gateway;
    this.socket = socket;
    this.origin = origin;
    this.pending = Buffer.alloc(0);
    this.sending = null;
    socket.on('data', (data) => this.read(data));
    socket.on('error', () => undefined);
    socket.on('close', () => {
      this.closed = true;
      clearInterval(this.sending);
    });
  }

  // -- what the page sends -----------------------------------------------------

  read(data) {
    this.pending = Buffer.concat([this.pending, data]);
    for (;;) {
      const frame = takeFrame(this.pending);
      if (!frame) return;
      this.pending = this.pending.subarray(frame.size);
      if (frame.opcode === 1) this.hear(JSON.parse(frame.payload.toString('utf8')));
      else if (frame.opcode === 2) {
        this.firstSoundAt ??= Date.now();
        this.lastSoundAt = Date.now();
        this.sound.push(frame.payload);
      } else if (frame.opcode === 8) {
        this.closeCode = frame.payload.length >= 2 ? frame.payload.readUInt16BE(0) : 1005;
        if (!this.closing) this.write(8, frame.payload);
        this.socket.end();
      }
    }
  }

  hear(message) {
    this.messages.push({...message, at: Date.now(), afterSound: this.sound.length});
    if (message.type !== 'hello') return;
    if (this.gateway.refuse) return this.close(this.gateway.refuse);
    if (message.version !== 1) return this.close(4406);
    if (!this.gateway.tickets.delete(message.ticket)) return this.close(4401);
    this.say({type: 'ready', version: 1, session_id: 'live_fixture', audio: {in: AUDIO, out: AUDIO}});
    this.say({type: 'state', state: 'listening'});
  }

  // -- what the gateway sends --------------------------------------------------

  say(message) {
    this.write(1, Buffer.from(JSON.stringify(message)));
  }

  /** `ms` of a sine, as far ahead of real time as the real gateway sends. */
  tone({hz, ms, amplitude = 0.4}) {
    clearInterval(this.sending);
    const frames = ms / FRAME_MS;
    const start = Date.now();
    let sent = 0;
    const send = () => {
      const due = Math.min(frames, Math.floor((Date.now() - start + LEAD_MS) / FRAME_MS));
      for (; sent < due; sent++) {
        const frame = Buffer.alloc(FRAME_SAMPLES * 2);
        for (let i = 0; i < FRAME_SAMPLES; i++) {
          const at = (sent * FRAME_SAMPLES + i) / RATE;
          frame.writeInt16LE(Math.round(Math.sin(2 * Math.PI * hz * at) * amplitude * 32767), i * 2);
        }
        this.write(2, frame);
      }
      if (sent >= frames) clearInterval(this.sending);
    };
    this.sending = setInterval(send, 10);
    send();
  }

  /** The person interrupted: no more of this sound, and the page drops its queue. */
  flush() {
    clearInterval(this.sending);
    this.say({type: 'flush'});
  }

  /** The end the gateway makes: why, then the close code. */
  finish(reason, code = 1000) {
    this.say({type: 'closed', reason});
    this.close(code);
  }

  close(code) {
    clearInterval(this.sending);
    const payload = Buffer.alloc(2);
    payload.writeUInt16BE(code);
    this.write(8, payload);
    this.closing = true;
  }

  /** The connection breaks without a word. */
  drop() {
    clearInterval(this.sending);
    this.socket.destroy();
  }

  write(opcode, payload) {
    if (this.closed || this.socket.destroyed) return;
    const head = payload.length < 126 ? Buffer.alloc(2) : Buffer.alloc(4);
    head[0] = 0x80 | opcode;
    if (payload.length < 126) head[1] = payload.length;
    else {
      head[1] = 126;
      head.writeUInt16BE(payload.length, 2);
    }
    this.socket.write(Buffer.concat([head, payload]));
  }
}

/** The first whole frame in `data`, or null. A page's frames are masked and, at these sizes, never split. */
function takeFrame(data) {
  if (data.length < 2) return null;
  let length = data[1] & 0x7f;
  let at = 2;
  if (length === 126) {
    if (data.length < 4) return null;
    length = data.readUInt16BE(2);
    at = 4;
  } else if (length === 127) {
    throw new Error('the page sent a message of more than 64 KiB');
  }
  if (!(data[1] & 0x80)) throw new Error('a page must mask its frames');
  if (data.length < at + 4 + length) return null;
  const mask = data.subarray(at, at + 4);
  const payload = Buffer.from(data.subarray(at + 4, at + 4 + length));
  for (let i = 0; i < length; i++) payload[i] ^= mask[i % 4];
  return {opcode: data[0] & 0x0f, payload, size: at + 4 + length};
}
