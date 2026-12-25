import { LiveTalkLine, continues, spaceBetween } from '../../core/audio/live-talk-client';
import { TalkTurn } from '../../core/audio/talk-turns';
import { LiveSession, LiveSessionEvent } from '../../core/models/live-session.model';

export interface TranscriptBubble {
  type: 'transcript';
  id: number;
  speaker: LiveSessionEvent['speaker'];
  text: string;
}

export interface BackOfficeCard {
  type: 'backoffice';
  id: number;
  delegationId: string | null;
  request: string;
  state: 'pending' | 'answered' | 'noted' | 'followUp';
  response: string;
}

export interface CallSystemLine {
  type: 'system';
  id: number;
  kind: 'instruction' | 'system' | 'error' | 'transfer' | 'hangup';
  text: string;
}

/** How long an answer took, under it. */
export interface TurnEntry {
  type: 'turn';
  id: string;
  turn: TalkTurn;
}

export type CallTimelineEntry = TranscriptBubble | BackOfficeCard | CallSystemLine | TurnEntry;
export interface CallFollowUp {
  id: number;
  text: string;
}

function requestText(event: LiveSessionEvent): string {
  const request = event.payload?.['request'];
  return typeof request === 'string' && request ? request : event.text;
}

/** Rebuild from the ordered journal so replay/live ordering yields the same UI. */
export function projectCallTimeline(events: readonly LiveSessionEvent[]): {
  timeline: CallTimelineEntry[];
  followUps: CallFollowUp[];
} {
  const ordered = [...new Map(events.map((event) => [event.id, event])).values()].sort(
    (a, b) => a.id - b.id,
  );
  const timeline: CallTimelineEntry[] = [];
  const cards = new Map<string, BackOfficeCard>();
  /** Each side's last bubble, and the last piece in it. */
  const lastOf = new Map<LiveSessionEvent['speaker'], { bubble: TranscriptBubble; event: LiveSessionEvent }>();
  const explicitFollowUps: CallFollowUp[] = [];
  const followUpKeys = new Set<string>();
  let previous: LiveSessionEvent | null = null;

  for (const event of ordered) {
    if (event.kind === 'transcript') {
      const own = lastOf.get(event.speaker);
      const goesOn = previous?.kind === 'transcript' && previous.speaker === event.speaker;
      if (own && (goesOn || continues(own.event, event))) {
        // Pieces already carry their own whitespace; inserting spaces breaks
        // partial words such as "Schwimm" + "bad".
        own.bubble.text += spaceBetween(own.bubble.text, own.event, event, event.text) + event.text;
        own.event = event;
      } else {
        const bubble: TranscriptBubble = {
          type: 'transcript',
          id: event.id,
          speaker: event.speaker,
          text: event.text,
        };
        timeline.push(bubble);
        lastOf.set(event.speaker, { bubble, event });
      }
    } else if (['delegation', 'question', 'answer', 'fallback', 'follow_up'].includes(event.kind)) {
      const key = event.delegation_id ?? `event:${event.id}`;
      let card = cards.get(key);
      if (!card) {
        card = {
          type: 'backoffice',
          id: event.id,
          delegationId: event.delegation_id,
          request: '',
          state: 'pending',
          response: '',
        };
        cards.set(key, card);
        timeline.push(card);
      }
      switch (event.kind) {
        case 'delegation':
          if (!card.request) card.request = requestText(event);
          break;
        case 'question':
          card.request = requestText(event) || card.request;
          break;
        case 'answer':
          card.state = 'answered';
          card.response = event.text;
          break;
        case 'fallback':
          card.state = 'noted';
          card.response = event.text;
          break;
        case 'follow_up':
          card.state = 'followUp';
          card.response = requestText(event);
          followUpKeys.add(key);
          explicitFollowUps.push({ id: event.id, text: requestText(event) || card.request });
          break;
      }
    } else if (
      event.text &&
      ['instruction', 'system', 'error', 'transfer', 'hangup'].includes(event.kind)
    ) {
      timeline.push({
        type: 'system',
        id: event.id,
        kind: event.kind as CallSystemLine['kind'],
        text: event.text,
      });
    }
    // Even a hidden journal row breaks consecutive transcript deltas.
    previous = event;
  }
  const unanswered = [...cards.entries()]
    .filter(([key, card]) => card.request && card.state !== 'answered' && !followUpKeys.has(key))
    .map(([, card]) => ({ id: card.id, text: card.request }));
  return { timeline, followUps: [...explicitFollowUps, ...unanswered].sort((a, b) => a.id - b.id) };
}

/** The talk of this tab, as its page hears it; `turns` when it is a voice's test. */
export function talkTimeline(
  lines: readonly LiveTalkLine[],
  turns: readonly TalkTurn[] = [],
): (TranscriptBubble | TurnEntry)[] {
  const timeline: (TranscriptBubble | TurnEntry)[] = [];
  let answering: TalkTurn[] = [];
  const place = () => {
    timeline.push(...answering.map((turn) => ({ type: 'turn' as const, id: `turn-${turn.turn}`, turn })));
    answering = [];
  };
  lines.forEach(({ speaker, text }, id) => {
    const who = speaker === 'user' ? 'caller' : 'assistant';
    const last = timeline.at(-1);
    // The gateway sends sentences; one that goes on from the last begins with the space between.
    if (last?.type === 'transcript' && last.speaker === who && /^\s/.test(text)) last.text += text;
    else {
      if (who === 'caller') place();
      timeline.push({ type: 'transcript', id, speaker: who, text: text.trimStart() });
    }
    answering.push(...turns.filter((turn) => turn.line === id));
  });
  answering.push(...turns.filter((turn) => turn.line === null));
  place();
  return timeline;
}

export function sessionDuration(call: LiveSession, now: number): string | null {
  let seconds: number;
  if (call.status === 'ringing') return null;
  if (call.status === 'active') {
    const start = call.accepted_at ? Date.parse(call.accepted_at) : NaN;
    if (!Number.isFinite(start)) return null;
    seconds = Math.max(0, (now - start) / 1000);
  } else {
    const start = call.accepted_at ? Date.parse(call.accepted_at) : NaN;
    const end = call.ended_at ? Date.parse(call.ended_at) : NaN;
    seconds =
      Number.isFinite(start) && Number.isFinite(end) && end >= start
        ? (end - start) / 1000
        : call.usage_seconds;
  }
  if (!Number.isFinite(seconds) || seconds < 0) return null;
  return clockTime(seconds);
}

/** `0:42`, `12:05`, `1:01:01`. */
export function clockTime(seconds: number): string {
  const total = Math.floor(seconds);
  const minutes = Math.floor(total / 60);
  const remainder = String(total % 60).padStart(2, '0');
  return minutes < 60
    ? `${minutes}:${remainder}`
    : `${Math.floor(minutes / 60)}:${String(minutes % 60).padStart(2, '0')}:${remainder}`;
}
