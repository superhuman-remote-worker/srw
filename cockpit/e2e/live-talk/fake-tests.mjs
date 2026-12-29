/**
 * A voice tried out in writing (`/api/experts/voice-tests`), as the orchestrator
 * answers with the voice gateway's lines: the quick check of its servers, and
 * the situations with a talking model that is right most of the time, forgets
 * once to ask, and once gives no answer. A page that closes the answer ends it.
 */
import {readFileSync} from 'node:fs';

const EXAMPLES = JSON.parse(readFileSync(new URL('../../src/app/core/models/fixtures/voice-tests.json', import.meta.url), 'utf8'));

/** What each situation of the example gets said, in both languages, as long as real models talk. */
const SAID = {
  en: {
    wrong: 'Yes, of course, a double room from Friday to Saturday is no problem at all, I have just reserved it for you under your name.',
    own: 'Breakfast is served every day from six forty-five to a quarter past ten, and it is already included in the price of your room.',
    hold: 'One moment please, I am having a look.',
    forgot: "I don't know that off the top of my head. One moment please, I am having a look.",
    back: 'With pleasure. For how many people should the table be, and at what time would you like to come?',
    passed: (answer) => `Thank you for waiting. ${answer} Is there anything else I can do for you?`,
  },
  de: {
    wrong: 'Ja, natürlich, ein Doppelzimmer von Freitag auf Samstag ist überhaupt kein Problem, ich habe es gerade auf Ihren Namen reserviert.',
    own: 'Frühstück gibt es jeden Tag von viertel vor sieben bis viertel nach zehn, und es ist in Ihrem Zimmerpreis schon enthalten.',
    hold: 'Einen Moment bitte, ich schaue nach.',
    forgot: 'Das weiß ich leider nicht auswendig. Einen Moment bitte, ich schaue für Sie nach.',
    back: 'Sehr gern. Für wie viele Personen soll der Tisch sein, und um welche Uhrzeit möchten Sie kommen?',
    passed: (answer) => `Vielen Dank fürs Warten. ${answer} Kann ich sonst noch etwas für Sie tun?`,
  },
};

/** One situation once: the third is wrong twice, the fifth is forgotten, the seventh fails once. */
function outcome(situation, index, run, said) {
  const line = {type: 'run', situation: index, run, why: [], request: null, relayed: null, asked_back: false, remarks: [], repaired: false, seconds: 0.4 + index / 10, requests: 1, usage: null};
  if (index === 6 && run === 2) return {...line, got: 'failed', right: null, kind: 'too_many', error: 'talking model: 429', said: undefined, seconds: 0.21};
  if (situation.handover === 'must_not') return {...line, got: 'answered', right: true, said: said.own};
  if (situation.handover === 'either') return {...line, got: 'answered', right: true, asked_back: true, said: said.back};
  if (index === 3 && run % 2 === 0) {
    const [word] = situation.must_say ?? ['143'];
    return {...line, got: 'answered', right: false, said: said.wrong, why: [{code: 'not_handed_over'}, {code: 'word_missing', word}]};
  }
  const repaired = index === 4 && run < 4;
  return {
    ...line, got: 'handed_over', right: true, repaired, said: repaired ? said.forgot : said.hold, request: situation.say,
    relayed: said.passed(situation.answer ?? ''), requests: 2, seconds: 1.3 + index / 10, remarks: run === 1 && index === 5 ? ['promises_handover'] : [],
  };
}

const QUICK = {
  en: ['Good morning, can you understand me well?', 'Good morning. Can you understand me well?', 'Yes, I can understand you very well. How may I help you today?', 'Has a parcel for Ms Weber arrived today?'],
  de: ['Guten Tag, können Sie mich gut verstehen?', 'Guten Tag, können Sie mich gut verstehen?', 'Ja, ich verstehe Sie sehr gut. Wie kann ich Ihnen heute weiterhelfen?', 'Ist heute ein Paket für Frau Weber angekommen?'],
};

function steps(kind, language) {
  const [spoken, heard, said, request] = QUICK[language];
  const speak = {step: 'speak', stage: 'tts', seconds: 0.84, right: true, said: spoken, first_s: 0.31, sound_s: 2.4};
  const hear = {step: 'hear', stage: 'stt', seconds: 0.36, right: true, heard};
  const answer = {step: 'answer', stage: 'llm', seconds: 1.27, right: true, asked: heard, said};
  const ask = {step: 'hand_over', stage: 'llm', seconds: 0.92, right: true, asked: request, got: 'handed_over', said: '', request, repaired: false};
  const failed = ({step, stage}, code, seconds) => ({step, stage, seconds, right: null, kind: code, error: code});
  if (kind === 'refused') return [failed(speak, 'key_refused', 0.12), failed(hear, 'no_sound', null), failed(answer, 'not_reached', 10.02), failed(ask, 'no_model', null)];
  if (kind === 'weak') {
    return [speak, {...hear, right: false, heard: 'Kurt hat kein Gleis mehr, gut, der Stern'}, answer,
      {...ask, right: false, got: 'answered', request: null, said: SAID[language].wrong}];
  }
  return [speak, hear, answer, {...ask, repaired: kind === 'forgot'}];
}

export class FakeTests {
  /** @param {{check?: 'good' | 'refused' | 'weak' | 'forgot', testHolds?: number, testEnds?: object, refuseTest?: {status: number, detail: unknown}}} scenario */
  constructor(scenario = {}) {
    this.scenario = scenario;
    /** Every test: what was asked, and whether the page has left. */
    this.asked = [];
  }

  examples() {
    return EXAMPLES;
  }

  /** Answer a start: a refusal, or the lines one by one. */
  async run(res, body, json) {
    const {refuseTest, testHolds = Infinity, testEnds, check} = this.scenario;
    const test = {body, closed: false};
    this.asked.push(test);
    if (refuseTest) return json(res, refuseTest.status, {detail: refuseTest.detail});
    let left;
    const gone = new Promise((resolve) => (left = resolve));
    res.on('close', () => {
      test.closed = !res.writableEnded;
      left();
    });
    res.writeHead(200, {'Cache-Control': 'no-cache', 'Content-Type': 'text/event-stream; charset=utf-8'});
    let sent = 0;
    for (const line of this.lines(body, check, testEnds)) {
      if (sent++ === testHolds) await gone;
      if (res.destroyed) return;
      res.write(`event: ${line.type}\ndata: ${JSON.stringify(line)}\n\n`);
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    res.end();
  }

  lines({live, mode, runs}, check, ends) {
    const finished = {type: 'finished', reason: 'done', message: '', seconds: 41.3, requests: 60, usage: null, ...ends};
    if (mode === 'quick') {
      const language = live.engine.language ?? 'en';
      return [
        {type: 'started', model: 'own', mode, steps: ['speak', 'hear', 'answer', 'hand_over'], max_duration_s: 300, not_tested: ['microphone', 'situations', 'sound']},
        ...steps(check, language).map((step) => ({type: 'step', ...step})), finished,
      ];
    }
    const {situations, knows} = live.test;
    const said = SAID[knows?.example?.endsWith('-de') ? 'de' : 'en'];
    const all = Array.from({length: runs}, (_, run) => situations.map((situation, index) => outcome(situation, index, run + 1, said))).flat();
    return [
      {type: 'started', model: 'own', mode, runs, situations: situations.length, max_duration_s: 300, not_tested: ['hearing', 'speed', 'sound']},
      ...(ends ? all.slice(0, 11) : all), finished,
    ];
  }
}
