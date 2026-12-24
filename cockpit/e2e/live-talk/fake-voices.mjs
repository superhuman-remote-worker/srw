/**
 * The stored voices as the orchestrator answers for them: the list
 * (`/api/experts?driver=live`), one of them with what uses it, and the resource
 * routes that store, change and delete one. A save needs the version that was
 * read, and a voice in use is not deleted, as at the real server.
 *
 * What a voice of three models can be made of is an answer of the real route
 * (`tests/test_cockpit_voice_form.py` keeps the file as the server makes it).
 */
import {readFileSync} from 'node:fs';

export const PIPELINE_MODEL = 'cascade-hotel-evening';
const USER_ID = '55555555-5555-4555-8555-555555555555';
const OTHER_ID = '55555555-5555-4555-8555-666666666666';
const PROJECT_ID = '22222222-2222-4222-8222-000000000001';
const uid = (n) => `dddddddd-0000-4000-8000-00000000000${n}`;
const expertId = (n) => `eeeeeeee-0000-4000-8000-00000000000${n}`;

const LONG = 'Calm evening voice of the Grand Hotel by the lake, slow and warm, for weekends and public holidays (2026/2027)';

/** Which lines a backup voice can help, as `services/live/line_voices.py::default_voices` answers, with the longest names. */
const LINES = [
  {id: 'l-1', name: 'Front desk and concierge, evenings, weekends and public holidays', helps: 'never', problem: 'Talks on this line speak with it already. It only helps a job that has another voice.'},
  {id: 'l-2', name: 'Donaudampfschifffahrtsgesellschaftskapitänsempfang', helps: 'start', problem: null},
  {id: 'l-3', name: 'Table reservations of the restaurant by the lake', helps: 'always', problem: null},
  {id: 'l-4', name: 'Workshop', helps: 'always', problem: null},
];

function stored(n, name, scope, description, live) {
  return {
    is_global: scope.kind === 'Catalog', owner: USER_ID,
    uid: uid(n), linkedId: expertId(n), resourceVersion: 1, installationManaged: false, managedBy: null,
    resource: {
      apiVersion: 'srw/v1alpha1', kind: 'Expert',
      metadata: {
        name: `voice-${n}`, scope,
        annotations: {'srw.io/display-name': name, ...(description && {'srw.io/description': description})},
      },
      spec: {runtime: {adapter: 'srw/v1', config: {config: {driver: 'live', live}}}},
    },
  };
}

const CHOICES = JSON.parse(readFileSync(new URL('../../src/app/core/models/fixtures/voice-models.json', import.meta.url), 'utf8'));

/** The voices of the installation's ElevenLabs account, with names as people give them. */
const account = (id, name, labels, more) => ({id, name, labels, preview_url: `https://voices.invalid/${id}.mp3`, cloned: false, ...more});
const ACCOUNT_VOICES = [
  account('EXAVITQu4vr4xnSDxMaL', 'Sarah - Mature, Reassuring, Confident', {accent: 'american', gender: 'female'}),
  account('7Rk2pXaLmQ9vBcTn4sWd', 'Alma - Warm, Slow and Attentive Hotel Receptionist for Evenings, Weekends and Public Holidays', {accent: 'british', gender: 'female'}, {cloned: true}),
  account('Jq8LmZ3nXv5RtY1kPw0B', 'Donaudampfschifffahrtsgesellschaftskapitänsstimme', {accent: 'austrian', gender: 'male'}, {preview_url: null}),
];

/** A voice of three models of a person's choice. */
const OWN_ENGINE = {
  language: 'de',
  stt: {model: 'faster-whisper-large-v3-turbo', settings: {prompt: 'Beispielhof, Seestraße'}},
  llm: {model: 'gemma-4-12b-it', temperature: 0.4, top_p: 0.9, top_k: 40},
  tts: {model: 'eleven_multilingual_v2', voice: ACCOUNT_VOICES[1].id, voice_label: ACCOUNT_VOICES[1].name, settings: {speed: 0.95, clone_strength: 0.6}},
  hold_phrases: ['Einen Moment noch.', 'Ich bin gleich so weit.'],
};

/** What names the first voice, both of them another person's; nothing names the others. */
const USES = [
  {type: 'automation', id: 'aaaaaaaa-0000-4000-8000-000000000001', label: 'Front desk and concierge, evenings, weekends and public holidays'},
  {type: 'expert', id: 'ffffffff-0000-4000-8000-000000000001', label: 'Donaudampfschifffahrtsgesellschaftskapitänsempfang'},
];

const notShared = (name) => `The voice '${name}' is not shared with everybody, so it can't be a system default. Share it first: Customize → Voice pipelines.`;

export class FakeVoices {
  /** @param {{none?: boolean, stages?: boolean, ownVoices?: 'no' | 'unknown' | 'none', voiceList?: boolean, admin?: boolean, sharedVoice?: 'own' | 'other', defaultVoices?: 'none' | 'set' | 'broken' | 'pipelines'}} scenario */
  constructor({none = false, stages = false, ownVoices, voiceList = true, admin = false, sharedVoice, defaultVoices} = {}) {
    this.admin = admin;
    const [HOUSE, GPT_LIVE] = [{expert: expertId(3)}, {model: 'gpt-live-1.1'}];
    /** Kind to `{model}` or `{expert}`; `broken`: what is set cannot speak anymore. */
    this.defaults = {set: {live_voice: HOUSE, live_voice_fallback: GPT_LIVE}, broken: {live_voice: {expert: expertId(1)}, live_voice_fallback: {expert: expertId(1)}},
      pipelines: {live_voice: {model: PIPELINE_MODEL}, live_voice_fallback: {expert: expertId(4)}}}[defaultVoices] ?? {};
    this.helped = defaultVoices ? 12 : 0;
    this.ownVoices = ownVoices;
    this.voiceList = voiceList;
    this.items = none ? [] : [
      stored(1, LONG, {kind: 'Account', name: USER_ID}, 'For the evening shift, when only one person is at the desk.', {
        prompt: 'Speak slowly and warmly, one short sentence at a time.',
        engine: {model: 'gpt-live-1.1', voice: 'marin', voice_label: 'Marin, calm and a little lower than usual'},
      }),
      stored(2, 'Workshop', {kind: 'Project', name: PROJECT_ID}, '', {engine: {model: PIPELINE_MODEL}}),
      stored(3, 'House voice', {kind: 'Catalog', name: 'shared'}, 'What everybody hears first.', {
        prompt: 'Speak plainly.', engine: {model: 'gpt-live-1.1'},
      }),
      ...(defaultVoices ? [stored(5, 'Donaudampfschifffahrtsgesellschaftskapitänsstimme', {kind: 'Account', name: USER_ID}, '', {engine: {model: 'gpt-live-1.1'}})] : []),
      ...(stages || defaultVoices === 'pipelines' ? [stored(4, 'Reception by night, three models of our own', {kind: 'Account', name: USER_ID}, '', {engine: OWN_ENGINE})] : []),
    ];
    if (defaultVoices === 'pipelines') {
      const theirs = this.items.at(-1);
      Object.assign(theirs, {is_global: true, owner: OTHER_ID});
      theirs.resource.metadata.scope.name = OTHER_ID;
      theirs.resource.spec.runtime.config.config.live = {engine: OWN_ENGINE, prompt: 'Speak slowly.'};
    }
    if (sharedVoice) this.items[0].is_global = true;
    if (sharedVoice === 'other') {
      this.items[0].owner = OTHER_ID;
      this.items[0].resource.metadata.scope.name = OTHER_ID;
    }
  }

  /** `[status, body]` for a request about voices, or null when it is about something else. */
  answer(method, pathname, query, body) {
    if (method === 'GET' && pathname === '/api/experts' && query.get('driver') === 'live') {
      return [200, this.items.map((item) => this.row(item))];
    }
    if (method === 'GET' && pathname === '/api/live/voice-models') return [200, this.choices()];
    if (method === 'GET' && pathname === '/api/settings/tts/voices') {
      return [200, {backend: 'elevenlabs', voices: this.voiceList && query.get('model')?.startsWith('eleven_') ? ACCOUNT_VOICES : []}];
    }
    const defaults = '/api/admin/providers/defaults/';
    if (this.admin && method === 'GET' && pathname === `${defaults}live-voices`) return [200, this.defaultVoices()];
    if (this.admin && method === 'PUT' && /^live_voice(_fallback)?$/.test(pathname.slice(defaults.length)) && pathname.startsWith(defaults)) {
      return this.setDefault(pathname.slice(defaults.length), body);
    }
    const expert = /^\/api\/experts\/([0-9a-f-]{36})$/.exec(pathname);
    if (expert && method === 'PUT') return this.share(this.items.find(({linkedId}) => linkedId === expert[1]), body);
    if (expert && method === 'GET') {
      const item = this.items.find(({linkedId}) => linkedId === expert[1]);
      if (!item) return null;
      // Only a voice's owner reads what uses it.
      const own = item.resource.metadata.scope.kind !== 'Catalog';
      return [200, {...this.row(item), config: item.resource.spec.runtime.config.config, ...(own && {uses: this.uses(item)})}];
    }
    const resource = /^\/api\/resources\/([0-9a-f-]{36})$/.exec(pathname);
    if (resource) {
      const item = this.items.find((candidate) => candidate.uid === resource[1]);
      if (!item) return [404, {detail: 'Resource not found.'}];
      if (method === 'GET') return [200, item];
      if (method !== 'DELETE') return null;
      if (Number(query.get('expected_version')) !== item.resourceVersion) return [409, {detail: 'Resource version changed; read the current resource and retry.'}];
      if (this.uses(item).length) return [409, {detail: 'Repoint active Expert references and defaults before deleting this resource.'}];
      this.items = this.items.filter((candidate) => candidate !== item);
      return [200, {deleted: true, uid: item.uid}];
    }
    if (method === 'POST' && pathname === '/api/manifests/apply') return this.apply(body);
    return null;
  }

  choices() {
    if (this.ownVoices === 'none') return {...CHOICES, gateways: []};
    const own_voices = {no: false, unknown: null}[this.ownVoices];
    return own_voices === undefined ? CHOICES : {...CHOICES, gateways: CHOICES.gateways.map((gateway) => ({...gateway, own_voices}))};
  }

  apply({source, expected_versions: versions = {}}) {
    const document = JSON.parse(source);
    const {name, scope} = document.metadata;
    const key = `${document.kind}/${scope.kind}/${scope.name}/${name}`;
    const item = this.items.find(({resource}) => resource.metadata.name === name && resource.metadata.scope.kind === scope.kind);
    if (item && versions[key] === undefined) return [409, {detail: 'Updating a resource requires its expected resource version.'}];
    if (item?.is_global && !this.admin) return [403, {detail: 'Only an admin may edit a global voice; un-publish it first'}];
    if (item && versions[key] !== item.resourceVersion) return [409, {detail: 'Resource version changed; read the current resource and retry.'}];
    const kept = item ?? {...stored(this.items.length + 1, name, scope, '', {}), resourceVersion: 0};
    if (!item) this.items.push(kept);
    kept.resource = document;
    kept.resourceVersion += 1;
    return [200, {resources: [{uid: kept.uid, resourceVersion: kept.resourceVersion, changed: true}]}];
  }

  setDefault(kind, {model, expert}) {
    const item = this.items.find(({linkedId}) => linkedId === expert);
    if (expert && !item?.is_global) return [400, {detail: notShared(item ? this.row(item).display_name : expert)}];
    if (model === 'cascade-not-reachable') return [400, {detail: "Model 'cascade-not-reachable' is disabled; enable it first"}];
    if (model || expert) this.defaults[kind] = expert ? {expert} : {model};
    else delete this.defaults[kind];
    return [200, {kind, model: model || null, ...(expert && {expert})}];
  }

  defaultVoices() {
    const shown = (named) => {
      if (!named) return null;
      const item = this.items.find(({linkedId}) => linkedId === named.expert);
      const name = item ? this.row(item).display_name : {'gpt-live-1.1': 'GPT-Live 1.1'}[named.model] ?? named.model;
      const problem = item && !item.is_global ? notShared(name) : null;
      return {model: null, expert: null, ...named, name, problem};
    };
    const {live_voice, live_voice_fallback} = this.defaults;
    const backup = shown(live_voice_fallback);
    return {live_voice: shown(live_voice), live_voice_fallback: backup && {...backup, lines: backup.problem ? [] : LINES}, backup_helped_7_days: this.helped};
  }

  /** As `services/live/voice_sharing.py`. That one keeps the version; the page must take the one it is told. */
  share(item, {is_global}) {
    if (is_global && !this.admin) return [403, {detail: 'Only an admin may publish a voice globally'}];
    if (!is_global && item.resource.metadata.scope.kind === 'Catalog') return [409, {detail: "This voice stands in the shared catalog, so it is everybody's."}];
    const blockers = [
      ...this.uses(item),
      ...Object.entries(this.defaults).filter(([, {expert}]) => expert === item.linkedId)
        .map(([id]) => ({type: 'default', id, label: id === 'live_voice' ? 'Live voice' : 'Backup voice'})),
    ];
    if (!is_global && blockers.length) return [409, {detail: {message: 'Voice is in use by others or as a system default and cannot be un-published; repoint or remove these first', blockers}}];
    item.is_global = is_global;
    item.resourceVersion += 1;
    return [200, {...this.row(item), manifest_resource_version: item.resourceVersion}];
  }

  uses(item) {
    return item.uid === uid(1) ? USES : [];
  }

  row({uid: manifest_uid, linkedId, resource, owner, is_global}) {
    const {metadata, spec} = resource;
    return {
      id: linkedId, name: metadata.name, display_name: metadata.annotations['srw.io/display-name'] ?? metadata.name,
      description: metadata.annotations['srw.io/description'] ?? '', owner_id: owner, is_global, manifest_uid, driver: 'live',
      storage_kind: 'db', expert_type: 'worker', engine: spec.runtime.config.config.live.engine, scope: metadata.scope,
    };
  }
}
