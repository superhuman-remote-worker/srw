/**
 * What Admin → Models reads, for an installation with one ElevenLabs endpoint:
 * read-aloud's row stands in the catalog, and Discover lists what the account
 * has (`services/discovery.py::discover_elevenlabs_models`).
 */
const ENDPOINT_ID = '99999999-0000-4000-8000-000000000001';
const VOICE = 'EXAVITQu4vr4xnSDxMaL';

const row = (n, model_id, display_label, capabilities, params_json) => ({
  id: `99999999-0000-4000-8000-0000000001${String(n).padStart(2, '0')}`, provider_kind: 'endpoint', provider_ref: ENDPOINT_ID, model_id, served_model_id: null,
  display_label, capabilities, family: 'elevenlabs', context_window: null, resolved_context_window: null, context_window_source: 'family_default',
  reasoning_level: null, params_json, enabled: true, access: 'everyone', seeded_from: null, notes: null, created_at: '2026-11-01T00:00:00Z', updated_at: null,
});
const found = (id, display_label, capability, more) => ({
  id, display_label, owned_by: null, sources: [], providers: [], account_ids: [], client_protocol: null, context_window: null, max_output_tokens: null,
  family: 'elevenlabs', capability_hints: [capability], support: 'supported', support_reason: null, registered: false, catalog_id: null, routing_drift: false,
  params: capability === 'tts' ? {provider: 'elevenlabs', voice: VOICE} : {provider: 'elevenlabs', live_voice: {only: true}}, ...more,
});
const LISTED = [
  found('eleven_flash_v2_5', 'Eleven Flash v2.5', 'tts'),
  found('eleven_multilingual_v2', 'Eleven Multilingual v2', 'tts'),
  found('eleven_v3_conversational', 'Eleven v3 Conversational', 'tts'),
  found('eleven_v4_turbo', 'Eleven v4 Turbo', 'tts'),
  found('scribe_v2', 'ElevenLabs Scribe v2', 'whisper'),
  found('scribe_v3', 'ElevenLabs Scribe v3', 'whisper'),
  found('eleven_v5_preview', 'Eleven v5 Preview', 'tts', {support: 'needs_review', support_reason: 'ElevenLabs gives access to this model on request'}),
];

export class FakeModels {
  rows = [row(1, 'eleven_multilingual_v2', 'ElevenLabs Multilingual v2', ['tts'], {provider: 'elevenlabs', voice: VOICE})];

  /** @param {{defaultVoices?: string}} scenario  with it, the voices of a gateway and of OpenAI are in the catalog */
  constructor({defaultVoices} = {}) {
    if (!defaultVoices) return;
    this.rows.push(
      row(2, 'gpt-live-1.1', 'GPT-Live 1.1', ['live_voice'], null),
      row(3, 'cascade-hotel-evening', 'Hotel by the lake, evening (Whisper large v3 turbo, Gemma 4 12B, Kokoro on the CPU)', ['live_voice'], null),
      row(4, 'cascade-not-reachable', 'Bakery', ['live_voice'], null),
      ...(defaultVoices === 'pipelines' ? [row(5, 'cascade-bakery', 'Bakery, early in the morning', ['live_voice'], null)] : []),
    );
  }

  /** `[status, body]`, or null for what this fixture does not answer. */
  answer(method, pathname, body) {
    const admin = '/api/admin/';
    if (!pathname.startsWith(admin)) return null;
    const endpoint = `providers/endpoints/${ENDPOINT_ID}`;
    switch (`${method} ${pathname.slice(admin.length)}`) {
      case 'GET providers/keys':
        return [200, []];
      case 'GET families':
        return [200, {families: ['default', 'elevenlabs'], defaults: {}}];
      case 'GET providers/defaults':
        return [200, {}];
      case 'GET providers/embedding':
        return [200, {text: null, pictures: null, mode: 'text', pictures_outside: null, notes: null}];
      case 'GET providers/subscriptions/availability':
        return [200, {available: false, reachable: false, error: null, account_count: 0, accounts: [], models: [], proxy_url: '', endpoint_id: null}];
      case 'GET helm-managed':
        return [404, {detail: 'Nothing here is managed by Helm.'}];
      case 'GET system-settings/image_generation':
        return [404, {detail: 'Not set.'}];
      case 'GET providers/endpoints':
        return [200, [{
          id: ENDPOINT_ID, label: 'ElevenLabs', base_url: 'https://api.elevenlabs.io', key_prefix: null, transport_kind: null, service_adapter: 'elevenlabs',
          discoverable: true, created_at: '2026-11-01T00:00:00Z', updated_at: null, models: [], source: 'default', tls_pin: null,
        }]];
      case 'GET providers/models':
        return [200, this.rows];
      case `POST ${endpoint}/discover`:
        return [200, {
          subscription: false, importable: true, ok: true, status: 200, error: null, probe_url: 'https://api.elevenlabs.io/v1/models',
          models: LISTED.map((model) => ({...model, registered: this.has(model.id)})),
        }];
      case `POST ${endpoint}/models/import`: {
        const wanted = LISTED.filter(({id}) => !body.model_ids || body.model_ids.includes(id));
        const refused = wanted.filter(({support}) => support === 'needs_review' && !body.include_needs_review);
        const [skipped, added] = [true, false].map((there) => wanted.filter((model) => this.has(model.id) === there && !refused.includes(model)));
        for (const model of added) this.rows.push(row(this.rows.length + 1, model.id, model.display_label, model.capability_hints, model.params));
        return [200, {
          created: added.map(({id}) => id), skipped: skipped.map(({id}) => id), rejected: refused.map(({id, support_reason}) => ({id, reason: support_reason})),
        }];
      }
      default:
        return null;
    }
  }

  has(id) {
    return this.rows.some(({model_id}) => model_id === id);
  }
}
