const UUID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

/**
 * An id a link carries in its query (`/jobs?job=<id>`,
 * `/automations?automation=<id>`: the legion's dots), or null.
 *
 * Only a UUID passes, trimmed and lower-cased. Anything else is ignored before
 * it reaches a request path, where `?automation=../me/legion` would otherwise
 * fetch an unrelated answer and treat it as the automation. A page ignores
 * what it cannot read, as the Jobs filters do.
 */
export function uuidParam(raw: string | null | undefined): string | null {
  const id = raw?.trim() ?? '';
  return UUID_PATTERN.test(id) ? id.toLowerCase() : null;
}
