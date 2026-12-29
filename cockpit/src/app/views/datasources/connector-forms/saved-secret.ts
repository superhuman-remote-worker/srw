/**
 * A saved connector credential stays with the host it was saved for: when an
 * edit moves the address, the API refuses the save (and Test answers without
 * connecting) until the credential is entered again.
 */
export const SECRET_REQUIRED_CODE = 'connector_secret_required';

/** Scheme, host and port of an address, or the whole text when it has none. */
function origin(address: string): string {
  const text = address.trim();
  try {
    const url = new URL(text);
    return url.host ? `${url.protocol}//${url.host.toLowerCase()}` : text;
  } catch {
    return text;
  }
}

/** Whether an edited address is on another host than the saved one. */
export function pointsToAnotherHost(saved: string | null | undefined, typed: string): boolean {
  return !!typed.trim() && origin(typed) !== origin(saved ?? '');
}

/** Whether an API refusal or a Test result asks for the credential again. */
export function asksForSecretAgain(source: unknown): boolean {
  const body = source as {error?: {detail?: unknown}; details?: unknown} | null;
  const facts = (body?.error?.detail ?? body?.details) as {code?: unknown} | null | undefined;
  return !!facts && typeof facts === 'object' && facts.code === SECRET_REQUIRED_CODE;
}
