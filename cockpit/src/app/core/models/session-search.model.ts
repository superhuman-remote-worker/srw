/** `POST /api/sessions/search`: whose sessions are searched. `others` is for an
 *  admin on "All data" and never holds the caller's own. */
export type SessionSearchScope = 'mine' | 'others';

export interface SessionSearchMatch {
  message_id: string;
  turn_number: number | null;
  role: 'human' | 'ai' | 'correction';
  /** One line of plain text around the first word, with `…` where it was cut. */
  passage: string;
}

export interface SessionSearchHit {
  id: string;
  user_id: string | null;
  title: string | null;
  project_id: string | null;
  status: string;
  /** The time of the message shown, or of the session's newest message. */
  shown_at: string;
  /** Null when only the title matched. */
  match: SessionSearchMatch | null;
}

export interface SessionSearchAnswer {
  /** The words that were searched for, in lower case: what the rows mark. */
  words: string[];
  sessions: SessionSearchHit[];
  has_more: boolean;
}
