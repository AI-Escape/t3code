/**
 * t4 fork (AI-871): what the user wrote for a release manager that could not run. Saved with its
 * card's state (T4ReleaseAlert.ts) until it was sent.
 */
export const RM_ALERT_META_PREFIX = "rm-alert:";

export const rmAlertKey = (threadId: string): string => `${RM_ALERT_META_PREFIX}${threadId}`;

/** A message under its idempotency key, so that it reaches the thread once. */
export interface KeyedMessage {
  readonly key: string;
  readonly text: string;
}

export const parseOutgoing = (value: unknown): KeyedMessage | null => {
  const { key, text } = (value ?? {}) as { readonly key?: unknown; readonly text?: unknown };
  return typeof key === "string" && typeof text === "string" ? { key, text } : null;
};

export const parseNotes = (value: unknown): ReadonlyArray<string> =>
  Array.isArray(value) ? value.filter((note): note is string => typeof note === "string") : [];

const NOTES_LEAD = "The user wrote this while you were stopped:";

/** Whether a message of another thread brings such notes along. */
export const carriesNotes = (text: string): boolean => text.includes(NOTES_LEAD);

/** `lead` and the saved notes in one message, oldest note first. */
export const withNotes = (lead: string | null, notes: ReadonlyArray<string>): string =>
  [...(lead === null ? [] : [lead]), ...(notes.length === 0 ? [] : [NOTES_LEAD, ...notes])].join(
    "\n\n",
  );

/** `text` with what is still to be sent, so that the thread reads both before it acts. */
export const withHeldNotes = (text: string, savedState: string | undefined): string => {
  if (!savedState) return text;
  try {
    const { notes, outgoing } = JSON.parse(savedState) as Record<string, unknown>;
    const unsent = parseOutgoing(outgoing);
    return unsent === null ? withNotes(text, parseNotes(notes)) : `${text}\n\n${unsent.text}`;
  } catch {
    return text;
  }
};
