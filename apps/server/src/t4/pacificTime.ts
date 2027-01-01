/** t4 fork: times as people here read them. */
const pacificDateKey = (ms: number): string =>
  new Intl.DateTimeFormat("en-CA", {
    timeZone: "America/Los_Angeles",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
  }).format(ms);

/** Format an ISO timestamp in Pacific time with `PT` (omitting date when same PT calendar day). */
export const formatPacificTime = (
  isoOrMs: string | number | null,
  nowMs: number,
): string | null => {
  const ms = typeof isoOrMs === "number" ? isoOrMs : isoOrMs ? Date.parse(isoOrMs) : NaN;
  if (!Number.isFinite(ms)) return null;
  const sameDay = pacificDateKey(ms) === pacificDateKey(nowMs);
  const formatted = new Intl.DateTimeFormat("en-US", {
    timeZone: "America/Los_Angeles",
    ...(sameDay ? {} : { month: "short", day: "numeric" }),
    hour: "numeric",
    minute: "2-digit",
    hour12: true,
  }).format(ms);
  return `${formatted} PT`;
};
