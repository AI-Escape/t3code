/**
 * AI-465: classifies transient connectivity, DNS, and timeout failures from external probes and
 * reply checks so short WAN outages back off quietly instead of waking idle threads. AI-529 adds
 * rate limits and server-side errors.
 */
const NON_TRANSIENT_RE =
  /\b(401|403|404|unauthorized|forbidden|authentication failed|not logged in|invalid token|bad credentials|missing\b.*\bkey|unknown command|command not found|not the trigger JSON|syntax error)\b/i;

const TRANSIENT_NETWORK_RE = new RegExp(
  [
    "\\bEAI_AGAIN\\b",
    "\\bENOTFOUND\\b",
    "\\bECONNREFUSED\\b",
    "\\bECONNRESET\\b",
    "\\bETIMEDOUT\\b",
    "\\bEHOSTUNREACH\\b",
    "\\bENETUNREACH\\b",
    "\\bECONNABORTED\\b",
    "\\bEPIPE\\b",
    "Temporary failure in name resolution",
    "Name or service not known",
    "nodename nor servname provided",
    "Could not resolve host",
    "no such host",
    "server misbehaving",
    "error connecting to\\s+\\S+",
    "cannot reach\\s+\\S+",
    "network is unreachable",
    "Connection (?:timed out|refused|reset|aborted)",
    "ConnectTimeoutError",
    "Connect Timeout Error",
    "i/o timeout",
    "TLS handshake timeout",
    "\\btimed out\\b",
    "ran past 90 seconds",
    "\\bfetch failed\\b",
    "socket hang up",
    "client network socket disconnected",
  ].join("|"),
  "i",
);

/**
 * AI-529: rate limits and server-side errors pass on their own, and nothing the user changes fixes
 * them. Checked before NON_TRANSIENT_RE because GitHub answers a rate limit as HTTP 403.
 */
const RATE_LIMIT_OR_SERVER_RE = new RegExp(
  [
    "\\brate[- ]limit",
    "too many requests",
    "\\bHTTP 429\\b",
    "\\bHTTP 50[0234]\\b",
    "Bad Gateway",
    "Service Unavailable",
    "Gateway Time-?out",
    "upstream connect error",
    "took over \\d+ s\\b",
  ].join("|"),
  "i",
);

export const isTransientNetworkError = (error: string | null | undefined): boolean => {
  const text = (error ?? "").trim();
  if (text === "") return false;
  if (/not the trigger JSON/i.test(text)) return false;
  if (RATE_LIMIT_OR_SERVER_RE.test(text)) return true;
  if (NON_TRANSIENT_RE.test(text)) return false;
  return TRANSIENT_NETWORK_RE.test(text);
};
