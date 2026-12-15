/**
 * AI-465: classifies transient connectivity, DNS, and timeout failures from external probes and
 * reply checks so short WAN outages back off quietly instead of waking idle threads.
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

export const isTransientNetworkError = (error: string | null | undefined): boolean => {
  const text = (error ?? "").trim();
  if (text === "") return false;
  if (NON_TRANSIENT_RE.test(text)) return false;
  return TRANSIENT_NETWORK_RE.test(text);
};
