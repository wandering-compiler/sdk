/**
 * The `sysevents` namespace of `@w17/business`: what a handler may read of
 * the system event its call becomes — the call's trace context — and the
 * names the stream and its type ids use. The recorder itself stays in
 * ../sysevents.ts, outside the API: the runtime runs it.
 */

export {
  CHANNEL,
  ORIGIN_BUSINESS,
  TOPIC_PREFIX,
  type Trace,
  isRoot,
  parseTraceparent,
  topic,
  traceFromContext,
  traceparent,
  typeId,
} from "../sysevents.js";
