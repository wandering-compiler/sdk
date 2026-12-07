/**
 * The `sysevents` namespace of `@w17/business`: what a handler may read of
 * the system event its call becomes — the call's trace context and chain — the names
 * the stream and its type ids use, and {@link startOutbound}, which records
 * an outbound call the handler makes (one the SDK does not make for it: the
 * companion's egress and file calls are recorded already) as a KIND_CLIENT
 * event. The recorder itself stays in
 * ../sysevents.ts, outside the API: the runtime runs it.
 */

export {
  CHANNEL,
  ORIGIN_BUSINESS,
  TOPIC_PREFIX,
  type Trace,
  type Outbound,
  type OutboundOptions,
  chainFromContext,
  isRoot,
  outboundFromContext,
  startOutbound,
  parseTraceparent,
  topic,
  traceFromContext,
  traceparent,
  typeId,
} from "../sysevents.js";
