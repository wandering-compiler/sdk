/**
 * The `observability` namespace of `@w17/business`: reporting an error and
 * logging the way the runtime does. The exporters' setup stays in
 * ../observability.ts, outside the API.
 */

export { logger, reportError } from "../observability.js";
