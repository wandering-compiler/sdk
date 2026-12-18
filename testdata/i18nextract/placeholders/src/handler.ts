// Shared extractor fixture: the current API, and what each call passes held
// to the placeholders its msgid reads (a mismatch warns at the call's line).
import { Code, i18n, t, userError } from "@w17/business";
import { MSG_QUOTA } from "./messages.js";
interface Plan { message: string }
export function refuse(ctx: unknown, plan: Plan, n: number, extra: Record<string, string>) {
  const a = userError(Code.FAILED_PRECONDITION, "QUOTA", MSG_QUOTA, { params: { count: String(n) } });
  const b = userError(Code.FAILED_PRECONDITION, "MISSING", "Period {period} is locked.", { field: "period" });
  const c = userError(Code.FAILED_PRECONDITION, "EXTRA", "Done.", { params: { who: "x" } });
  const d = userError(Code.FAILED_PRECONDITION, "UNKNOWN", "Hi {name}.", { params: extra });
  const e = t(ctx, "Hello {name}", { nmae: "x" });
  const f = i18n.tArgs(ctx, ".input {$n :number} {{{$n} rows}}", { n });
  const g = t(ctx, "Plain");
  const h = t(ctx, "Tab\tbell\bform\f.");
  const i = t(ctx, " \t");
  const j = userError(Code.INTERNAL, "X", plan.message);
  return [a, b, c, d, e, f, g, h, i, j];
}
