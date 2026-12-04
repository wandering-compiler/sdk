// Shared extractor fixture: every language's handler raises the same
// sentences on the same lines, so the four extractors write the same catalog.
import { Status, forUser, forUserWith, t } from "@w17/business";
import * as werr from "@w17/business";
import { BUSY } from "./messages.js";
interface Plan { locked: boolean; busy: boolean; period: string; message: string }
export function charge(ctx: unknown, plan: Plan | null) {
  // no plan: the subscription lapsed
  // (a comment line, so the sentences sit on the same lines as elsewhere)
  if (plan === null) throw forUser(Status.FAILED_PRECONDITION, "SUBSCRIPTION_INACTIVE",
    "This subscription is not active.");
  // a closed period
  if (plan.locked) throw forUserWith(Status.FAILED_PRECONDITION, "PERIOD_LOCKED",
    "Period {period} is already locked.", { period: plan.period });
  // overloaded
  if (plan.busy) throw werr.forUser(Status.UNAVAILABLE, "BUSY", BUSY);
  const label = t(ctx, "Monthly " + "plan");
  const again = t(ctx, `This subscription is not active.`);
  const dynamic = forUser(Status.INTERNAL, "X", plan.message);
  const note = t(ctx, 'Plán „Měsíční“ & <víc> "citace"');
  return [label, again, dynamic, note];
}
