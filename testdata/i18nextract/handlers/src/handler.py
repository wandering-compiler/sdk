# Shared extractor fixture: every language's handler raises the same
# sentences on the same lines, so the four extractors write the same catalog.
from w17_business import Status, for_user, for_user_with, t
from w17_business import errors as werr
from .messages import BUSY


def charge(ctx, plan):
    # no plan: the subscription lapsed
    if plan is None: raise for_user(Status.FAILED_PRECONDITION, "SUBSCRIPTION_INACTIVE",
                                    "This subscription is not active.")
    # a closed period
    if plan.locked: raise for_user_with(Status.FAILED_PRECONDITION, "PERIOD_LOCKED",
                                        "Period {period} is already locked.", {"period": plan.period})
    # overloaded
    if plan.busy: raise werr.for_user(Status.UNAVAILABLE, "BUSY", BUSY)
    label = t(ctx, "Monthly " + "plan")
    again = t(ctx, "This subscription is not active.")
    dynamic = for_user(Status.INTERNAL, "X", plan.message)
    note = t(ctx, "Plán „Měsíční“ & <víc> \"citace\"")
    return label, again, dynamic, note
