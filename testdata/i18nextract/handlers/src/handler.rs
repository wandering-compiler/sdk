// Shared extractor fixture: every language's handler raises the same
// sentences on the same lines, so the four extractors write the same catalog.
use w17_business::{Code, Ctx, Status, for_user, for_user_with, t};
use w17_business::errors as werr;
use super::messages::BUSY;
pub struct Plan { pub locked: bool, pub busy: bool, pub period: String, pub message: String }
pub fn charge(ctx: &Ctx, plan: Option<&Plan>) -> Result<(String, String, String), Status> {
    // no plan: the subscription lapsed
    // (a comment line, so the sentences sit on the same lines as elsewhere)
    let Some(plan) = plan else { return Err(for_user(Code::FailedPrecondition, "SUBSCRIPTION_INACTIVE",
        "This subscription is not active.", "")) };
    // a closed period
    if plan.locked { return Err(for_user_with(Code::FailedPrecondition, "PERIOD_LOCKED",
        "Period {period} is already locked.", &[("period", plan.period.as_str())], "")) }
    // overloaded
    if plan.busy { return Err(werr::for_user(Code::Unavailable, "BUSY", BUSY, "")) }
    let label = t(ctx, concat!("Monthly ", "plan"), &[]);
    let again = t(ctx, "This subscription is not active.", &[]);
    let _dynamic = for_user(Code::Internal, "X", &plan.message, "");
    let note = t(ctx, "Plán „Měsíční“ & <víc> \"citace\"", &[]);
    Ok((label, again, note))
}
