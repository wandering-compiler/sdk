// Shared extractor fixture: the current API, and what each call passes held
// to the placeholders its msgid reads (a mismatch warns at the call's line).
use w17_business::{Code, Ctx, Status, i18n, t, user_error};
use super::messages::MSG_QUOTA;
pub struct Plan { pub message: String }
pub fn refuse(ctx: &Ctx, plan: &Plan, n: i64, extra: &[(&str, &str)]) -> Vec<Status> {
    let a: Status = user_error(Code::FailedPrecondition, "QUOTA", MSG_QUOTA).param("count", n.to_string()).into();
    let b = user_error(Code::FailedPrecondition, "MISSING", "Period {period} is locked.").field("period");
    let c = user_error(Code::FailedPrecondition, "EXTRA", "Done.").param("who", "x");
    let d = user_error(Code::FailedPrecondition, "UNKNOWN", "Hi {name}.").params(extra);
    let e = t(ctx, "Hello {name}", &[("nmae", "x")]);
    let f = i18n::t_args(ctx, ".input {$n :number} {{{$n} rows}}", &[("n", n.into())]);
    let g = t(ctx, "Plain", &[]);
    let h = t(ctx, "Tab\tbell\x08form\x0c.", &[]);
    let i = t(ctx, " \t", &[]);
    let j = user_error(Code::Internal, "X", &plan.message);
    vec![a, b.into(), c.into(), d.into(), Status::ok(e + &f + &g + &h + &i), j.into()]
}
