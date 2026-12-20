# Shared extractor fixture: the current API, and what each call passes held
# to the placeholders its msgid reads (a mismatch warns at the call's line).
from w17_business import Code, i18n, t, user_error
from .messages import MSG_QUOTA

def refuse(ctx, plan, n, extra):
    a = user_error(Code.FAILED_PRECONDITION, "QUOTA", MSG_QUOTA, params={"count": n})
    b = user_error(Code.FAILED_PRECONDITION, "MISSING", "Period {period} is locked.", field="period")
    c = user_error(Code.FAILED_PRECONDITION, "EXTRA", "Done.", params={"who": "x"})
    d = user_error(Code.FAILED_PRECONDITION, "UNKNOWN", "Hi {name}.", params=extra)
    e = t(ctx, "Hello {name}", {"nmae": "x"})
    f = i18n.t_args(ctx, ".input {$n :number} {{{$n} rows}}", {"n": n})
    g = t(ctx, "Plain")
    h = t(ctx, "Tab\tbell\bform\f.")
    i = t(ctx, " \t")
    j = user_error(Code.INTERNAL, "X", plan.message)
    return [a, b, c, d, e, f, g, h, i, j]
