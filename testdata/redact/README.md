# Redaction vectors

What a system event may carry of a request or response, in data: every SDK
that records one encodes it through the compiler's redaction plans, and the
Python, TypeScript and Rust encoders must write what Go's `redact.Set.Append`
writes (`go/lib/redact`).

- `redactfx/v1/*.proto`: the fixture messages — a skipped field at the top,
  nested, repeated, in a map's value, in a oneof; `Any`, `Struct`, `Value`,
  `ListValue`; a nested type without a plan; plain well-known types; a proto2
  group and extension.
- `plans.json`: the plans, in the shape of the business manifest's
  `redaction` section (`plans`: message full name → the field numbers left
  out). A message absent from it has no plan.
- `descriptors.binpb`: the fixture protos compiled, every import included.
- `vectors.json`: the cases. Each names the message `type`, its encoded
  `input` (base64; unknown fields and an extension included), the `want`ed
  body (base64; Go's `Append`, empty for a type without a plan), and the
  `secrets` — byte strings the input carries and a body never may.

An SDK passes a case when its body decodes, as `type`, to exactly what `want`
decodes to (a map's entries may come in any order, so compare decoded, not
bytes), and carries none of the `secrets`.

Go writes `descriptors.binpb` and `vectors.json` and checks them
(`go/lib/redact/vectors_test.go`; `W17_REDACT_VECTORS_UPDATE=1` rewrites
them). Python, TypeScript and Rust read them in their own tests. A behaviour
change is a change here first.
