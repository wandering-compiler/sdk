package eventlog

// This package's test binary runs on the path of code generated for w17
// 0.2 and older: observx is linked, and its init installs the request
// telemetry sink and span hooks (internal/otelhook) the request records
// go through — what the telemetry assertions here check.
import _ "github.com/wandering-compiler/sdk/go/core/observx"
