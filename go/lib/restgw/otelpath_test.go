package restgw_test

// This package's test binary runs on the path of code generated for w17
// 0.2 and older: observx is linked, and its init installs the OTel
// instrumentation (internal/otelhook) the package's spans and metrics go
// through — what the OTel assertions here check.
import _ "github.com/wandering-compiler/sdk/go/core/observx"
