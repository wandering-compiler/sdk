package grpcerr

import (
	"github.com/wandering-compiler/sdk/go/core/grpcerr/gen"
)

// The generated code's runtime moved to package grpcerr/gen in 0.3 (it has
// no LTS promise: it changes with the generator). These forwarding names keep
// code generated before 0.3 building; they are removed in 0.4. Regenerate
// (`w17ctl codegen`) to move a project onto grpcerr/gen.
//
// The Recover* names are function VALUES, not wrappers: `defer
// grpcerr.RecoverPanic(...)` must call the recovering function itself, or
// recover() would see no panic.

// ConstraintInfo is gen.ConstraintInfo.
//
// Deprecated: generated code uses grpcerr/gen; removed in 0.4.
type ConstraintInfo = gen.ConstraintInfo

// ConstraintRegistry is gen.ConstraintRegistry.
//
// Deprecated: generated code uses grpcerr/gen; removed in 0.4.
type ConstraintRegistry = gen.ConstraintRegistry

// Dialect is gen.Dialect.
//
// Deprecated: generated code uses grpcerr/gen; removed in 0.4.
type Dialect = gen.Dialect

// The dialects, gen.Dialect*.
//
// Deprecated: generated code uses grpcerr/gen; removed in 0.4.
const (
	DialectUnknown  = gen.DialectUnknown
	DialectPostgres = gen.DialectPostgres
	DialectMySQL    = gen.DialectMySQL
	DialectSQLite   = gen.DialectSQLite
)

var (
	// Wrap is gen.Wrap.
	//
	// Deprecated: generated code uses grpcerr/gen; removed in 0.4.
	Wrap = gen.Wrap

	// OnEmpty is gen.OnEmpty.
	//
	// Deprecated: generated code uses grpcerr/gen; removed in 0.4.
	OnEmpty = gen.OnEmpty

	// OnPresent is gen.OnPresent.
	//
	// Deprecated: generated code uses grpcerr/gen; removed in 0.4.
	OnPresent = gen.OnPresent

	// CommitConstraint is gen.CommitConstraint.
	//
	// Deprecated: the runtime uses grpcerr/gen; removed in 0.4.
	CommitConstraint = gen.CommitConstraint

	// CommitRetryable is gen.CommitRetryable.
	//
	// Deprecated: the runtime uses grpcerr/gen; removed in 0.4.
	CommitRetryable = gen.CommitRetryable

	// RecoverPanic is gen.RecoverPanic.
	//
	// Deprecated: generated code uses grpcerr/gen; removed in 0.4.
	RecoverPanic = gen.RecoverPanic

	// RecoverPump is gen.RecoverPump.
	//
	// Deprecated: generated code uses grpcerr/gen; removed in 0.4.
	RecoverPump = gen.RecoverPump

	// RecoverUnaryInterceptor is gen.RecoverUnaryInterceptor.
	//
	// Deprecated: generated code uses grpcerr/gen; removed in 0.4.
	RecoverUnaryInterceptor = gen.RecoverUnaryInterceptor

	// RecoverStreamInterceptor is gen.RecoverStreamInterceptor.
	//
	// Deprecated: generated code uses grpcerr/gen; removed in 0.4.
	RecoverStreamInterceptor = gen.RecoverStreamInterceptor

	// MarkAnswered is gen.MarkAnswered.
	//
	// Deprecated: the runtime uses grpcerr/gen; removed in 0.4.
	MarkAnswered = gen.MarkAnswered

	// MarkAnsweredStream is gen.MarkAnsweredStream.
	//
	// Deprecated: the runtime uses grpcerr/gen; removed in 0.4.
	MarkAnsweredStream = gen.MarkAnsweredStream
)
