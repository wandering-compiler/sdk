/**
 * The `distx` namespace of `@w17/business`: what a handler uses to run a
 * distributed transaction. The runtime's own wiring (the remote-commit wait,
 * the test hooks, the wire constants) stays in ../distx.ts, outside the API.
 */

export {
  type BeginRequestInit,
  CommitOutcomeUnknownError,
  DistxError,
  ErrCommitOutcomeUnknown,
  ErrHandleFinished,
  ErrNestedMismatch,
  ErrRollbackOnly,
  HandleFinishedError,
  Isolation,
  NestedMismatchError,
  Outcome,
  RollbackOnlyError,
  type TxClient,
  TxHandle,
  begin,
  beginRequest,
  onCommit,
  run,
} from "../distx.js";
