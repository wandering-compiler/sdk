/**
 * The `i18n` namespace of `@w17/business`: catalogs and the caller's
 * language. The `.po` reader, the negotiation and the substitution stay in
 * ../i18n.ts, outside the API.
 */

export {
  COMPILE_TIME_DEFAULT_LANGUAGE,
  LANGUAGE_METADATA_KEY,
  type RegisterDirResult,
  defaultLanguage,
  localeFromContext,
  register,
  registerCatalog,
  registerDir,
  reset,
  setDefaultLanguage,
  t,
  tArgs,
} from "../i18n.js";
