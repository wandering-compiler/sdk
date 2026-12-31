import { msg } from "../api";
export { useT as useCopy, t } from "../api/index.js";

export const SAVE = "Save" + " changes";
export const MENU = [{ label: msg("Orders") }, { label: msg("Customers") }];
export const broken = (s: string) => msg(s);
