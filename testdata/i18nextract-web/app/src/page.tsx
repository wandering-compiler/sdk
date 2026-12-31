import * as api from "#api";
import { t as tr, type TranslateFn } from "shop-client-react";
import { useCopy } from "@/copy";
import { t as other } from "i18next";
import { SAVE, MENU } from "./copy";

function Row({ t, name }: { t: TranslateFn; name: string }) {
  return <td title={t("A prop")}>{name}</td>;
}
const cell = (t: TranslateFn) => t("Cell");

export function Page({ lang, label }: { lang: string; label: string }) {
  const t = useCopy();
  other("Someone else's");
  return (
    <main>
      <h1>{t("Welcome, {name}", { name: "x" })}</h1>
      <p>{tr(lang, "Total: {n}", { count: 1 })}</p>
      <button title={api.t(lang, `Close`)}>{t(SAVE)}</button>
      {MENU.map((m) => t(m.label))}
      {[1].map((t) => String(t))}
      {t(label)}
      <b>{api.useT()("Direct")}</b>
      <i>{t(" ")}</i>
    </main>
  );
}
function hidden(t: (s: string) => string) {
  return t("Hidden by a parameter");
}
