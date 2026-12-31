<script lang="ts">
  import { translator } from "~/../api";
  let { lang } = $props();
  const t = $derived(translator(lang));
</script>

<button aria-label={t("Buy")}>{t(`Buy now`)}</button>
