<script lang="ts">
  const day = new Intl.DateTimeFormat("en-US", { dateStyle: "medium", timeZone: "UTC" });
  const p: { iso: string } = $props();
</script>

<time datetime={p.iso}>{day.format(new Date(p.iso))}</time>
