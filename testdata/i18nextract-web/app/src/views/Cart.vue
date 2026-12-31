<script setup lang="ts">
import { useT } from "@/../api";
const t = useT();
const title = t("Cart");
</script>

<template>
  <!-- {{ t("Commented out") }} -->
  <h1 :title="t('Your cart')">{{ title }}</h1>
  <p v-if="n > 0">{{ t("{n} items", { n }) }} it's {{ t('After an apostrophe') }}</p>
  <p>{{ format("x") }} {{ at("Not t") }}</p>
</template>
