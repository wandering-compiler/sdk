import { createRender } from "@w17/ssr-vue";
import { createApp } from "./app";
import { renderWithData } from "./client";

export const render = createRender({ renderWithData, app: createApp });
