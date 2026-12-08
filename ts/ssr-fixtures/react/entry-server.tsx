import { createRender } from "@w17/ssr-react";
import { App } from "./app";
import { renderWithData } from "./client";

export const render = createRender({ renderWithData, app: (ctx) => <App ctx={ctx} /> });
