import { createContentLoader } from "vitepress";

export default createContentLoader([
  "development/style/!(index|_*/**|**/_*/**).md",
]);
