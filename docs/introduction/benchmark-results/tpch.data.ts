import { createVegaLoader } from "../../.vitepress/theme/utils/vega.ts";

export default createVegaLoader(
  [
    "./query-time.vega.json",
    "./query-speed-up.vega.json",
    "./resource-utilization.vega.json",
  ],
  import.meta.dirname,
  {
    "resource-utilization.vega.json": {
      spark: [{ name: "engine", value: "Spark" }],
      sail: [{ name: "engine", value: "Sail" }],
    },
  },
);
