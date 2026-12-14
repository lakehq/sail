import { createVegaLoader } from "../../.vitepress/theme/utils/vega.ts";

export default createVegaLoader(
  ["./tpcds-query-time.vega.json"],
  import.meta.dirname,
  {
    "tpcds-query-time.vega.json": {
      "1tb": [{ name: "dataset", value: "1 TB" }],
      "3tb": [{ name: "dataset", value: "3 TB" }],
    },
  },
);
