const test = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");

const {
  resolveSuiteChoices,
  parseDescriptionSuiteChoices,
  readSuiteChoices,
  preparePythonTestSuites,
} = require("./python-test-suites.cjs");

const SUITES = [
  { name: "benchmark", test_count: 3 },
  { name: "default", test_count: 10 },
  { name: "delta", test_count: 12 },
  { name: "integration-delta", test_count: 4 },
  { name: "integration-hms", test_count: 5 },
  { name: "integration-unity", test_count: 6 },
  { name: "slow", test_count: 2 },
];

test("parseDescriptionSuiteChoices parses enabled and disabled suites inside markers", () => {
  const body = [
    "## Summary",
    "",
    "- [x] `slow` unrelated checkbox before marker",
    "",
    "<!-- python-test-selection -->",
    "- [x] `integration-unity`",
    "- [X] `integration-delta` (4 tests)",
    "- [ ] `benchmark`",
    "<!-- /python-test-selection -->",
    "",
    "- [ ] `delta` unrelated checkbox after marker",
  ].join("\n");

  const overrides = parseDescriptionSuiteChoices(body, SUITES);
  assert.deepEqual(overrides, {
    "integration-unity": true,
    "integration-delta": true,
    benchmark: false,
  });

  assert.deepEqual(resolveSuiteChoices(SUITES, "pull_request", overrides), [
    "default",
    "delta",
    "integration-delta",
    "integration-unity",
  ]);
});

test("parseDescriptionSuiteChoices supports wildcards in order", () => {
  const exclusiveBody = [
    "<!-- python-test-selection -->",
    "- [ ] `*`",
    "- [x] `delta`",
    "- [x] `integration-delta`",
    "<!-- /python-test-selection -->",
  ].join("\r\n");

  const exclusiveOverrides = parseDescriptionSuiteChoices(
    exclusiveBody,
    SUITES,
  );
  assert.deepEqual(
    resolveSuiteChoices(SUITES, "pull_request", exclusiveOverrides),
    ["delta", "integration-delta"],
  );

  const groupBody = [
    "<!-- python-test-selection -->",
    "- [x] `integration-*`",
    "- [ ] `integration-hms`",
    "<!-- /python-test-selection -->",
  ].join("\n");

  const groupOverrides = parseDescriptionSuiteChoices(groupBody, SUITES);
  assert.deepEqual(
    resolveSuiteChoices(SUITES, "pull_request", groupOverrides),
    [
      "benchmark",
      "default",
      "delta",
      "integration-delta",
      "integration-unity",
    ],
  );
});

test("parseDescriptionSuiteChoices ignores markers inside fenced code blocks", () => {
  const body = [
    "Example:",
    "```markdown",
    "<!-- python-test-selection -->",
    "- [x] `slow`",
    "<!-- /python-test-selection -->",
    "```",
    "~~~markdown",
    "<!-- python-test-selection -->",
    "- [ ] `delta`",
    "<!-- /python-test-selection -->",
    "~~~",
    "",
    "<!-- python-test-selection -->",
    "- [x] `integration-unity`",
    "<!-- /python-test-selection -->",
  ].join("\n");

  assert.deepEqual(parseDescriptionSuiteChoices(body, SUITES), {
    "integration-unity": true,
  });
});

test("parseDescriptionSuiteChoices handles unclosed block and empty body", () => {
  assert.deepEqual(parseDescriptionSuiteChoices("", SUITES), {});
  assert.deepEqual(parseDescriptionSuiteChoices(null, SUITES), {});

  const body = [
    "Description text",
    "<!-- python-test-selection -->",
    "- [x] `integration-hms`",
  ].join("\n");
  assert.deepEqual(parseDescriptionSuiteChoices(body, SUITES), {
    "integration-hms": true,
  });
});

test("readSuiteChoices falls back to PR description before checklist comment exists", async () => {
  let pullsGetCalls = 0;
  const github = {
    paginate: async () => [
      {
        user: { login: "github-actions[bot]" },
        body: "### Python Test Selection\n\nPlaceholder comment\n<!-- Sticky Pull Request Commentpython-test-selection -->",
      },
    ],
    rest: {
      issues: { listComments: () => {} },
      pulls: {
        get: async () => {
          pullsGetCalls += 1;
          return {
            data: {
              author_association: "MEMBER",
              body: "<!-- python-test-selection -->\n- [x] `integration-unity`\n<!-- /python-test-selection -->",
            },
          };
        },
      },
    },
  };
  const context = {
    repo: { owner: "lakehq", repo: "sail" },
    payload: { pull_request: { number: 123 } },
  };

  const overrides = await readSuiteChoices({ github, context, suites: SUITES });
  assert.equal(pullsGetCalls, 1);
  assert.deepEqual(overrides, { "integration-unity": true });
});

test("readSuiteChoices ignores PR description for non-maintainer authors", async () => {
  for (const association of [
    "CONTRIBUTOR",
    "FIRST_TIME_CONTRIBUTOR",
    "FIRST_TIMER",
    "NONE",
    undefined,
  ]) {
    const github = {
      paginate: async () => [],
      rest: {
        issues: { listComments: () => {} },
        pulls: {
          get: async () => ({
            data: {
              author_association: association,
              body: "<!-- python-test-selection -->\n- [x] `integration-unity`\n<!-- /python-test-selection -->",
            },
          }),
        },
      },
    };
    const context = {
      repo: { owner: "lakehq", repo: "sail" },
      payload: { pull_request: { number: 123 } },
    };

    const overrides = await readSuiteChoices({
      github,
      context,
      suites: SUITES,
    });
    assert.deepEqual(overrides, {});
  }
});

test("readSuiteChoices prefers published checklist comment over PR description", async () => {
  let pullsGetCalls = 0;
  const github = {
    paginate: async () => [
      {
        user: { login: "github-actions[bot]" },
        body: [
          "<!-- sail-pull-request-report:v1 {} -->",
          "<!-- python-test-selection -->",
          "- [x] `delta` (12 tests)",
          "- [ ] `integration-unity` (6 tests)",
        ].join("\n"),
      },
    ],
    rest: {
      issues: { listComments: () => {} },
      pulls: {
        get: async () => {
          pullsGetCalls += 1;
          return {
            data: {
              author_association: "MEMBER",
              body: "<!-- python-test-selection -->\n- [x] `integration-unity`\n<!-- /python-test-selection -->",
            },
          };
        },
      },
    },
  };
  const context = {
    repo: { owner: "lakehq", repo: "sail" },
    payload: { pull_request: { number: 123 } },
  };

  const overrides = await readSuiteChoices({ github, context, suites: SUITES });
  assert.equal(pullsGetCalls, 0);
  assert.deepEqual(overrides, { delta: true, "integration-unity": false });
});

test("preparePythonTestSuites applies PR description selection on first run and writes report", async () => {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "sail-suites-test-"));
  const inventoryPath = path.join(tmpDir, "inventory.json");
  const reportPath = path.join(tmpDir, "report.md");
  fs.writeFileSync(inventoryPath, JSON.stringify(SUITES));

  const github = {
    paginate: async () => [],
    rest: {
      issues: { listComments: () => {} },
      pulls: {
        get: async () => ({
          data: {
            author_association: "COLLABORATOR",
            body: [
              "<!-- python-test-selection -->",
              "- [ ] `*`",
              "- [x] `delta`",
              "- [x] `integration-unity`",
              "<!-- /python-test-selection -->",
            ].join("\n"),
          },
        }),
      },
    },
  };
  const context = {
    eventName: "pull_request",
    runId: 42,
    runNumber: 7,
    repo: { owner: "lakehq", repo: "sail" },
    payload: { pull_request: { number: 123 } },
  };

  try {
    const choices = await preparePythonTestSuites({
      github,
      context,
      inventoryPath,
      reportPath,
    });
    assert.deepEqual(choices, ["delta", "integration-unity"]);

    const report = fs.readFileSync(reportPath, "utf8");
    assert.match(report, /- \[x\] `delta` \(12 tests\)/);
    assert.match(report, /- \[x\] `integration-unity` \(6 tests\)/);
    assert.match(report, /- \[ \] `default` \(10 tests\)/);
    assert.match(report, /- \[ \] `benchmark` \(3 tests\)/);
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});
