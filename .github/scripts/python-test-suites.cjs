const fs = require("node:fs");
const path = require("node:path");

const CHECKLIST_MARKER = "<!-- python-test-selection -->";
const OPT_IN_SUITES = new Set(["slow", "tpch", "tpcds"]);

function resolveSuiteChoices(suites, event, overrides, { full = false } = {}) {
  if (
    !["pull_request", "push", "schedule", "workflow_dispatch"].includes(event)
  ) {
    throw new Error(`Unsupported Python test event: ${event}`);
  }
  return suites
    .filter(({ name }) => {
      if (event === "pull_request" && Object.hasOwn(overrides, name)) {
        return overrides[name];
      }
      return (
        event === "schedule" ||
        (event !== "pull_request" && full) ||
        (!OPT_IN_SUITES.has(name) && !name.startsWith("integration-"))
      );
    })
    .map(({ name }) => name);
}

function parseSuiteChoices(body) {
  const choices = {};
  const checkboxes = /^- \[([ xX])\] `([a-z0-9][a-z0-9-]*)`(?:\s|$)/gm;
  for (const [, checked, name] of body.matchAll(checkboxes)) {
    choices[name] = checked.toLowerCase() === "x";
  }
  return choices;
}

function validateInventory(inventory) {
  if (!Array.isArray(inventory)) {
    throw new Error("Expected an inventory array");
  }
  if (!inventory.length || inventory.length > 200)
    throw new Error("Invalid inventory size");
  const names = new Set();
  for (const entry of inventory) {
    if (!entry || typeof entry !== "object" || Array.isArray(entry))
      throw new Error("Invalid inventory entry");
    const { name, test_count } = entry;
    if (
      typeof name !== "string" ||
      !/^[a-z0-9][a-z0-9-]{0,79}$/.test(name) ||
      names.has(name) ||
      !Number.isSafeInteger(test_count) ||
      test_count <= 0
    ) {
      throw new Error("Invalid inventory entry");
    }
    names.add(name);
  }
  return [...inventory].sort((a, b) => a.name.localeCompare(b.name));
}

async function readSuiteChoices({ github, context }) {
  const pr = context.payload.pull_request;
  if (!pr) return {};
  const comments = await github.paginate(github.rest.issues.listComments, {
    ...context.repo,
    issue_number: pr.number,
    per_page: 100,
  });
  const comment = comments.find(
    ({ body, user }) =>
      user?.login === "github-actions[bot]" &&
      body?.split(/\r?\n/, 3).includes(CHECKLIST_MARKER),
  );
  return comment ? parseSuiteChoices(comment.body) : {};
}

function writeSuiteReport({ context, suites, choices, reportPath }) {
  if (!context.payload.pull_request) return;
  const report = renderSuiteChecklist(
    suites,
    {
      id: context.runId,
      run_number: context.runNumber,
      repository: { full_name: `${context.repo.owner}/${context.repo.repo}` },
    },
    choices,
  );
  fs.mkdirSync(path.dirname(reportPath), { recursive: true });
  fs.writeFileSync(reportPath, report);
}

function renderSuiteChecklist(suites, run, selectedSuites) {
  const enabled = new Set(selectedSuites);
  const activeSuites = selectedSuites
    .map((name) => `<kbd><b>${name}</b></kbd>`)
    .join(" ");
  const lines = suites.map(
    ({ name, test_count }) =>
      `- [${enabled.has(name) ? "x" : " "}] \`${name}\` (${test_count} ${test_count === 1 ? "test" : "tests"})`,
  );
  return [
    CHECKLIST_MARKER,
    "",
    "### Python Test Selection",
    "",
    "Please expand the list to view or select test suites.",
    "",
    "<details>",
    "<summary>Test Suites</summary>",
    "",
    [
      "Maintainers can edit the checkboxes below, then **re-run all jobs** or push a commit to apply their selection.",
      "The build reads these choices after test discovery and keeps them when new test suites are discovered.",
      "Editing this comment does not start a build.",
    ].join(" "),
    "",
    [
      ":warning: Wait for the build to finish before editing this comment.",
      "When the build publishes its report, it overwrites any edits made while it was running.",
    ].join(" "),
    "",
    ...lines,
    "",
    "</details>",
    "",
    [
      `The test suites were discovered by [Build #${run.run_number}](https://github.com/${run.repository.full_name}/actions/runs/${run.id}).`,
      activeSuites
        ? "The following test suites were active for this build."
        : "No test suites were active for this build.",
    ].join(" "),
    ...(activeSuites ? ["", activeSuites] : []),
  ].join("\n");
}

async function preparePythonTestSuites({
  github,
  context,
  full = false,
  inventoryPath,
  reportPath,
}) {
  const suites = validateInventory(
    JSON.parse(fs.readFileSync(inventoryPath, "utf8")),
  );
  const overrides = await readSuiteChoices({ github, context });
  const choices = resolveSuiteChoices(suites, context.eventName, overrides, {
    full,
  });
  writeSuiteReport({ context, suites, choices, reportPath });
  return choices;
}

module.exports = {
  resolveSuiteChoices,
  validateInventory,
  parseSuiteChoices,
  renderSuiteChecklist,
  readSuiteChoices,
  writeSuiteReport,
  preparePythonTestSuites,
};
