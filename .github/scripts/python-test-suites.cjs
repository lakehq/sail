const fs = require("node:fs");
const path = require("node:path");

const CHECKLIST_MARKER = "<!-- python-test-selection -->";
const TEMPLATE_PATH = path.join(__dirname, "../pull_request_template.md");
const DESCRIPTION_START_RE = /^[ \t]*<!--\s*python-test-selection\s*-->[ \t]*$/;
const DESCRIPTION_END_RE =
  /^[ \t]*<!--\s*\/\s*python-test-selection\s*-->[ \t]*$/;
const MAINTAINER_ASSOCIATIONS = new Set(["OWNER", "MEMBER", "COLLABORATOR"]);
const OPT_IN_SUITES = new Set(["slow", "tpch", "tpcds"]);

function resolveSuiteChoices(suites, event, overrides) {
  if (!["pull_request", "push", "schedule"].includes(event)) {
    throw new Error(`Unsupported Python test event: ${event}`);
  }
  return suites
    .filter(({ name }) => {
      if (event === "pull_request" && Object.hasOwn(overrides, name)) {
        return overrides[name];
      }
      return (
        event === "schedule" ||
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

function extractDescriptionSelectionText(body) {
  if (!body) return "";
  const lines = body.split(/\r?\n/);
  const selected = [];
  let inBlock = false;
  let closingFence = null;

  for (const line of lines) {
    if (closingFence) {
      if (closingFence.test(line)) closingFence = null;
      continue;
    }

    // A fenced example can start on the same line as a list marker.
    const fence = line.match(
      /^( {0,3}(?:(?:[-+*]|\d{1,9}[.)]) +)?)(`{3,}|~{3,})(.*)$/,
    );
    if (fence && (fence[2][0] === "~" || !fence[3].includes("`"))) {
      const [, indent, marker] = fence;
      const width = indent.trim() ? indent.length + 3 : 3;
      closingFence = new RegExp(
        `^ {0,${width}}${marker[0]}{${marker.length},}[ \\t]*$`,
      );
      continue;
    }

    if (DESCRIPTION_START_RE.test(line)) {
      inBlock = true;
      continue;
    }
    if (inBlock && DESCRIPTION_END_RE.test(line)) {
      inBlock = false;
      continue;
    }
    if (inBlock) {
      selected.push(line);
    }
  }

  return selected.join("\n");
}

function parseDescriptionSuiteChoices(body, suites) {
  const section = extractDescriptionSelectionText(body);
  if (!section) return {};
  // A PR can add or remove suites before the scheduled template refresh.
  const template = extractDescriptionSelectionText(
    fs.readFileSync(TEMPLATE_PATH, "utf8"),
  );
  if (section.trim() === template.trim()) return {};
  const defaults = parseSuiteChoices(template);
  const choices = {};
  const checkboxes = /^- \[([ xX])\] `([^`\r\n]+)`(?:\s|$)/gm;
  for (const [, checked, pattern] of section.matchAll(checkboxes)) {
    const enabled = checked.toLowerCase() === "x";
    const wildcard = pattern.endsWith("*");
    const prefix = wildcard ? pattern.slice(0, -1) : pattern;
    const matches = suites.filter(({ name }) =>
      wildcard ? name.startsWith(prefix) : name === pattern,
    );
    if (enabled && !matches.length && !Object.hasOwn(defaults, pattern)) {
      throw new Error(`No Python test suites match "${pattern}"`);
    }
    for (const { name } of matches) {
      choices[name] = enabled;
    }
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

async function readSuiteChoices({ github, context, suites }) {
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
  if (comment) {
    return parseSuiteChoices(comment.body);
  }
  const { data: pullRequest } = await github.rest.pulls.get({
    ...context.repo,
    pull_number: pr.number,
  });
  if (!MAINTAINER_ASSOCIATIONS.has(pullRequest.author_association)) {
    return {};
  }
  return parseDescriptionSuiteChoices(pullRequest.body ?? "", suites);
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

function renderSuiteCheckbox(name, enabled) {
  return `- [${enabled.has(name) ? "x" : " "}] \`${name}\``;
}

function renderSuiteTemplate(suites) {
  const template = fs.readFileSync(TEMPLATE_PATH, "utf8");
  const start = template.indexOf(CHECKLIST_MARKER);
  const end = template.indexOf("<!-- /python-test-selection -->");
  if (start < 0 || end <= start) throw new Error("Invalid PR template markers");

  const enabled = new Set(resolveSuiteChoices(suites, "pull_request", {}));
  const lines = suites.map(({ name }) => renderSuiteCheckbox(name, enabled));
  return [
    template.slice(0, start + CHECKLIST_MARKER.length),
    ...lines,
    template.slice(end),
  ].join("\n");
}

function renderSuiteChecklist(suites, run, selectedSuites) {
  const enabled = new Set(selectedSuites);
  const activeSuites = selectedSuites
    .map((name) => `<kbd><b>${name}</b></kbd>`)
    .join(" ");
  const lines = suites.map(
    ({ name, test_count }) =>
      `${renderSuiteCheckbox(name, enabled)} (${test_count} ${test_count === 1 ? "test" : "tests"})`,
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

function readInventory(inventoryPath) {
  return validateInventory(JSON.parse(fs.readFileSync(inventoryPath, "utf8")));
}

async function preparePythonTestSuites({
  github,
  context,
  inventoryPath,
  reportPath,
}) {
  const suites = readInventory(inventoryPath);
  const overrides = await readSuiteChoices({ github, context, suites });
  const choices = resolveSuiteChoices(suites, context.eventName, overrides);
  writeSuiteReport({ context, suites, choices, reportPath });
  return choices;
}

module.exports = {
  resolveSuiteChoices,
  validateInventory,
  readInventory,
  renderSuiteTemplate,
  parseSuiteChoices,
  parseDescriptionSuiteChoices,
  renderSuiteChecklist,
  readSuiteChoices,
  writeSuiteReport,
  preparePythonTestSuites,
};
