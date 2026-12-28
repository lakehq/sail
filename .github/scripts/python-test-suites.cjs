const fs = require("node:fs");
const path = require("node:path");

const CHECKLIST_MARKER = "<!-- python-test-selection -->";
const OPT_IN_SUITES = new Set(["slow", "tpch", "tpcds"]);
const SECTION_TITLE = "python test selection";
const SUITE_PATTERN = /^[a-z0-9*?][a-z0-9-*?]{0,79}$/;
const ATX_HEADING = /^ {0,3}#{1,6}(?:[ \t]+(.*)|[ \t]*)$/;
const THEMATIC_BREAK =
  /^ {0,3}(?:(?:-[ \t]*){3,}|(?:\*[ \t]*){3,}|(?:_[ \t]*){3,})$/;
const PR_CHECKLIST_ITEM =
  /^ {0,3}[-*+][ \t]+\[([ xX])\][ \t]+(?:`([^`]+)`|([^\s`]+))[ \t]*$/;

function formatInlineCode(text) {
  const clean = text.replace(/[\r\n\t\u2028\u2029]+/g, " ");
  const snippet = clean.length > 80 ? `${clean.slice(0, 77)}...` : clean;
  const longestRun = Math.max(
    0,
    ...(snippet.match(/`+/g) ?? []).map((run) => run.length),
  );
  const fence = "`".repeat(longestRun + 1);
  const pad =
    snippet.startsWith("`") ||
    snippet.endsWith("`") ||
    snippet.startsWith(" ") ||
    snippet.endsWith(" ")
      ? " "
      : "";
  return `${fence}${pad}${snippet}${pad}${fence}`;
}

function matchSuitePattern(pattern, name) {
  let pi = 0;
  let ni = 0;
  let starIndex = -1;
  let matchIndex = 0;
  while (ni < name.length) {
    if (
      pi < pattern.length &&
      (pattern[pi] === "?" || pattern[pi] === name[ni])
    ) {
      pi += 1;
      ni += 1;
    } else if (pi < pattern.length && pattern[pi] === "*") {
      starIndex = pi;
      matchIndex = ni;
      pi += 1;
    } else if (starIndex !== -1) {
      pi = starIndex + 1;
      matchIndex += 1;
      ni = matchIndex;
    } else {
      return false;
    }
  }
  while (pi < pattern.length && pattern[pi] === "*") {
    pi += 1;
  }
  return pi === pattern.length;
}

function findClosingBackticks(line, from, count) {
  let i = from;
  while (i < line.length) {
    if (line[i] !== "`") {
      i += 1;
      continue;
    }
    let end = i;
    while (end < line.length && line[end] === "`") {
      end += 1;
    }
    if (end - i === count) {
      return end;
    }
    i = end;
  }
  return -1;
}

function stripHtmlComments(line, inComment) {
  let result = "";
  let i = 0;
  let active = inComment;

  while (i < line.length) {
    if (active) {
      const end = line.indexOf("-->", i);
      if (end === -1) {
        return { text: result, inComment: true };
      }
      i = end + 3;
      active = false;
      continue;
    }

    if (line[i] === "\\" && i + 1 < line.length) {
      result += line.slice(i, i + 2);
      i += 2;
      continue;
    }

    if (line[i] === "`") {
      let tickEnd = i;
      while (tickEnd < line.length && line[tickEnd] === "`") {
        tickEnd += 1;
      }
      const closeEnd = findClosingBackticks(line, tickEnd, tickEnd - i);
      if (closeEnd !== -1) {
        result += line.slice(i, closeEnd);
        i = closeEnd;
        continue;
      }
      result += line.slice(i, tickEnd);
      i = tickEnd;
      continue;
    }

    if (line.startsWith("<!--", i)) {
      active = true;
      i += 4;
      continue;
    }

    result += line[i];
    i += 1;
  }

  return { text: result, inComment: active };
}

function matchHeading(line) {
  const match = line.match(ATX_HEADING);
  if (!match) return null;
  return (match[1] ?? "").replace(/[ \t]+#+[ \t]*$/, "").trim();
}

function parsePullRequestRules(body) {
  if (typeof body !== "string" || !body) {
    return { rules: [], error: null };
  }

  const rules = [];
  let closeFence = null;
  let inHtmlComment = false;
  let inSection = false;
  let foundSection = false;

  for (const rawLine of body.split(/\r?\n/)) {
    if (!inHtmlComment) {
      if (closeFence) {
        if (closeFence.test(rawLine)) {
          closeFence = null;
        }
        continue;
      }

      const fenceMatch = rawLine.match(/^ {0,3}(`{3,}|~{3,})(.*)$/);
      if (
        fenceMatch &&
        !(fenceMatch[1][0] === "`" && fenceMatch[2].includes("`"))
      ) {
        if (inSection) {
          return {
            rules: [],
            error:
              'Unexpected code block in the "Python Test Selection" section.',
          };
        }
        closeFence = new RegExp(
          `^ {0,3}${fenceMatch[1][0]}{${fenceMatch[1].length},}[ \\t]*$`,
        );
        continue;
      }
    }

    const stripped = stripHtmlComments(rawLine, inHtmlComment);
    inHtmlComment = stripped.inComment;
    const line = stripped.text;

    const headingTitle = matchHeading(line);
    if (headingTitle !== null) {
      if (headingTitle.toLowerCase() === SECTION_TITLE) {
        if (foundSection) {
          return {
            rules: [],
            error:
              'Multiple "Python Test Selection" sections were found in the pull request description.',
          };
        }
        foundSection = true;
        inSection = true;
        continue;
      }
      inSection = false;
      continue;
    }

    if (!inSection || !line.trim()) {
      continue;
    }

    if (THEMATIC_BREAK.test(line)) {
      inSection = false;
      continue;
    }

    const itemMatch = line.match(PR_CHECKLIST_ITEM);
    if (!itemMatch) {
      return {
        rules: [],
        error: `Invalid checklist item ${formatInlineCode(line.trim())} in the "Python Test Selection" section.`,
      };
    }

    const enabled = itemMatch[1].toLowerCase() === "x";
    const pattern = itemMatch[2] ?? itemMatch[3];
    if (!SUITE_PATTERN.test(pattern)) {
      return {
        rules: [],
        error: `Invalid suite pattern ${formatInlineCode(pattern)} in the "Python Test Selection" section.`,
      };
    }

    rules.push({ pattern, enabled });
  }

  if (inSection && inHtmlComment) {
    return {
      rules: [],
      error: 'Unclosed HTML comment in the "Python Test Selection" section.',
    };
  }

  return { rules, error: null };
}

function applySuiteRules(suites, rules) {
  const overrides = {};
  for (const { name } of suites) {
    for (const { pattern, enabled } of rules) {
      if (matchSuitePattern(pattern, name)) {
        overrides[name] = enabled;
      }
    }
  }
  return overrides;
}

function findUnmatchedPatterns(suites, rules) {
  const unmatched = [];
  const seen = new Set();
  for (const { pattern } of rules) {
    if (seen.has(pattern)) continue;
    seen.add(pattern);
    if (!suites.some(({ name }) => matchSuitePattern(pattern, name))) {
      unmatched.push(pattern);
    }
  }
  return unmatched;
}

function parseDispatchRules(input) {
  if (input == null) {
    return [];
  }
  if (typeof input !== "string") {
    throw new Error("Expected a string for python_test_suites");
  }
  const tokens = input.trim().split(/\s+/).filter(Boolean);
  const rules = [];
  for (const token of tokens) {
    const excluded = token.startsWith("!");
    const pattern = excluded ? token.slice(1) : token;
    if (!SUITE_PATTERN.test(pattern)) {
      throw new Error(
        `Invalid Python test suite pattern "${token}". Use whitespace-separated suite patterns with optional "*" and "?" wildcards, and prefix with "!" to exclude.`,
      );
    }
    rules.push({ pattern, enabled: !excluded });
  }
  return rules;
}

function resolveSuiteChoices(suites, event, overrides = {}) {
  if (
    !["pull_request", "push", "schedule", "workflow_dispatch"].includes(event)
  ) {
    throw new Error(`Unsupported Python test event: ${event}`);
  }
  return suites
    .filter(({ name }) => {
      if (event === "workflow_dispatch") {
        return Object.hasOwn(overrides, name) && overrides[name] === true;
      }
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
  const checkbox = /^- \[([ xX])\] `([a-z0-9][a-z0-9-]*)`(?:\s|$)/;
  for (const line of body.split(/\r?\n/)) {
    const match = line.match(checkbox);
    if (match) {
      choices[match[2]] = match[1].toLowerCase() === "x";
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

async function readPullRequestRules({ github, context }) {
  const pr = context.payload.pull_request;
  if (!pr) return { rules: [], error: null };
  const { data } = await github.rest.pulls.get({
    ...context.repo,
    pull_number: pr.number,
  });
  return parsePullRequestRules(data.body ?? "");
}

function writeSuiteReport({
  context,
  suites,
  choices,
  lockedSuites = [],
  ruleCount = 0,
  unmatchedPatterns = [],
  error = null,
  reportPath,
}) {
  if (!context.payload.pull_request) return;
  const report = renderSuiteChecklist(
    suites,
    {
      id: context.runId,
      run_number: context.runNumber,
      repository: { full_name: `${context.repo.owner}/${context.repo.repo}` },
    },
    choices,
    { lockedSuites, ruleCount, unmatchedPatterns, error },
  );
  fs.mkdirSync(path.dirname(reportPath), { recursive: true });
  fs.writeFileSync(reportPath, report);
}

function renderSuiteChecklist(
  suites,
  run,
  selectedSuites,
  {
    lockedSuites = [],
    ruleCount = 0,
    unmatchedPatterns = [],
    error = null,
  } = {},
) {
  const enabled = new Set(selectedSuites);
  const locked = new Set(lockedSuites);
  const activeSuites = selectedSuites
    .map((name) => `<kbd><b>${name}</b></kbd>`)
    .join(" ");
  const lines = suites.map(({ name, test_count }) => {
    const count = `${test_count} ${test_count === 1 ? "test" : "tests"}`;
    const suffix = locked.has(name) ? " :lock:" : "";
    return `- [${enabled.has(name) ? "x" : " "}] \`${name}\` (${count})${suffix}`;
  });
  const ruleSummary = error
    ? null
    : ruleCount === 0
      ? "No test selection rules were discovered in the pull request description."
      : `There ${ruleCount === 1 ? "was" : "were"} ${ruleCount} test selection ${ruleCount === 1 ? "rule" : "rules"} discovered in the pull request description.`;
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
    [
      ":lock: Suites marked with a lock are overridden by rules in the pull request description.",
      "Removing a rule unlocks the affected suites without resetting their checkboxes.",
      "Update the pull request description, or remove the rule and edit this comment, to change those suites.",
    ].join(" "),
    "",
    ...lines,
    "",
    "</details>",
    ...(error
      ? [
          "",
          [
            ":warning: Failed to parse test selection rules from the pull request description.",
            error,
            "Pull request description rules were ignored for this build.",
          ].join(" "),
        ]
      : []),
    ...(!error && unmatchedPatterns.length > 0
      ? [
          "",
          `:warning: The following test selection ${unmatchedPatterns.length === 1 ? "pattern" : "patterns"} in the pull request description did not match any discovered test suites: ${unmatchedPatterns.map(formatInlineCode).join(", ")}.`,
        ]
      : []),
    "",
    [
      `The test suites were discovered by [Build #${run.run_number}](https://github.com/${run.repository.full_name}/actions/runs/${run.id}).`,
      ...(ruleSummary ? [ruleSummary] : []),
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
  suiteInput = "",
  inventoryPath,
  reportPath,
}) {
  const suites = validateInventory(
    JSON.parse(fs.readFileSync(inventoryPath, "utf8")),
  );
  const [commentOverrides, { rules, error }] = await Promise.all([
    readSuiteChoices({ github, context }),
    readPullRequestRules({ github, context }),
  ]);
  const pullRequestOverrides =
    context.eventName === "pull_request" ? applySuiteRules(suites, rules) : {};
  const unmatchedPatterns =
    context.eventName === "pull_request"
      ? findUnmatchedPatterns(suites, rules)
      : [];
  const dispatchRules =
    context.eventName === "workflow_dispatch"
      ? parseDispatchRules(suiteInput)
      : [];
  let dispatchOverrides = {};
  if (context.eventName === "workflow_dispatch") {
    const unmatchedDispatchPatterns = findUnmatchedPatterns(
      suites,
      dispatchRules,
    );
    if (unmatchedDispatchPatterns.length > 0) {
      throw new Error(
        `Python test suite ${unmatchedDispatchPatterns.length === 1 ? "pattern" : "patterns"} did not match any discovered suites: ${unmatchedDispatchPatterns.join(", ")}.`,
      );
    }
    dispatchOverrides = applySuiteRules(suites, dispatchRules);
  }
  const choices = resolveSuiteChoices(
    suites,
    context.eventName,
    context.eventName === "workflow_dispatch"
      ? dispatchOverrides
      : {
          ...commentOverrides,
          ...pullRequestOverrides,
        },
  );
  if (
    context.eventName === "workflow_dispatch" &&
    dispatchRules.length > 0 &&
    choices.length === 0
  ) {
    throw new Error(
      'Python test suite patterns did not select any suites. Patterns are evaluated in order starting from an empty selection (for example, "* !integration-*"). Leave the input empty to skip Python tests.',
    );
  }
  const isFullRun =
    context.eventName === "schedule" ||
    (context.eventName === "workflow_dispatch" &&
      choices.length === suites.length);
  const partial = !isFullRun;
  writeSuiteReport({
    context,
    suites,
    choices,
    lockedSuites: Object.keys(pullRequestOverrides),
    ruleCount: rules.length,
    unmatchedPatterns,
    error,
    reportPath,
  });
  return { choices, partial };
}

module.exports = {
  matchSuitePattern,
  parsePullRequestRules,
  parseDispatchRules,
  applySuiteRules,
  findUnmatchedPatterns,
  resolveSuiteChoices,
  validateInventory,
  parseSuiteChoices,
  renderSuiteChecklist,
  readSuiteChoices,
  readPullRequestRules,
  writeSuiteReport,
  preparePythonTestSuites,
};
