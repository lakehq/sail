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
  /^ {0,3}[-*+][ \t]+\[([ xX])\][ \t]+(?:`([^`]+)`|([^\s`]+))(?:[ \t]+\(\d+[ \t]+tests?\))?(?:[ \t]+(?::lock:|🔒))?[ \t]*$/;

function formatInlineCode(text) {
  const clean = text.replace(/[\r\n\t]+/g, " ").trim();
  const snippet = clean.length > 80 ? `${clean.slice(0, 77)}...` : clean;
  const longestRun = Math.max(
    0,
    ...[...snippet.matchAll(/`+/g)].map(([run]) => run.length),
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

function stripHtmlComments(line, inComment) {
  let text = "";
  let cursor = 0;
  let inside = inComment;
  while (cursor < line.length) {
    if (inside) {
      const end = line.indexOf("-->", cursor);
      if (end === -1) {
        return { text, inComment: true };
      }
      cursor = end + 3;
      inside = false;
    } else {
      const start = line.indexOf("<!--", cursor);
      if (start === -1) {
        text += line.slice(cursor);
        return { text, inComment: false };
      }
      text += line.slice(cursor, start);
      cursor = start + 4;
      inside = true;
    }
  }
  return { text, inComment: inside };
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
  let activeFence = null;
  let inHtmlComment = false;
  let inSection = false;
  let sectionCount = 0;
  let sectionLineNumber = 0;

  for (const rawLine of body.split(/\r?\n/)) {
    if (!inHtmlComment) {
      if (activeFence) {
        const closePattern = new RegExp(
          `^ {0,3}${activeFence.char}{${activeFence.length},}[ \\t]*$`,
        );
        if (closePattern.test(rawLine)) {
          activeFence = null;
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
        activeFence = { char: fenceMatch[1][0], length: fenceMatch[1].length };
        continue;
      }
    }

    const stripped = stripHtmlComments(rawLine, inHtmlComment);
    inHtmlComment = stripped.inComment;
    const line = stripped.text;

    const headingTitle = matchHeading(line);
    if (headingTitle !== null) {
      if (headingTitle.toLowerCase() === SECTION_TITLE) {
        sectionCount += 1;
        if (sectionCount > 1) {
          return {
            rules: [],
            error:
              'Multiple "Python Test Selection" sections were found in the pull request description.',
          };
        }
        inSection = true;
        sectionLineNumber = 0;
        continue;
      }
      if (inSection) {
        inSection = false;
      }
      continue;
    }

    if (!inSection) {
      continue;
    }

    sectionLineNumber += 1;

    if (!line.trim()) {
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
        error: `Line ${sectionLineNumber} of the "Python Test Selection" section is not a valid checklist item: ${formatInlineCode(line)}.`,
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

function resolvePullRequestOverrides(suites, rules) {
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

function resolveSuiteChoices(
  suites,
  event,
  commentOverrides = {},
  pullRequestRules = [],
) {
  if (!["pull_request", "push", "schedule"].includes(event)) {
    throw new Error(`Unsupported Python test event: ${event}`);
  }
  const pullRequestOverrides =
    event === "pull_request"
      ? resolvePullRequestOverrides(suites, pullRequestRules)
      : {};
  return suites
    .filter(({ name }) => {
      if (event === "pull_request") {
        if (Object.hasOwn(pullRequestOverrides, name)) {
          return pullRequestOverrides[name];
        }
        if (Object.hasOwn(commentOverrides, name)) {
          return commentOverrides[name];
        }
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
  const checkboxes = /^- \[([ xX])\] `([a-z0-9][a-z0-9-]*)`(.*)$/gm;
  for (const [, checked, name, rest] of body.matchAll(checkboxes)) {
    if (rest && !/^\s/.test(rest)) continue;
    if (/(?:^|\s)(?::lock:|🔒)(?:\s|$)/.test(rest)) continue;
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
    { lockedSuites, ruleCount, error },
  );
  fs.mkdirSync(path.dirname(reportPath), { recursive: true });
  fs.writeFileSync(reportPath, report);
}

function renderSuiteChecklist(
  suites,
  run,
  selectedSuites,
  { lockedSuites = [], ruleCount = 0, error = null } = {},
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
      : `${ruleCount} test selection ${ruleCount === 1 ? "rule was" : "rules were"} discovered in the pull request description.`;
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
      "Update the pull request description before editing this comment to change those suites.",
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
  inventoryPath,
  reportPath,
}) {
  const suites = validateInventory(
    JSON.parse(fs.readFileSync(inventoryPath, "utf8")),
  );
  const [commentOverrides, pullRequestSelection] = await Promise.all([
    readSuiteChoices({ github, context }),
    readPullRequestRules({ github, context }),
  ]);
  const rules = pullRequestSelection.error ? [] : pullRequestSelection.rules;
  const pullRequestOverrides =
    context.eventName === "pull_request"
      ? resolvePullRequestOverrides(suites, rules)
      : {};
  const choices = resolveSuiteChoices(
    suites,
    context.eventName,
    commentOverrides,
    rules,
  );
  writeSuiteReport({
    context,
    suites,
    choices,
    lockedSuites: Object.keys(pullRequestOverrides),
    ruleCount: rules.length,
    error: pullRequestSelection.error,
    reportPath,
  });
  return choices;
}

module.exports = {
  matchSuitePattern,
  parsePullRequestRules,
  resolvePullRequestOverrides,
  resolveSuiteChoices,
  validateInventory,
  parseSuiteChoices,
  renderSuiteChecklist,
  readSuiteChoices,
  readPullRequestRules,
  writeSuiteReport,
  preparePythonTestSuites,
};
