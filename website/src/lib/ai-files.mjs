// Builds the AI-facing files from the repo's docs/ folder at build time,
// so they never go stale. Used by the endpoints in src/pages/.
import fs from 'node:fs';
import path from 'node:path';

const SITE = 'https://iamsdt.github.io/snowflakekit';
const DOCS = path.resolve(process.cwd(), '../docs');

// Order here is the order in llms.txt and llms-full.txt.
const PAGES = [
  ['README', 'Overview', 'docs/'],
  ['snowflakekit-vs-snowflake-id', null, 'docs/snowflakekit-vs-snowflake-id/'],
  ['choosing-an-id', null, 'docs/choosing-an-id/'],
  ['layouts', null, 'docs/layouts/'],
  ['kubernetes', null, 'docs/kubernetes/'],
  ['encodings', null, 'docs/encodings/'],
  ['storing-ids', null, 'docs/storing-ids/'],
  ['querying-by-time', null, 'docs/querying-by-time/'],
  ['partitioning', null, 'docs/partitioning/'],
  ['worker-ids', null, 'docs/worker-ids/'],
  ['sharding', null, 'docs/sharding/'],
  ['clock-fork-fencing', null, 'docs/clock-fork-fencing/'],
  ['integrations', null, 'docs/integrations/'],
  ['dependency-injection', null, 'docs/dependency-injection/'],
  ['benchmarks', null, 'docs/benchmarks/'],
  ['migration', null, 'docs/migration/'],
];

function splitFrontMatter(text) {
  const m = text.match(/^---\n([\s\S]*?)\n---\n?/);
  if (!m) return { meta: {}, body: text };
  const meta = {};
  for (const line of m[1].split('\n')) {
    const i = line.indexOf(':');
    if (i < 0) continue;
    meta[line.slice(0, i).trim()] = line.slice(i + 1).trim().replace(/^"(.*)"$/, '$1');
  }
  return { meta, body: text.slice(m[0].length) };
}

function loadPages() {
  return PAGES.map(([file, label, route]) => {
    const raw = fs.readFileSync(path.join(DOCS, `${file}.md`), 'utf8');
    const { meta, body } = splitFrontMatter(raw);
    return { file, route, title: label ?? meta.title, description: meta.description ?? '', body };
  });
}

export function readAiFile(name) {
  return fs.readFileSync(path.join(DOCS, 'ai', name), 'utf8');
}

export function buildLlmsTxt() {
  const pages = loadPages();
  const line = (p) => `- [${p.title}](${SITE}/${p.route}): ${p.description}`;
  const byFile = Object.fromEntries(pages.map((p) => [p.file, p]));
  const section = (files) => files.map((f) => line(byFile[f])).join('\n');
  return `# snowflakekit

> Snowflake IDs for Python: sortable 64-bit integers that many processes generate without talking to each other. Thread-safe, async-ready and fork-safe, with configurable bit layouts, string encodings, worker-ID leasing with self-fencing (Redis, Postgres, MySQL, ZooKeeper, etcd) and integrations for pydantic, SQLAlchemy, Django, Tortoise and FastAPI. A modern alternative to the snowflake-id package. Python 3.11+, typed, Apache-2.0.

snowflakekit is on PyPI (\`pip install snowflakekit\`). The core has no dependencies; providers and integrations are optional extras. Decoding an ID needs the layout that made it, because an ID does not record its layout.

## Start here

${section(['README', 'choosing-an-id'])}

## Comparison and migration

${line(byFile['snowflakekit-vs-snowflake-id'])}

## Guides

${section(['layouts', 'encodings', 'storing-ids', 'querying-by-time', 'partitioning', 'worker-ids', 'sharding', 'clock-fork-fencing', 'integrations', 'dependency-injection'])}

## For AI agents

- [Prompt: use snowflakekit correctly](${SITE}/prompts.md): a self-contained prompt to paste into an AI coding agent
- [Agent skill](${SITE}/skills.md): a SKILL.md-style skill file (YAML frontmatter with name and description)
- [Full documentation as one file](${SITE}/llms-full.txt): all guides concatenated as plain markdown

## Optional

${section(['benchmarks', 'migration'])}
- [Source code](https://github.com/Iamsdt/snowflakekit): GitHub repository
- [Changelog](https://github.com/Iamsdt/snowflakekit/blob/main/CHANGELOG.md)
- [PyPI](https://pypi.org/project/snowflakekit/)
`;
}

export function buildLlmsFull() {
  const pages = loadPages();
  // Relative sibling links become absolute site URLs so the file stands alone.
  const fix = (body) =>
    body
      .replace(/\]\(README\.md(#[^)]*)?\)/g, (_, h = '') => `](${SITE}/docs/${h})`)
      .replace(/\]\(([\w-]+)\.md(#[^)]*)?\)/g, (_, n, h = '') => `](${SITE}/docs/${n}/${h})`);
  const parts = [
    `# snowflakekit: full documentation\n\nThis file is generated from the project's docs. Index: ${SITE}/llms.txt . Source: https://github.com/Iamsdt/snowflakekit\n`,
  ];
  for (const p of pages) {
    parts.push(`\n---\n\nSource: ${SITE}/${p.route}\n\n${fix(p.body).trim()}\n`);
  }
  return parts.join('');
}
