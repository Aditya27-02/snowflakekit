# snowflakekit docs site

Astro + Starlight site. Content is read in place from `../docs/*.md` (not copied).

- Install: `npm ci` (or `npm install`)
- Dev server: `npm run dev` (served under `/snowflakekit/`)
- Build: `npm run build` (output in `dist/`, includes link validation and Pagefind search)
- Preview: `npm run preview`
- Or from the repo root: `make docs-dev`, `make docs-build`
- Doc `.md` links are rewritten to site routes by `src/plugins/remark-docs-links.mjs`.
- Theme: `src/styles/theme.css`; landing page: `src/pages/index.astro` and `src/components/`.
- Sidebar order lives in `astro.config.mjs`; `docs/README.md` becomes `/docs/`.
