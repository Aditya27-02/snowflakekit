import { defineConfig } from 'astro/config';
import starlight from '@astrojs/starlight';
import starlightLinksValidator from 'starlight-links-validator';
import { remarkDocsLinks } from './src/plugins/remark-docs-links.mjs';

const site = 'https://iamsdt.github.io';
const base = '/snowflakekit';

export default defineConfig({
  site,
  base,
  markdown: { remarkPlugins: [[remarkDocsLinks, { base }]] },
  integrations: [
    starlight({
      title: 'snowflakekit',
      description:
        'Configurable Snowflake IDs for Python with worker-ID leases, self-fencing, clock and fork safety.',
      logo: { light: './src/assets/logo-light.svg', dark: './src/assets/logo-dark.svg', alt: 'snowflakekit' },
      expressiveCode: { themes: ['github-dark-dimmed', 'github-light'] },
      favicon: '/favicon.svg',
      head: [
        { tag: 'meta', attrs: { property: 'og:image', content: `${site}${base}/og.png` } },
        { tag: 'meta', attrs: { property: 'og:image:width', content: '1200' } },
        { tag: 'meta', attrs: { property: 'og:image:height', content: '630' } },
        { tag: 'meta', attrs: { property: 'og:image:alt', content: 'snowflakekit: Snowflake IDs for Python' } },
        { tag: 'meta', attrs: { name: 'twitter:image', content: `${site}${base}/og.png` } },
        { tag: 'meta', attrs: { name: 'twitter:card', content: 'summary_large_image' } },
        { tag: 'link', attrs: { rel: 'alternate', type: 'text/plain', href: `${base}/llms.txt`, title: 'llms.txt' } },
      ],
      social: [{ icon: 'github', label: 'GitHub', href: 'https://github.com/Iamsdt/snowflakekit' }],
      customCss: ['./src/styles/theme.css'],
      components: { Footer: './src/components/Footer.astro' },
      plugins: [starlightLinksValidator({ errorOnRelativeLinks: false })],
      sidebar: [
        {
          label: 'Getting started',
          items: [
            { label: 'Overview', link: '/docs/' },
            { label: 'Coming from snowflake-id?', link: '/docs/snowflakekit-vs-snowflake-id/' },
            { label: 'Choosing an ID', link: '/docs/choosing-an-id/' },
          ],
        },
        {
          label: 'Guides',
          items: [
            { label: 'Layouts and presets', link: '/docs/layouts/' },
            { label: 'Deploying on Kubernetes', link: '/docs/kubernetes/' },
            { label: 'Encodings', link: '/docs/encodings/' },
            { label: 'Storing IDs in databases', link: '/docs/storing-ids/' },
            { label: 'Querying by time', link: '/docs/querying-by-time/' },
            { label: 'Partitioning tables', link: '/docs/partitioning/' },
            { label: 'Worker IDs', link: '/docs/worker-ids/' },
            { label: 'Sharding by ID', link: '/docs/sharding/' },
            { label: 'Clock, fork and fencing', link: '/docs/clock-fork-fencing/' },
            { label: 'Integrations', link: '/docs/integrations/' },
            { label: 'Dependency injection', link: '/docs/dependency-injection/' },
          ],
        },
        {
          label: 'Project',
          items: [
            { label: 'Benchmarks', link: '/docs/benchmarks/' },
            { label: 'Migration', link: '/docs/migration/' },
            {
              label: 'Changelog',
              link: 'https://github.com/Iamsdt/snowflakekit/blob/main/CHANGELOG.md',
              attrs: { target: '_blank' },
            },
          ],
        },
      ],
    }),
  ],
});
