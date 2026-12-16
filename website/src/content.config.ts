import { defineCollection } from 'astro:content';
import { glob } from 'astro/loaders';
import { docsSchema } from '@astrojs/starlight/schema';

// Content is read in place from the repo's docs/ folder (never copied).
// README.md is the docs index and becomes /docs/; the rest become /docs/<name>/.
export const collections = {
  docs: defineCollection({
    loader: glob({
      pattern: ['*.md'],
      base: '../docs',
      generateId: ({ entry }) =>
        entry === 'README.md' ? 'docs' : `docs/${entry.replace(/\.md$/, '')}`,
    }),
    schema: docsSchema(),
  }),
};
