import { visit } from 'unist-util-visit';
import path from 'node:path';

const REPO = 'https://github.com/Iamsdt/snowflakekit/blob/main/';

// Rewrites relative links in docs/*.md. Files are treated as living in docs/.
//  - sibling `x.md[#h]`   -> `<base>/docs/x/[#h]` (README.md -> `<base>/docs/`)
//  - anything else relative that leaves docs/ (../README.md, ../CHANGELOG.md, ../examples/x.py)
//    -> GitHub blob URL
export function remarkDocsLinks({ base = '' } = {}) {
  const prefix = base.replace(/\/$/, '');
  return (tree) => {
    visit(tree, ['link', 'definition'], (node) => {
      const url = node.url;
      if (!url || /^([a-z][a-z0-9+.-]*:|#|\/\/|\/)/i.test(url)) return;
      const [pathPart, hash = ''] = url.split('#');
      if (!pathPart) return;
      const [file, query = ''] = pathPart.split('?');
      const resolved = path.posix.normalize(path.posix.join('docs', file));
      const frag = hash ? `#${hash}` : '';
      if (resolved.startsWith('docs/') && resolved.endsWith('.md') && !resolved.slice(5).includes('/')) {
        const name = resolved.slice(5, -3);
        node.url = name === 'README' ? `${prefix}/docs/${frag}` : `${prefix}/docs/${name}/${frag}`;
      } else if (!resolved.startsWith('..')) {
        node.url = REPO + resolved + frag;
      }
    });
  };
}
