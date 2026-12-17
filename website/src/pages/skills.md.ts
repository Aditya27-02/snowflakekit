import type { APIRoute } from 'astro';
import { readAiFile } from '../lib/ai-files.mjs';

export const GET: APIRoute = () =>
  new Response(readAiFile('skills.md'), { headers: { 'Content-Type': 'text/markdown; charset=utf-8' } });
