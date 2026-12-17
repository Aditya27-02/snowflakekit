import type { APIRoute } from 'astro';
import { buildLlmsFull } from '../lib/ai-files.mjs';

export const GET: APIRoute = () =>
  new Response(buildLlmsFull(), { headers: { 'Content-Type': 'text/plain; charset=utf-8' } });
