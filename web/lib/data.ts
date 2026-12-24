// Reads the exported site data. Server only: these files must never be sent to
// the browser whole (see docs/hosting.md), so pages pass on just what they show.
import { readFile } from "node:fs/promises";
import path from "node:path";
import type { Card, FighterRef, Matchup, ModelStatus } from "./types.ts";

const DIR = process.env.SITE_DATA_DIR ?? path.join(process.cwd(), ".data");

async function read<T>(name: string): Promise<T> {
  return JSON.parse(await readFile(path.join(DIR, "v1", `${name}.json`), "utf8"));
}

export const loadCards = async () => (await read<{ cards: Card[] }>("cards")).cards;
export const loadUpdatedAt = async () => (await read<{ generated_at: string }>("manifest")).generated_at;
export const loadModel = () => read<ModelStatus>("model");
export const loadFighters = async () => (await read<{ fighters: FighterRef[] }>("fighters")).fighters;

/** The first prediction, sent with the page. Null means the browser asks for it instead. */
export async function loadMatchup(a: string, b: string): Promise<Matchup | null> {
  const vercel = process.env.VERCEL_PROJECT_PRODUCTION_URL;
  const base = process.env.MATCHUP_URL ?? (vercel && `https://${vercel}`);
  if (!base) return null;
  try {
    const response = await fetch(`${base}/api/matchup?${new URLSearchParams({ a, b })}`, {
      cache: "no-store",
      signal: AbortSignal.timeout(1500), // never hold the page up for a cold start
    });
    return response.ok ? await response.json() : null;
  } catch {
    return null;
  }
}
