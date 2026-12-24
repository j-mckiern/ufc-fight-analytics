import type { FighterRef } from "./types.ts";

const words = (s: string) =>
  s.normalize("NFKD").replace(/\p{M}/gu, "").toLowerCase().split(/[^a-z0-9]+/).filter(Boolean);

/** Fighters whose name has a word starting with every word typed, most experienced first. */
export function searchFighters(fighters: FighterRef[], query: string, limit = 8): FighterRef[] {
  const wanted = words(query);
  if (wanted.length === 0) return [];
  const bouts = (f: FighterRef) => (f.wins ?? 0) + (f.losses ?? 0);
  return fighters
    .filter((f) => {
      const name = words(f.name);
      return wanted.every((w) => name.some((n) => n.startsWith(w)));
    })
    .sort((x, y) => bouts(y) - bouts(x))
    .slice(0, limit);
}

/** Record and weight, which tell fighters with the same name apart. */
export function fighterNote(f: FighterRef): string {
  const record = f.wins === null ? "" : `${f.wins}-${f.losses}${f.ties ? `-${f.ties}` : ""}`;
  return [record, f.weight_lb === null ? "" : `${f.weight_lb} lb`].filter(Boolean).join(", ");
}
