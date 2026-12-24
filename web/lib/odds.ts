import type { Price } from "./types.ts";

/** A bet needs our chance to beat the odds by at least this much. */
export const MIN_EDGE = 0.02;

export const formatOdds = (odds: number) => (odds > 0 ? `+${odds}` : `\u2212${Math.abs(odds)}`);

export const impliedChance = (odds: number) => (odds > 0 ? 100 / (odds + 100) : -odds / (100 - odds));

export const fairOdds = (chance: number) =>
  formatOdds(
    chance > 0.5
      ? -Math.round((100 * chance) / (1 - chance))
      : Math.round((100 * (1 - chance)) / chance),
  );

/** Profit on a winning $10 bet. */
export const profitOnTen = (odds: number) => `$${(odds > 0 ? odds / 10 : 1000 / -odds).toFixed(2)}`;

export type Offer = { book: string; odds: number };

/** The best-paying price for one corner across every sportsbook. */
export function bestOffer(prices: Price[], corner: "a" | "b"): Offer | null {
  let best: Offer | null = null;
  for (const price of prices) {
    const odds = price[`odds_${corner}`];
    if (odds !== null && (!best || impliedChance(odds) < impliedChance(best.odds)))
      best = { book: price.book, odds };
  }
  return best;
}
