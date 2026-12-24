// Turns exported bouts into the words and numbers the pages show.
import { MIN_EDGE, bestOffer, fairOdds, formatOdds, impliedChance, profitOnTen } from "./odds.ts";
import { shortNames, splitName } from "./names.ts";
import type { Bout, Card, Fighter, SectionId } from "./types.ts";

export type Corner = "a" | "b";
export type FormRow = { result: string; opponent: string; how: string };
export type TapeRow = { label: string; a: string; b: string };

export type Bet = {
  corner: Corner;
  name: string;
  over: string;
  book: string;
  odds: number;
  oddsText: string;
  chance: number;
  chanceText: string;
  impliedText: string;
  wins: string;
  edge: number;
  rating: string;
};

export type Side = {
  first: string;
  last: string;
  /** Surname, or the full name when both fighters share a surname. */
  short: string;
  full: string;
  chance: string;
  fair: string;
  odds: string | null;
  leads: string;
  form: FormRow[];
};

export type Fight = {
  id: string;
  weightClass: string;
  probA: number;
  a: Side;
  b: Side;
  tape: TapeRow[];
  pick: { corner: Corner; name: string; over: string; chance: number; chanceText: string; call: string };
  hasOdds: boolean;
  bet: Bet | null;
  result: { winner: string | null; loser: string | null; winnerChance: string; how: string; correct: boolean | null } | null;
};

/** A bout the model could not call, because a fighter has no UFC record. */
export type NoPick = { id: string; weightClass: string; a: string; b: string };
export type Section = { id: SectionId | "other"; title: string; rows: (Fight | NoPick)[] };

const SECTIONS: [SectionId, string][] = [["main", "Main card"], ["prelims", "Prelims"], ["early_prelims", "Early prelims"]];

const MISSING = "\u2013";
const RESULTS: Record<string, string> = { W: "Won", L: "Lost", D: "Drew", NC: "No contest" };

const show = (value: number | null, format: (v: number) => string) =>
  value === null ? MISSING : format(value);
const inches = (n: number) => `${Math.floor(n / 12)}\u2032\u00a0${Math.round(n % 12)}\u2033`;
const fixed = (n: number) => n.toFixed(2);

export function methodName(method: string | null): string {
  if (!method) return "unknown";
  if (method.endsWith("DEC")) return "decision";
  return { "KO/TKO": "knockout", SUB: "submission", DQ: "disqualification" }[method] ?? method.toLowerCase();
}

const capital = (s: string) => s.charAt(0).toUpperCase() + s.slice(1);

export const formRows = (fighter: Fighter): FormRow[] =>
  fighter.recent_fights.map((f) => ({
    result: RESULTS[f.result ?? ""] ?? "No result",
    opponent: f.opponent_name ?? "unknown opponent",
    how: `${methodName(f.method)}, ${f.date.slice(0, 4)}`,
  }));

export function tapeRows(a: Fighter, b: Fighter, withWeight = false): TapeRow[] {
  const row = (label: string, get: (f: Fighter) => number | null, format: (v: number) => string) => ({
    label,
    a: show(get(a), format),
    b: show(get(b), format),
  });
  return [
    row("Height", (f) => f.height_in, inches),
    ...(withWeight ? [row("Weight", (f) => f.weight_lb, (v) => `${v} lb`)] : []),
    row("Reach", (f) => f.reach_in, (v) => `${v}\u2033`),
    row("Age", (f) => f.age, String),
    row("Strikes landed / min", (f) => f.slpm, fixed),
    row("Strikes taken / min", (f) => f.sapm, fixed),
    row("Takedowns / 15 min", (f) => f.td_avg, fixed),
    row("Takedowns stopped", (f) => f.td_def_dec, (v) => `${Math.round(v * 100)}%`),
  ];
}

/** Up to three plain-language advantages one fighter has over the other. */
export function leads(mine: Fighter, theirs: Fighter): string {
  const by = (get: (f: Fighter) => number | null) => {
    const [x, y] = [get(mine), get(theirs)];
    return x === null || y === null ? 0 : x - y;
  };
  const found = [
    by((f) => f.reach_in) >= 2 && "longer reach",
    by((f) => f.age) <= -3 && "younger",
    by((f) => f.slpm) >= 0.5 && "lands more strikes",
    by((f) => f.sapm) <= -0.5 && "gets hit less",
    by((f) => f.td_avg) >= 0.5 && "more takedowns",
    by((f) => f.td_def_dec) >= 0.1 && "stops more takedowns",
  ].filter((x) => x !== false);
  return capital(found.slice(0, 3).join(", ") || "no clear statistical lead");
}

/** Whole percentages that add up to 100 and never claim certainty. */
export function chances(probA: number): [number, number] {
  const a = Math.min(99, Math.max(1, Math.round(probA * 100)));
  return [a, 100 - a];
}

const call = (chance: number) =>
  chance > 0.8 ? "Strong pick" : chance > 0.65 ? "Solid pick" : chance > 0.55 ? "Lean" : "Toss-up";
/** The gap a reader sees between "Our chance" and "Odds suggest", in points. */
export const shownEdge = (bet: Pick<Bet, "chanceText" | "impliedText">) =>
  parseInt(bet.chanceText, 10) - parseInt(bet.impliedText, 10);

const rating = (edge: number) =>
  edge >= 0.06 ? "Strong value" : edge >= 0.04 ? "Good value" : "Slight value";

const division = (bout: Bout) => (bout.weight_class ? capital(bout.weight_class.toLowerCase()) : "");

function toFight(bout: Bout, probA: number): Fight {
  const { fighter_a, fighter_b } = bout;
  const [shortA, shortB] = shortNames(fighter_a.name, fighter_b.name);
  const [pctA, pctB] = chances(probA);
  const offers = { a: bestOffer(bout.odds, "a"), b: bestOffer(bout.odds, "b") };
  const short = { a: shortA, b: shortB };
  const other = { a: "b", b: "a" } as const;
  const prob = { a: probA, b: 1 - probA };
  const pct = { a: pctA, b: pctB };

  const side = (corner: Corner, me: Fighter, them: Fighter): Side => {
    const offer = offers[corner];
    return {
      ...splitName(me.name),
      short: short[corner],
      full: me.name,
      chance: `${pct[corner]}%`,
      fair: fairOdds(prob[corner]),
      odds: offer && formatOdds(offer.odds),
      leads: leads(me, them),
      form: formRows(me),
    };
  };

  const bets = (["a", "b"] as const).flatMap((corner): Bet[] => {
    const offer = offers[corner];
    if (!offer) return [];
    const implied = impliedChance(offer.odds);
    const edge = prob[corner] - implied;
    if (edge < MIN_EDGE) return [];
    return [{
      corner,
      name: short[corner],
      over: short[other[corner]],
      book: offer.book,
      odds: offer.odds,
      oddsText: formatOdds(offer.odds),
      chance: prob[corner],
      chanceText: `${pct[corner]}%`,
      impliedText: `${Math.round(implied * 100)}%`,
      wins: profitOnTen(offer.odds),
      edge,
      rating: rating(edge),
    }];
  });
  bets.sort((x, y) => y.edge - x.edge);

  const picked: Corner = probA > 0.5 ? "a" : "b";
  const winner: Corner | null =
    bout.result?.winner_id === fighter_a.id ? "a" : bout.result?.winner_id === fighter_b.id ? "b" : null;

  return {
    id: bout.id,
    weightClass: division(bout),
    probA,
    a: side("a", fighter_a, fighter_b),
    b: side("b", fighter_b, fighter_a),
    tape: tapeRows(fighter_a, fighter_b),
    pick: {
      corner: picked,
      name: short[picked],
      over: short[other[picked]],
      chance: prob[picked],
      chanceText: `${pct[picked]}%`,
      call: call(prob[picked]),
    },
    hasOdds: offers.a !== null || offers.b !== null,
    bet: bets[0] ?? null,
    result: bout.result && {
      winner: winner && short[winner],
      loser: winner && short[other[winner]],
      winnerChance: winner ? `${pct[winner]}%` : "",
      how: capital(methodName(bout.result.method)),
      correct: bout.result.correct,
    },
  };
}

export function readCard(card: Card): { fights: Fight[]; skipped: string[]; sections: Section[] } {
  const fights: Fight[] = [];
  const skipped: string[] = [];
  const placed = card.bouts.map((bout) => {
    const { id, section, prob_a } = bout;
    if (prob_a !== null) {
      const fight = toFight(bout, prob_a);
      fights.push(fight);
      return { section, row: fight };
    }
    const [a, b] = shortNames(bout.fighter_a.name, bout.fighter_b.name);
    skipped.push(`${a} vs. ${b}`);
    return { section, row: { id, weightClass: division(bout), a, b } };
  });
  const within = (id: SectionId | null) => placed.filter((p) => p.section === id).map((p) => p.row);
  const named = SECTIONS.map(([id, title]): Section => ({ id, title, rows: within(id) })).filter((s) => s.rows.length);
  const rows = within(null);
  const other: Section[] = rows.length
    ? [{ id: "other", title: named.length ? "Not placed yet" : "Other fights", rows }]
    : [];
  return { fights, skipped, sections: [...named, ...other] };
}
