import assert from "node:assert/strict";
import { test } from "node:test";
import { chooseCard, formatDate } from "./cards.ts";
import { chances, formRows, leads, readCard, tapeRows, shownEdge } from "./fights.ts";
import { shortNames, splitName } from "./names.ts";
import { bestOffer, fairOdds, impliedChance, profitOnTen } from "./odds.ts";
import { fighterNote, searchFighters } from "./search.ts";
import type { Bout, Fighter, Price } from "./types.ts";

const fighter = (id: string, name: string, extra: Partial<Fighter> = {}): Fighter => ({
  id, name, age: 30, height_in: 71, weight_lb: 155, reach_in: 72, slpm: 4, sapm: 4,
  td_avg: 1, td_def_dec: 0.6, recent_fights: [], ...extra,
});

const bout = (extra: Partial<Bout> = {}): Bout => ({
  id: "x", weight_class: "Women's Flyweight", status: "predicted", prob_a: 0.6, section: null, odds: [], result: null,
  fighter_a: fighter("a", "Ann Red"), fighter_b: fighter("b", "Bea Blue"), ...extra,
});

const price = (odds_a: number | null, odds_b: number | null, book = "Book"): Price => ({ book, odds_a, odds_b });
const read = (b: Bout) => readCard({ id: "c", name: "C", date: "2026-01-01", bouts: [b] });

test("odds math", () => {
  assert.equal(impliedChance(100), 0.5);
  assert.equal(impliedChance(-300), 0.75);
  assert.equal(profitOnTen(150), "$15.00");
  assert.equal(profitOnTen(-200), "$5.00");
  assert.equal(fairOdds(0.75), "\u2212300");
  assert.equal(fairOdds(0.25), "+300");
});

test("the best offer pays most, across favorites and underdogs", () => {
  const prices = [price(-120, 100, "One"), price(105, -125, "Two"), price(null, 110, "Three")];
  assert.deepEqual(bestOffer(prices, "a"), { book: "Two", odds: 105 });
  assert.deepEqual(bestOffer(prices, "b"), { book: "Three", odds: 110 });
  assert.equal(bestOffer([], "a"), null);
});

test("a bet needs an edge of at least two points", () => {
  assert.equal(read(bout({ odds: [price(-150, 130)] })).fights[0].bet, null); // implied 60%
  const { bet } = read(bout({ odds: [price(100, -120)] })).fights[0];
  assert.equal(bet?.name, "Red");
  assert.equal(bet?.rating, "Strong value");
  const underdog = read(bout({ odds: [price(-250, 180)] })).fights[0].bet; // 40% against 35.7%
  assert.equal(underdog?.corner, "b");
  assert.equal(underdog?.rating, "Good value");
});

test("a fight without odds has no bet and says so", () => {
  const [fight] = read(bout()).fights;
  assert.equal(fight.hasOdds, false);
  assert.equal(fight.bet, null);
  assert.equal(fight.a.odds, null);
});

test("percentages add up to 100 and never claim certainty", () => {
  assert.deepEqual(chances(0.8751), [88, 12]);
  assert.deepEqual(chances(0.999), [99, 1]);
  assert.deepEqual(chances(0.0001), [1, 99]);
});

test("results: a hit, a miss and a draw", () => {
  const result = (winner_id: string | null, correct: boolean | null, method = "S-DEC") =>
    read(bout({ result: { winner_id, correct, method } })).fights[0].result;
  assert.deepEqual(result("a", true), { winner: "Red", loser: "Blue", winnerChance: "60%", how: "Decision", correct: true });
  assert.equal(result("b", false)?.winnerChance, "40%");
  assert.equal(result(null, null)?.winner, null);
});

test("a fight without a pick is listed as skipped", () => {
  const { fights, skipped, sections } = read(bout({ prob_a: null, status: "no_prediction" }));
  assert.deepEqual(sections[0].rows, [{ id: "x", weightClass: "Women's flyweight", a: "Red", b: "Blue" }]);
  assert.equal(fights.length, 0);
  assert.deepEqual(skipped, ["Red vs. Blue"]);
});

test("the card splits into its parts, in order, with every fight in one of them", () => {
  const card = (...sections: Bout["section"][]) =>
    readCard({ id: "c", name: "C", date: "2026-01-01", bouts: sections.map((section, i) => bout({ id: `${i}`, section })) })
      .sections.map((s) => [s.title, s.rows.map((r) => r.id).join("")]);
  assert.deepEqual(card("main", "main", "prelims", "early_prelims"), [["Main card", "01"], ["Prelims", "2"], ["Early prelims", "3"]]);
  assert.deepEqual(card("main", "prelims", null), [["Main card", "0"], ["Prelims", "1"], ["Not placed yet", "2"]]);
  assert.deepEqual(card(null, null), [["Other fights", "01"]]);
});

test("names split into first and last", () => {
  assert.deepEqual(splitName("Benoit Saint Denis"), { first: "Benoit", last: "Saint Denis" });
  assert.deepEqual(splitName("Wang Cong"), { first: "", last: "Wang Cong" });
  assert.deepEqual(splitName("Kai Kara-France"), { first: "Kai", last: "Kara-France" });
  assert.deepEqual(splitName("Sumudaerji"), { first: "", last: "Sumudaerji" });
  assert.deepEqual(shortNames("Joe Silva", "Eva Silva"), ["Joe Silva", "Eva Silva"]);
});

test("missing stats show a dash and never count as a lead", () => {
  const unknown = fighter("u", "Un Known", { reach_in: null, slpm: null, age: null, td_def_dec: null });
  const known = fighter("k", "Kay Known", { height_in: 72 });
  const rows = tapeRows(unknown, known);
  assert.deepEqual(rows.find((r) => r.label === "Reach"), { label: "Reach", a: "\u2013", b: "72\u2033" });
  assert.equal(rows[0].b, "6\u2032\u00a00\u2033");
  assert.equal(leads(known, unknown), "No clear statistical lead");
  assert.equal(leads(fighter("l", "L", { reach_in: 75, age: 25 }), known), "Longer reach, younger");
});

test("recent fights read as plain words", () => {
  const past = { date: "2024-05-01", opponent_name: null, result: "NC", method: "Overturned" };
  assert.deepEqual(formRows(fighter("a", "A B", { recent_fights: [past] })), [
    { result: "No contest", opponent: "unknown opponent", how: "overturned, 2024" },
  ]);
});

test("the default card is the next one, then the latest", () => {
  const cards = ["2026-03-01", "2026-02-01", "2026-01-01"].map((date) => ({ id: date, name: date, date, bouts: [] }));
  assert.equal(chooseCard(cards, undefined, "2026-01-15")?.id, "2026-02-01");
  assert.equal(chooseCard(cards, undefined, "2027-01-01")?.id, "2026-03-01");
  assert.equal(chooseCard(cards, "2026-01-01", "2026-01-15")?.id, "2026-01-01");
  assert.equal(chooseCard(cards, "nope", "2026-01-15")?.id, "2026-02-01");
  assert.equal(chooseCard([], undefined, "2026-01-15"), undefined);
});

test("dates read day, month, year", () => {
  assert.equal(formatDate("2026-07-01"), "1 July 2026");
  assert.equal(formatDate("2025-04-13", "month"), "April 2025");
});

test("search ignores accents and case, and puts experience first", () => {
  const ref = (name: string, wins: number) => ({ id: name, name, wins, losses: 0, ties: 0, weight_lb: 155 });
  const all = [ref("Ji\u0159\u00ed Proch\u00e1zka", 30), ref("Bruno Silva", 10), ref("Anderson Silva", 34)];
  assert.deepEqual(searchFighters(all, "jiri pro").map((f) => f.id), [all[0].id]);
  assert.deepEqual(searchFighters(all, "SILVA").map((f) => f.name), ["Anderson Silva", "Bruno Silva"]);
  assert.deepEqual(searchFighters(all, "  "), []);
  assert.equal(fighterNote(all[1]), "10-0, 155 lb");
});

test("the slider uses the gap between the two percentages on screen", () => {
  assert.equal(shownEdge({ chanceText: "58%", impliedText: "55%" }), 3);
});
