import assert from "node:assert/strict";
import { test } from "node:test";
import { chooseCard, upcomingMenu, yearMenu } from "./cards.ts";
import type { Card } from "./types.ts";

const cards: Card[] = [
  "2027-02-20", "2027-01-30", "2027-01-16", "2026-12-12", "2026-12-05", "2026-11-21", "2026-11-14", "2025-07-11",
].map((date) => ({ id: date, name: `Card ${date}`, date, bouts: [] }));
const TODAY = "2027-01-10";
const ids = (groups: { label: string; cards: { id: string }[] }[]) => groups.map((g) => [g.label, g.cards.map((c) => c.id)]);

test("the menu lists upcoming cards soonest first and only three past ones", () => {
  assert.deepEqual(ids(upcomingMenu(cards, cards[2], TODAY)), [
    ["Upcoming", ["2027-01-16", "2027-01-30", "2027-02-20"]],
    ["Recent", ["2026-12-12", "2026-12-05", "2026-11-21"]],
  ]);
  assert.equal(chooseCard(cards, undefined, TODAY)!.id, "2027-01-16");
});

test("an older card opened from a link stays in the menu", () => {
  const [, recent] = ids(upcomingMenu(cards, cards[7], TODAY));
  assert.deepEqual(recent[1], ["2026-12-12", "2026-12-05", "2026-11-21", "2025-07-11"]);
});

test("empty groups are left out", () => {
  assert.deepEqual(ids(upcomingMenu(cards.slice(7), cards[7], TODAY)), [["Recent", ["2025-07-11"]]]);
});

test("results are grouped by year, newest first", () => {
  assert.deepEqual(yearMenu(cards).map((g) => [g.label, g.cards.length]), [["2027", 3], ["2026", 4], ["2025", 1]]);
});
