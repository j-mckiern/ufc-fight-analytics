import type { Card } from "./types.ts";

const RECENT_CARDS = 3;

/** The requested card, else the next one coming up, else the latest. Cards are newest first. */
export function chooseCard(cards: Card[], id: string | undefined, today: string): Card | undefined {
  return (
    cards.find((c) => c.id === id) ?? cards.findLast((c) => c.date >= today) ?? cards[0]
  );
}

export type MenuCard = Pick<Card, "id" | "name" | "date">;
export type MenuGroup = { label: string; cards: MenuCard[] };

const entry = ({ id, name, date }: Card): MenuCard => ({ id, name, date });
const named = (groups: MenuGroup[]) => groups.filter((g) => g.cards.length > 0);

/** Upcoming cards, soonest first, then only the latest few, so the menu stays short. */
export function upcomingMenu(cards: Card[], selected: Card, today: string): MenuGroup[] {
  const past = cards.filter((c) => c.date < today);
  // A link may ask for an older card. The menu has to be able to show it.
  const recent = past.filter((c, i) => i < RECENT_CARDS || c.id === selected.id);
  return named([
    { label: "Upcoming", cards: cards.filter((c) => c.date >= today).toReversed().map(entry) },
    { label: "Recent", cards: recent.map(entry) },
  ]);
}

/** Every card, newest first, grouped by year. */
export function yearMenu(cards: Card[]): MenuGroup[] {
  const years = [...new Set(cards.map((c) => c.date.slice(0, 4)))];
  return years.map((year) => ({
    label: year, cards: cards.filter((c) => c.date.startsWith(year)).map(entry),
  }));
}

export const today = () => new Date().toISOString().slice(0, 10);

const MONTHS = [
  "January", "February", "March", "April", "May", "June", "July",
  "August", "September", "October", "November", "December",
];

/** The update job runs twice a week, so data older than this means it has stopped. */
const MAX_AGE_DAYS = 8;

/** The day the data was last updated, in US Eastern time, and whether that is too long ago. */
export function freshness(updatedAt: string, now = new Date()): { date: string; old: boolean } {
  const updated = new Date(updatedAt);
  const day = new Intl.DateTimeFormat("en-CA", {
    timeZone: "America/New_York", year: "numeric", month: "2-digit", day: "2-digit",
  }).format(updated);
  return { date: formatDate(day), old: now.getTime() - updated.getTime() > MAX_AGE_DAYS * 86_400_000 };
}

/** "11 July 2026". Not toLocaleDateString, which slows down page load on phones. */
export function formatDate(iso: string, style: "long" | "month" = "long"): string {
  const [year, month, day] = iso.split("-").map(Number);
  return `${style === "long" ? `${day} ` : ""}${MONTHS[month - 1]} ${year}`;
}
