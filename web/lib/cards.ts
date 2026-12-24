import type { Card } from "./types.ts";

/** The requested card, else the next one coming up, else the latest. Cards are newest first. */
export function chooseCard(cards: Card[], id: string | undefined, today: string): Card | undefined {
  return (
    cards.find((c) => c.id === id) ?? cards.findLast((c) => c.date >= today) ?? cards[0]
  );
}

export const today = () => new Date().toISOString().slice(0, 10);

const MONTHS = [
  "January", "February", "March", "April", "May", "June", "July",
  "August", "September", "October", "November", "December",
];

/** "11 July 2026". Not toLocaleDateString, which slows down page load on phones. */
export function formatDate(iso: string, style: "long" | "month" = "long"): string {
  const [year, month, day] = iso.split("-").map(Number);
  return `${style === "long" ? `${day} ` : ""}${MONTHS[month - 1]} ${year}`;
}
