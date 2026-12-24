import type { Metadata } from "next";
import { MatchupView } from "../../components/matchup-view.tsx";
import { chooseCard, today } from "../../lib/cards.ts";
import { loadCards, loadFighters, loadMatchup } from "../../lib/data.ts";

export const metadata: Metadata = { title: "Matchup" };

type Props = { searchParams: Promise<{ a?: string; b?: string }> };

export default async function Page({ searchParams }: Props) {
  const [query, fighters, cards] = await Promise.all([searchParams, loadFighters(), loadCards()]);
  const known = (id?: string) => fighters.find((f) => f.id === id);
  let [a, b] = [known(query.a), known(query.b)];
  if (!a || !b || a === b) {
    // Start from the main event of the card people are most likely here for.
    const main = chooseCard(cards, undefined, today())?.bouts.find((x) => x.prob_a !== null);
    a = known(main?.fighter_a.id) ?? fighters[0];
    b = known(main?.fighter_b.id) ?? fighters[1];
  }
  return (
    <MatchupView
      initial={{ a: { id: a.id, name: a.name }, b: { id: b.id, name: b.name } }}
      prediction={await loadMatchup(a.id, b.id)}
    />
  );
}
