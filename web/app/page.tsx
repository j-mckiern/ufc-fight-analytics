import { CardPicker } from "../components/card-picker.tsx";
import { FightCard } from "../components/fight-card.tsx";
import { NoCards } from "../components/no-cards.tsx";
import { chooseCard, today } from "../lib/cards.ts";
import { loadCards } from "../lib/data.ts";
import { readCard } from "../lib/fights.ts";

type Props = { searchParams: Promise<{ card?: string }> };

export default async function Page({ searchParams }: Props) {
  // A card where every fight was skipped has nothing to show.
  const cards = (await loadCards()).filter((c) => c.bouts.some((b) => b.prob_a !== null));
  const card = chooseCard(cards, (await searchParams).card, today());
  if (!card)
    return <NoCards title="No fight card yet">The next card shows up here once its picks are saved.</NoCards>;
  const options = cards.map(({ id, name, date }) => ({ id, name, date }));
  return <FightCard key={card.id} {...readCard(card)} picker={<CardPicker cards={options} selected={options.find((o) => o.id === card.id)!} />} />;
}
