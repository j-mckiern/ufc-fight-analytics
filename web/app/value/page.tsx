import type { Metadata } from "next";
import { BetList } from "../../components/bet-list.tsx";
import { CardPicker } from "../../components/card-picker.tsx";
import { NoCards } from "../../components/no-cards.tsx";
import { chooseCard, today } from "../../lib/cards.ts";
import { loadCards } from "../../lib/data.ts";
import { readCard, type Fight } from "../../lib/fights.ts";

export const metadata: Metadata = { title: "Value bets" };

const names = (fights: Fight[]) => fights.map((f) => `${f.a.short} vs. ${f.b.short}`).join(", ");

const Fact = ({ label, value, note }: { label: string; value: string; note: string }) => (
  <div>
    <span className="muted">{label}</span>
    <strong className="display">{value}</strong>
    <span>{note}</span>
  </div>
);

type Props = { searchParams: Promise<{ card?: string }> };

export default async function Page({ searchParams }: Props) {
  const cards = (await loadCards()).filter((c) => c.bouts.some((b) => b.prob_a !== null));
  const card = chooseCard(cards, (await searchParams).card, today());
  if (!card)
    return <NoCards title="No bets yet">Bets show up here once a card has picks and odds.</NoCards>;

  const { fights } = readCard(card);
  const bets = fights.flatMap((f) => f.bet ?? []).sort((x, y) => y.edge - x.edge);
  const priced = fights.filter((f) => f.hasOdds);
  const noBet = priced.filter((f) => !f.bet);
  const noOdds = fights.filter((f) => !f.hasOdds);
  const byChance = fights.toSorted((x, y) => y.pick.chance - x.pick.chance);
  const [surest, closest] = [byChance[0], byChance[byChance.length - 1]];
  const about = (f: Fight) => [`over ${f.pick.over}`, f.weightClass.toLowerCase()].filter(Boolean).join(", ");
  const past = card.date < today();
  const options = cards.map(({ id, name, date }) => ({ id, name, date }));

  return (
    <>
      <section className="hero">
        <div className="wrap">
          <CardPicker cards={options} selected={options.find((o) => o.id === card.id)!} />
          <div className="stack">
            <h1>
              {priced.length === 0
                ? "No odds for this card"
                : bets.length === 0
                  ? past ? "No bets on this card" : "No bets worth a look"
                  : `${bets.length} ${bets.length === 1 ? "bet" : "bets"} ${past ? "we liked" : "worth a look"}`}
            </h1>
            <p className="lede">
              {priced.length === 0
                ? past
                  ? "Odds have to be saved before the event, and none were saved for this one."
                  : "Bets show up here once odds are saved for this card."
                : past
                  ? "This event is over. These are the fighters we gave a better chance than the odds did."
                  : "A bet shows up here when we think a fighter is more likely to win than the odds suggest."}
            </p>
          </div>
        </div>
      </section>
      <div className="wrap content">
        <section aria-label="At a glance" className="facts">
          <Fact label="Surest pick" value={`${surest.pick.name}, ${surest.pick.chanceText}`} note={about(surest)} />
          <Fact label="Closest fight" value={`${closest.pick.name}, ${closest.pick.chanceText}`} note={about(closest)} />
          {bets[0] && (
            <Fact label="Best value" value={`${bets[0].name} at ${bets[0].oddsText}`} note={`${bets[0].rating} over ${bets[0].over}`} />
          )}
        </section>
        {bets.length > 0 && <BetList key={card.id} bets={bets} />}
        {noBet.length > 0 && (
          <section className="panel stack">
            <h2>Fights with no bet</h2>
            <p className="muted">The odds on these {past ? "were" : "are"} about right.</p>
            <p>{names(noBet)}</p>
          </section>
        )}
        {priced.length > 0 && noOdds.length > 0 && (
          <section className="panel stack">
            <h2>Fights with no odds</h2>
            <p>{names(noOdds)}</p>
          </section>
        )}
      </div>
    </>
  );
}
