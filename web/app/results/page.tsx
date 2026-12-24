import type { Metadata } from "next";
import { CardPicker } from "../../components/card-picker.tsx";
import { NoCards } from "../../components/no-cards.tsx";
import { PickTable } from "../../components/pick-table.tsx";
import { chooseCard } from "../../lib/cards.ts";
import { loadCards } from "../../lib/data.ts";
import { readCard } from "../../lib/fights.ts";

export const metadata: Metadata = { title: "Results" };

const BANDS = [
  ["80% or more", 80, 101],
  ["70 to 79%", 70, 80],
  ["60 to 69%", 60, 70],
  ["Under 60%", 0, 60],
] as const;

type Props = { searchParams: Promise<{ card?: string }> };

export default async function Page({ searchParams }: Props) {
  const saved = await loadCards();
  const cards = saved.filter((c) => c.bouts.some((b) => b.result));
  const asked = (await searchParams).card;
  const card = chooseCard(cards, asked, "9999");
  if (!card)
    return <NoCards title="No results yet">Saved picks show up here after the event.</NoCards>;

  const fights = readCard(card).fights.filter((f) => f.result);
  const scored = fights.filter((f) => f.result!.correct !== null);
  const right = scored.filter((f) => f.result!.correct);
  const misses = scored.filter((f) => !f.result!.correct);
  // The menu keeps the chosen card between pages, and that one may not have results.
  const waiting = saved.find((c) => c.id === asked && c.id !== card.id);
  const options = cards.map(({ id, name, date }) => ({ id, name, date }));

  return (
    <>
      <section className="hero">
        <div className="wrap">
          <CardPicker cards={options} selected={options.find((o) => o.id === card.id)!} />
          <div className="stack">
            <h1>{right.length} of {scored.length} picks right</h1>
            <p className="lede">
              {waiting
                ? `${waiting.name} has no results yet, so this is the latest card that does.`
                : "These picks were saved before the event."}
            </p>
          </div>
        </div>
      </section>
      <div className="wrap content">
        <PickTable key={card.id} fights={fights} />
        <div className="columns">
          <section className="panel stack">
            <h2>Were surer picks right more often?</h2>
            <div>
              {BANDS.map(([label, low, high]) => {
                const inBand = scored.filter((f) => {
                  const chance = parseInt(f.pick.chanceText, 10);
                  return chance >= low && chance < high;
                });
                const hits = inBand.filter((f) => f.result!.correct).length;
                return (
                  <div className="line" key={label}>
                    <span>{label}</span>
                    <strong>{inBand.length ? `${hits} of ${inBand.length} right` : "No picks"}</strong>
                  </div>
                );
              })}
            </div>
          </section>
          <section className="panel stack">
            <h2>The misses</h2>
            <div>
              {misses.length === 0 && <p>None. Every pick was right.</p>}
              {misses.map((f) => (
                <div className="line" key={f.id}>
                  <span>{f.result!.winner} beat {f.result!.loser}</span>
                  <span className="muted">given {f.result!.winnerChance}</span>
                </div>
              ))}
            </div>
          </section>
        </div>
      </div>
    </>
  );
}
