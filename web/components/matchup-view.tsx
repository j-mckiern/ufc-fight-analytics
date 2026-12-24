"use client";

import { useEffect, useState } from "react";
import { chances, formRows, tapeRows, type Corner } from "../lib/fights.ts";
import { shortNames, splitName } from "../lib/names.ts";
import type { Matchup } from "../lib/types.ts";
import { FighterPicker, type Choice } from "./fighter-picker.tsx";
import { Headline } from "./headline.tsx";
import { TaleOfTheTape } from "./tale-of-the-tape.tsx";

type Pair = { a: Choice; b: Choice };

function Verdict({ matchup }: { matchup: Matchup }) {
  const { fighter_a: a, fighter_b: b, prob_a } = matchup;
  const [shortA, shortB] = shortNames(a.name, b.name);
  const chance = Math.max(...chances(prob_a));
  const apart = Math.abs((a.weight_lb ?? 0) - (b.weight_lb ?? 0));
  const bothWeighed = a.weight_lb !== null && b.weight_lb !== null;
  return (
    <p className="lede">
      <strong>{prob_a > 0.5 ? shortA : shortB} wins about {chance} times in 100.</strong>{" "}
      {bothWeighed && apart > 20
        ? `They compete ${apart} pounds apart, so treat this as a what-if.`
        : chance < 60 ? "Close to a coin flip." : chance > 80 ? "A strong favorite." : "A clear lean, not a lock."}
    </p>
  );
}

export function MatchupView({ initial, prediction }: { initial: Pair; prediction: Matchup | null }) {
  const [pair, setPair] = useState(initial);
  const [matchup, setMatchup] = useState(prediction);
  const [error, setError] = useState<string | null>(null);
  const query = new URLSearchParams({ a: pair.a.id, b: pair.b.id }).toString();

  const current =
    matchup?.fighter_a.id === pair.a.id && matchup.fighter_b.id === pair.b.id ? matchup : null;
  const loaded = current !== null;

  useEffect(() => {
    if (loaded) return;
    const request = new AbortController();
    (async () => {
      setError(null);
      try {
        const response = await fetch(`/api/matchup?${query}`, { signal: request.signal });
        const body = await response.json();
        if (response.ok) setMatchup(body);
        else setError(body.error);
      } catch {
        if (!request.signal.aborted) setError("The prediction didn\u2019t load. Try again in a moment.");
      }
    })();
    return () => request.abort();
  }, [query, loaded]);

  const choose = (corner: Corner) => (choice: Choice) => {
    const other = corner === "a" ? "b" : "a";
    // Picking the fighter already in the other corner swaps the two.
    const next = choice.id === pair[other].id
      ? { a: pair.b, b: pair.a }
      : { ...pair, [corner]: choice };
    setPair(next);
    window.history.replaceState(null, "", `?${new URLSearchParams({ a: next.a.id, b: next.b.id })}`);
  };

  const [chanceA, chanceB] = current ? chances(current.prob_a).map((c) => `${c}%`) : ["\u2013", "\u2013"];
  const shown = error ? null : matchup;

  return (
    <>
      <section className="hero">
        <div className="wrap">
          <h1 className="sr-only">Matchup</h1>
          <div className="corners">
            <FighterPicker corner="a" label="Red corner" value={pair.a} onPick={choose("a")} />
            <FighterPicker corner="b" label="Blue corner" value={pair.b} onPick={choose("b")} />
          </div>
          <div className="versus headline">
            <Headline
              a={{ ...splitName(pair.a.name), chance: chanceA }}
              b={{ ...splitName(pair.b.name), chance: chanceB }}
            />
          </div>
        </div>
      </section>
      <div className={`wrap content ${current || error ? "" : "busy"}`} aria-live="polite" aria-busy={!current && !error}>
        {error && <p className="panel" role="alert">{error}</p>}
        {shown && (
          <>
            <Verdict matchup={shown} />
            <h2 className="sr-only">Compare the fighters</h2>
            <TaleOfTheTape
              a={{ full: shown.fighter_a.name, form: formRows(shown.fighter_a) }}
              b={{ full: shown.fighter_b.name, form: formRows(shown.fighter_b) }}
              tape={tapeRows(shown.fighter_a, shown.fighter_b, true)}
            />
          </>
        )}
      </div>
    </>
  );
}
