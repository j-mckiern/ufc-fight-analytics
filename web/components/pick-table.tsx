"use client";

import { useState } from "react";
import type { Fight } from "../lib/fights.ts";

const FILTERS = [
  ["All", () => true],
  ["Right", (correct: boolean | null) => correct === true],
  ["Wrong", (correct: boolean | null) => correct === false],
] as const;

const verdict = (correct: boolean | null) =>
  correct === null ? <span className="muted">Not counted</span>
  : correct ? <strong>Right</strong>
  : <span className="muted">Wrong</span>;

export function PickTable({ fights }: { fights: Fight[] }) {
  const [filter, setFilter] = useState<(typeof FILTERS)[number]>(FILTERS[0]);
  const shown = fights.filter((f) => filter[1](f.result?.correct ?? null));
  return (
    <section className="panel stack">
      <div className="split">
        <h2>Picks</h2>
        <div className="tabs" role="group" aria-label="Show">
          {FILTERS.map((f) => (
            <button key={f[0]} aria-pressed={f[0] === filter[0]} onClick={() => setFilter(f)}>{f[0]}</button>
          ))}
        </div>
      </div>
      <div className="scroll">
        <table className="picks">
          <thead>
            <tr>
              <th scope="col">Fight</th>
              <th scope="col">Model picked</th>
              <th scope="col" className="extra">Confidence</th>
              <th scope="col">Winner</th>
              <th scope="col" className="extra">How</th>
              <th scope="col">Pick was</th>
            </tr>
          </thead>
          <tbody>
            {shown.map((f) => (
              <tr key={f.id}>
                <th scope="row">{f.a.short} vs. {f.b.short}</th>
                <td><span className={f.pick.corner === "a" ? "red" : "blue"}>{f.pick.name}</span></td>
                <td className="extra">{f.pick.chanceText}</td>
                <td>{f.result?.winner ?? "No winner"}</td>
                <td className="muted extra">{f.result?.how}</td>
                <td>{verdict(f.result?.correct ?? null)}</td>
              </tr>
            ))}
          </tbody>
        </table>
        {shown.length === 0 && <p>No picks like this on the card.</p>}
      </div>
    </section>
  );
}
