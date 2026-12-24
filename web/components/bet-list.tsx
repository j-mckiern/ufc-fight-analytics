"use client";

import { useState } from "react";
import { shownEdge, type Bet } from "../lib/fights.ts";

const [LOOSEST, STRICTEST] = [2, 20];
// Kept while the page is open, so changing cards does not reset the slider.
let lastEdge = LOOSEST;

const FILTERS: { label: string; help: string; keep: (bet: Bet) => boolean }[] = [
  { label: "All bets", help: "Best value first.", keep: () => true },
  {
    label: "Likely winners",
    help: "Fighters we give at least a 60% chance. They win more often but pay less.",
    keep: (b) => b.chance >= 0.6,
  },
  {
    label: "Underdogs",
    help: "Fighters the odds expect to lose. They win less often but pay more.",
    keep: (b) => b.odds > 0,
  },
];

const Stat = ({ label, value }: { label: string; value: string }) => (
  <div className="stat">
    <span className="muted small">{label}</span>
    <strong className="display">{value}</strong>
  </div>
);

export function BetList({ bets }: { bets: Bet[] }) {
  const [filter, setFilter] = useState(FILTERS[0]);
  const [edge, setEdge] = useState(lastEdge);
  // The loosest setting shows every bet, including those that round to less.
  const shown = bets.filter((b) => filter.keep(b) && (edge === LOOSEST || shownEdge(b) >= edge));
  const setting = edge === LOOSEST ? "Any edge" : `${edge}+ points`;
  return (
    <section className="stack" style={{ "--gap": "12px" } as React.CSSProperties}>
      <div className="strictness">
        <div>
          <label htmlFor="edge">How far off should the odds be?</label>
          <output htmlFor="edge" className="display">{setting}</output>
        </div>
        <input
          id="edge" type="range" min={LOOSEST} max={STRICTEST} value={edge} aria-valuetext={setting}
          style={{ "--at": (edge - LOOSEST) / (STRICTEST - LOOSEST) } as React.CSSProperties}
          onChange={(e) => setEdge((lastEdge = Number(e.target.value)))}
        />
        <div className="muted small"><span>More bets</span><span>Only the biggest gaps</span></div>
      </div>
      <div className="chips" role="group" aria-label="Show">
        {FILTERS.map((f) => (
          <button key={f.label} aria-pressed={f === filter} onClick={() => setFilter(f)}>{f.label}</button>
        ))}
      </div>
      <p aria-live="polite">{filter.help} Showing {shown.length} of {bets.length}.</p>
      {shown.length === 0 && <p className="panel">No bets like this on the card. Move the slider left or try another filter.</p>}
      <ul className="stack" style={{ "--gap": "8px" } as React.CSSProperties}>
        {shown.map((b) => (
          <li key={`${b.name} ${b.over}`} className={`bet corner-${b.corner}`}>
            <div className="who">
              <strong className="display">{b.name}</strong>
              <span className="muted">to beat {b.over}, at {b.book}</span>
            </div>
            <Stat label="Our chance" value={b.chanceText} />
            <Stat label="Odds suggest" value={b.impliedText} />
            <Stat label="Odds" value={b.oddsText} />
            <Stat label="$10 bet wins" value={b.wins} />
            <Stat label="Rating" value={b.rating} />
          </li>
        ))}
      </ul>
    </section>
  );
}
