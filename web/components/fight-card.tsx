"use client";

import { useState, type ReactNode } from "react";
import type { Corner, Fight, NoPick, Section } from "../lib/fights.ts";
import { FightDetails } from "./fight-details.tsx";
import { Headline } from "./headline.tsx";

/** The fade's dark point sits at the red corner's chance of winning. */
function barFade(probA: number): string {
  const dark = Math.min(90, Math.max(10, probA * 100));
  const red = (dark * 0.52).toFixed(1);
  const blue = (dark + (100 - dark) * 0.48).toFixed(1);
  return `linear-gradient(100deg, #c21f2b 0%, #58141c ${red}%, #0b0c10 ${dark.toFixed(1)}%, #132b69 ${blue}%, #1f52d6 100%)`;
}

/** A long word cannot wrap, so phones show it smaller. */
const nameClass = (name: string) =>
  name.split(/[\s-]/).some((word) => word.length > 10) ? "display name long" : "display name";

/** Unbreakable spaces, so a narrow screen only wraps between the two notes. */
function note({ pick, bet }: Fight, corner: Corner): string {
  const parts = [
    pick.corner === corner && "Model\u2019s\u00a0pick",
    bet?.corner === corner && `bet\u00a0at\u00a0${bet.oddsText.replace("\u2212", "\u2060\u2212\u2060")}`,
  ].filter(Boolean);
  return parts.join(", ").replace(/^bet/, "Bet");
}

const Cue = ({ fight, open }: { fight: Fight; open: boolean }) => (
  <>
    <span>{fight.weightClass}</span>
    <span className="arrow" aria-hidden="true" />
    <span className="sr-only">{open ? "Hide details" : "Show details"}</span>
  </>
);

function FightRow({ fight: f, open, toggle }: { fight: Fight; open: boolean; toggle: (id: string) => void }) {
  const side = (corner: Corner) => (
    <span className={f.pick.corner === corner ? "who picked" : "who"}>
      <span className={nameClass(f[corner].short)}>{f[corner].short}</span>
      <span className="note">{note(f, corner)}</span>
    </span>
  );
  return (
    <li>
      <button className="bar" style={{ background: barFade(f.probA) }} aria-expanded={open} onClick={() => toggle(f.id)}>
        {side("a")}
        <b className="display chance">{f.a.chance}</b>
        <span className="cue"><Cue fight={f} open={open} /></span>
        <b className="display chance">{f.b.chance}</b>
        {side("b")}
      </button>
      {open && <div className="bar-details"><FightDetails fight={f} /></div>}
    </li>
  );
}

const NoPickRow = ({ fight }: { fight: NoPick }) => (
  <li className="bar no-pick">
    <span className="who"><span className={nameClass(fight.a)}>{fight.a}</span></span>
    <span className="cue"><span>{fight.weightClass}</span><span>No pick, no UFC record</span></span>
    <span className="who"><span className={nameClass(fight.b)}>{fight.b}</span></span>
  </li>
);

type Props = { fights: Fight[]; sections: Section[]; picker: ReactNode };

export function FightCard({ fights: [main], sections, picker }: Props) {
  const [openId, setOpenId] = useState<string | null>(main.id);
  const toggle = (id: string) => setOpenId((now) => (now === id ? null : id));
  const mainOpen = openId === main.id;
  const split = sections[0].id !== "other";

  return (
    <>
      <section className="hero">
        <div className="wrap">
          <h1 className="sr-only">Fight card</h1>
          {picker}
          <button className="versus headline" aria-expanded={mainOpen} onClick={() => toggle(main.id)}>
            <Headline a={main.a} b={main.b}><Cue fight={main} open={mainOpen} /></Headline>
          </button>
        </div>
      </section>
      <div className="wrap content card-parts">
        {mainOpen && <section><h2 className="sr-only">Main event details</h2><FightDetails fight={main} /></section>}
        {sections.map(({ id, title, rows }) => {
          // The main event is already at the top of the page.
          const others = rows.filter((r) => r.id !== main.id);
          if (others.length === 0) return null;
          const more = id !== "other" && others.length < rows.length ? "more " : "";
          return (
            <section key={id} className={`part ${id}`} aria-label={title}>
              <header>
                <h2>{title}</h2>
                <span className="muted">{others.length} {more}{others.length === 1 ? "fight" : "fights"}</span>
              </header>
              <ul>
                {others.map((r) =>
                  "pick" in r
                    ? <FightRow key={r.id} fight={r} open={openId === r.id} toggle={toggle} />
                    : <NoPickRow key={r.id} fight={r} />,
                )}
              </ul>
            </section>
          );
        })}
        <p className="muted small">
          {split ? (
            <>
              Main card and prelims from <a href="https://en.wikipedia.org/wiki/List_of_UFC_events">Wikipedia</a>,{" "}
              <a href="https://creativecommons.org/licenses/by-sa/4.0/">CC BY-SA 4.0</a>
            </>
          ) : "The main card and prelims show up here once they\u2019re announced."}
        </p>
      </div>
    </>
  );
}
