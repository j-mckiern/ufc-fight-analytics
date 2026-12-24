import type { Fight, Side } from "../lib/fights.ts";
import { TaleOfTheTape } from "./tale-of-the-tape.tsx";

function TheBet({ fight }: { fight: Fight }) {
  const { bet, hasOdds } = fight;
  if (!hasOdds) return <p>No odds saved for this fight.</p>;
  if (!bet) return <p>No bet. The odds look about right for both fighters.</p>;
  return (
    <>
      <p><span className={`tag corner-${bet.corner}`}>{bet.name} {bet.oddsText}</span> {bet.rating}</p>
      <p>
        We give {bet.name} {bet.chanceText}. The odds at {bet.book} suggest {bet.impliedText}. A $10 bet
        would win {bet.wins}.
      </p>
    </>
  );
}

function OddsRow({ side, color }: { side: Side; color: string }) {
  return (
    <tr>
      <th scope="row" className={color}>{side.short}</th>
      <td>{side.chance}</td>
      <td>{side.fair}</td>
      <td>{side.odds ?? "\u2013"}</td>
    </tr>
  );
}

export function FightDetails({ fight }: { fight: Fight }) {
  const { a, b, pick } = fight;
  return (
    <>
      <TaleOfTheTape a={a} b={b} tape={fight.tape} />
      <section className="tile">
        <header>
          <h3>Pick and odds</h3>
          {fight.hasOdds && <span className="muted small">Best price at any sportsbook</span>}
        </header>
        <div className="cells">
          <div>
            <h4>Our pick</h4>
            <p><span className={`tag corner-${pick.corner}`}>{pick.name} {pick.chanceText}</span> {pick.call}</p>
            <p><span className="red">{a.short}:</span> {a.leads}</p>
            <p><span className="blue">{b.short}:</span> {b.leads}</p>
          </div>
          <div>
            <h4>The odds</h4>
            <table className="numbers">
              <thead>
                <tr>
                  <th scope="col">Fighter</th>
                  <th scope="col">Chance</th>
                  <th scope="col">Fair odds</th>
                  <th scope="col">Actual odds</th>
                </tr>
              </thead>
              <tbody>
                <OddsRow side={a} color="red" />
                <OddsRow side={b} color="blue" />
              </tbody>
            </table>
          </div>
          <div>
            <h4>The bet</h4>
            <TheBet fight={fight} />
          </div>
        </div>
      </section>
    </>
  );
}
