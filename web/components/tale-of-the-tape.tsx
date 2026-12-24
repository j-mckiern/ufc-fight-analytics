import type { FormRow, TapeRow } from "../lib/fights.ts";

type Side = { full: string; form: FormRow[] };

function LastFive({ side, corner }: { side: Side; corner: "a" | "b" }) {
  return (
    <section className={`tile corner-${corner}`}>
      <header>
        <h3>{side.full}</h3>
        <span className="muted small">Last five fights</span>
      </header>
      <div className="tile-rows">
        {side.form.length === 0 && <p className="line muted">No UFC fights on record.</p>}
        {side.form.map((f, i) => (
          <div className="line" key={i}>
            <span><strong>{f.result}</strong> vs. {f.opponent}</span>
            <span className="muted">{f.how}</span>
          </div>
        ))}
      </div>
    </section>
  );
}

/** Red corner's last five fights, side by side, blue corner's last five fights. */
export function TaleOfTheTape({ a, b, tape }: { a: Side; b: Side; tape: TapeRow[] }) {
  return (
    <div className="tiles">
      <LastFive side={a} corner="a" />
      <section className="tile">
        <header><h3>Side by side</h3></header>
        <div className="tile-rows">
          {tape.map((row) => (
            <div className="line" key={row.label}>
              <strong>{row.a}</strong>
              <span className="muted">{row.label}</span>
              <strong>{row.b}</strong>
            </div>
          ))}
        </div>
      </section>
      <LastFive side={b} corner="b" />
    </div>
  );
}
