import type { Metadata } from "next";

import { formatDate } from "../../lib/cards.ts";
import { loadModel } from "../../lib/data.ts";

export const metadata: Metadata = { title: "Model" };
// The data files are read at request time, so a new export shows without a rebuild.
export const dynamic = "force-dynamic";

const CANNOT_SEE: [string, string][] = [
  ["Injuries", "Before or during camp"],
  ["Weight cuts", "Bad ones aren\u2019t in the data"],
  ["Short notice", "Late replacements"],
  ["Camp changes", "A new gym or coach"],
  ["Other leagues", "Fights outside the UFC"],
  ["Betting odds", "Only used to find value bets"],
];

const AFTER_EVENT: [string, string][] = [
  ["Results come in", "Winners, methods and fight stats are added."],
  ["Picks get scored", "Every saved pick is marked right or wrong."],
  ["A challenger trains", "A new model learns from all fights so far."],
  ["The better one stays", "The challenger must do at least as well."],
];

const count = (n: number) => n.toLocaleString("en-US");
const percent = (x: number | null | undefined) => (x == null ? "unknown" : `${(x * 100).toFixed(1)}%`);

const Facts = ({ title, rows }: { title: string; rows: [string, string][] }) => (
  <section className="panel stack">
    <h2>{title}</h2>
    <dl>
      {rows.map(([term, detail]) => (
        <div className="pair" key={term}><dt>{term}</dt><dd>{detail}</dd></div>
      ))}
    </dl>
  </section>
);

export default async function Page() {
  const model = await loadModel();
  const { evaluation } = model;
  const uses = (name: string) => model.features.some((f) => f.includes(name));
  const walkForward = evaluation.method === "walk_forward";
  const holdout = model.candidates.find((c) => c.algorithm === model.algorithm)?.metrics.accuracy;
  const since = `Since ${formatDate(model.test_from, "month")}`;
  const recent: [string, string] = [since, `${percent(holdout)} right on ${count(model.test_fights)} fights`];

  const looksAt: [string, string][] = [
    ["Size", uses("weight_lb") ? "Height, reach and weight" : "Height and reach"],
    ["Age", "On the night of the fight"],
    ["Record", uses("elo") ? "Wins, losses, finishes and opponents" : "Wins, losses and finishes"],
    ["Striking", "Landed and taken, and accuracy"],
    ["Grappling", "Takedowns, submissions and control"],
    uses("layoff") ? ["Layoff", "Time since the last fight"] : ["Stance", "Orthodox, southpaw or switch"],
  ];
  const tested: [string, string][] = walkForward
    ? [
        [`Since ${evaluation.from.slice(0, 4)}`, `${percent(evaluation.accuracy)} right on ${count(evaluation.fights)} fights`],
        recent,
        ["Method", "Each year predicted from earlier fights only"],
        ["For comparison", "A coin flip gets 50%"],
      ]
    : [
        recent,
        ["Method", `Trained on ${count(model.train_fights)} earlier fights`],
        ["Runs high because", "Career stats include later fights"],
        ["For comparison", "A coin flip gets 50%"],
      ];

  return (
    <>
      <section className="hero">
        <div className="wrap">
          <div className="stack">
            <h1>Right about {Math.round((evaluation.accuracy ?? 0) * 100)} times in 100</h1>
            <p className="lede">
              {walkForward
                ? `Measured on ${count(evaluation.fights)} past fights, from ${evaluation.from.slice(0, 4)} to ${evaluation.to?.slice(0, 4)}. A coin flip would get 50.`
                : `Measured on ${count(evaluation.fights)} past fights. Expect less on future ones, because this test let the model see some later stats.`}
            </p>
          </div>
        </div>
      </section>
      <div className="wrap content">
        <div className="columns">
          <Facts title="What it looks at" rows={looksAt} />
          <Facts title="What it can’t see" rows={CANNOT_SEE} />
          <Facts title="After every event" rows={AFTER_EVENT} />
          <Facts title="How it was tested" rows={tested} />
        </div>
      </div>
    </>
  );
}
