import type { ReactNode } from "react";

type Corner = { first: string; last: string; chance: string };

const Name = ({ corner }: { corner: Corner }) => (
  <span className="display">
    <span className="first">{corner.first}</span>
    <span className="last">{corner.last}</span>
    <span className="chance">{corner.chance}</span>
  </span>
);

/** Both fighters' names in large type, with something between them. */
export const Headline = ({ a, b, children }: { a: Corner; b: Corner; children?: ReactNode }) => (
  <>
    <Name corner={a} />
    <span className="cue">{children}</span>
    <Name corner={b} />
  </>
);
