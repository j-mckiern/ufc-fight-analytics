// The parts of the export contract (src/ufc/site/schema/v1.json) the site reads.

export type PastFight = {
  date: string;
  opponent_name: string | null;
  result: string | null;
  method: string | null;
};

export type Fighter = {
  id: string;
  name: string;
  age: number | null;
  height_in: number | null;
  weight_lb: number | null;
  reach_in: number | null;
  slpm: number | null;
  sapm: number | null;
  td_avg: number | null;
  td_def_dec: number | null;
  recent_fights: PastFight[];
};

export type Price = { book: string; odds_a: number | null; odds_b: number | null };

export type SectionId = "main" | "prelims" | "early_prelims";

export type Bout = {
  id: string;
  weight_class: string | null;
  status: "predicted" | "no_prediction";
  fighter_a: Fighter;
  fighter_b: Fighter;
  prob_a: number | null;
  /** null until the promoter splits the card up. */
  section: SectionId | null;
  odds: Price[];
  result: { winner_id: string | null; method: string | null; correct: boolean | null } | null;
};

export type Card = { id: string; name: string; date: string; bouts: Bout[] };

export type ModelStatus = {
  algorithm: string;
  train_fights: number;
  test_fights: number;
  test_from: string;
  features: string[];
  candidates: { algorithm: string; metrics: Record<string, number | null> }[];
  evaluation: {
    method: "holdout" | "walk_forward";
    accuracy: number | null;
    fights: number;
    from: string;
    to: string | null;
  };
};

export type FighterRef = {
  id: string;
  name: string;
  wins: number | null;
  losses: number | null;
  ties: number | null;
  weight_lb: number | null;
};

export type Matchup = {
  weight_class: string | null;
  fighter_a: Fighter;
  fighter_b: Fighter;
  prob_a: number;
};
