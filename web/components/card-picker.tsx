"use client";

import { usePathname, useRouter } from "next/navigation";
import { useTransition } from "react";
import { formatDate } from "../lib/cards.ts";

type Option = { id: string; name: string; date: string };

export function CardPicker({ cards, selected }: { cards: Option[]; selected: Option }) {
  const router = useRouter();
  const pathname = usePathname();
  const [busy, start] = useTransition();
  return (
    <div className="split" aria-busy={busy}>
      <label>
        <span className="sr-only">Choose a card</span>
        <select
          className="field"
          value={selected.id}
          onChange={(e) => {
            const query = new URLSearchParams({ card: e.target.value });
            start(() => router.push(`${pathname}?${query}`, { scroll: false }));
          }}
        >
          {cards.map((c) => <option key={c.id} value={c.id}>{c.name}</option>)}
        </select>
      </label>
      <span>{formatDate(selected.date)}</span>
    </div>
  );
}
