"use client";

import { usePathname, useRouter } from "next/navigation";
import { useTransition } from "react";
import { formatDate, type MenuCard, type MenuGroup } from "../lib/cards.ts";

export function CardPicker({ groups, selected }: { groups: MenuGroup[]; selected: MenuCard }) {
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
          {groups.map((g) => (
            <optgroup key={g.label} label={g.label}>
              {g.cards.map((c) => <option key={c.id} value={c.id}>{c.name}</option>)}
            </optgroup>
          ))}
        </select>
      </label>
      <span>{formatDate(selected.date)}</span>
    </div>
  );
}
