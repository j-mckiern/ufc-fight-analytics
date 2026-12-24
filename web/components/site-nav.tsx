"use client";

import Link from "next/link";
import { usePathname, useSearchParams } from "next/navigation";

const PAGES = [
  ["/", "Fight card"],
  ["/value", "Value bets"],
  ["/matchup", "Matchup"],
  ["/results", "Results"],
  ["/model", "Model"],
] as const;

export function SiteNav() {
  const pathname = usePathname();
  const card = useSearchParams().get("card");
  return (
    <nav aria-label="Main" className="site-nav">
      {PAGES.map(([href, label]) => (
        <Link
          key={href}
          href={card ? { pathname: href, query: { card } } : href}
          aria-current={pathname === href ? "page" : undefined}
        >
          {label}
        </Link>
      ))}
    </nav>
  );
}
