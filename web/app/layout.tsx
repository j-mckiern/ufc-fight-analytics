import type { Metadata } from "next";
import { Barlow, Barlow_Condensed } from "next/font/google";
import Link from "next/link";
import { Suspense, type ReactNode } from "react";
import { SiteNav } from "../components/site-nav.tsx";
import { freshness } from "../lib/cards.ts";
import { loadUpdatedAt } from "../lib/data.ts";
import "./globals.css";

const body = Barlow({ subsets: ["latin"], weight: ["400", "600", "700"], variable: "--font-body" });
const display = Barlow_Condensed({
  subsets: ["latin"],
  weight: ["500", "600", "700", "800"],
  variable: "--font-display",
});

export const metadata: Metadata = {
  title: { default: "Fight Analytics", template: "%s | Fight Analytics" },
  description: "UFC fight picks, value bets and matchups from a prediction model.",
};

export default async function Layout({ children }: { children: ReactNode }) {
  const updated = freshness(await loadUpdatedAt());
  return (
    <html lang="en" className={`${body.variable} ${display.variable}`}>
      <body>
        <header className="wrap site-header">
          <Link href="/" className="logo display">Fight Analytics</Link>
          <Suspense><SiteNav /></Suspense>
        </header>
        {updated.old && (
          <p className="old-data">
            <span className="wrap">Last updated {updated.date}. Picks and odds may be out of date.</span>
          </p>
        )}
        <main>{children}</main>
        <footer className="site-footer">
          <div className="wrap small muted">
            <p>
              For information and entertainment only. Not betting advice. Predictions can be wrong.
              Not affiliated with the UFC. 21+ where required.
            </p>
            <p>Updated {updated.date}</p>
          </div>
        </footer>
      </body>
    </html>
  );
}
