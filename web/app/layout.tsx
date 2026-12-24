import type { Metadata } from "next";
import { Barlow, Barlow_Condensed } from "next/font/google";
import Link from "next/link";
import { Suspense, type ReactNode } from "react";
import { SiteNav } from "../components/site-nav.tsx";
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

export default function Layout({ children }: { children: ReactNode }) {
  return (
    <html lang="en" className={`${body.variable} ${display.variable}`}>
      <body>
        <header className="wrap site-header">
          <Link href="/" className="logo display">Fight Analytics</Link>
          <Suspense><SiteNav /></Suspense>
        </header>
        <main>{children}</main>
        <footer className="site-footer">
          <p className="wrap small muted">
            For information and entertainment only. Not betting advice. Predictions can be wrong.
            Not affiliated with the UFC. 21+ where required.
          </p>
        </footer>
      </body>
    </html>
  );
}
