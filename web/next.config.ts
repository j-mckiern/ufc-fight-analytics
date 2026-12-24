import type { NextConfig } from "next";

// Vercel runs api/matchup.py itself. Anywhere else, `just web` starts it on
// this address and Next passes the requests on.
const matchupUrl = process.env.MATCHUP_URL;

const config: NextConfig = {
  outputFileTracingIncludes: { "/**": ["./.data/v1/*.json"] },
  async rewrites() {
    return matchupUrl ? [{ source: "/api/matchup", destination: `${matchupUrl}/api/matchup` }] : [];
  },
};

export default config;
