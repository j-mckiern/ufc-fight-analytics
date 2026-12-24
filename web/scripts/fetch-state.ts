// Runs on Vercel before the build. Brings in what the site needs from outside
// this folder: the exported data, from the private data repository, and the
// Python package that the matchup function imports. See docs/hosting.md.
import { execFileSync } from "node:child_process";
import { cp, mkdir, readFile, rm, writeFile } from "node:fs/promises";

const repo = process.env.STATE_REPO ?? "j-mckiern/ufc-fight-analytics-data";
const token = process.env.STATE_REPO_TOKEN;
if (!token) throw new Error("STATE_REPO_TOKEN is not set, so the private data cannot be read.");

const response = await fetch(`https://api.github.com/repos/${repo}/tarball/main`, {
  headers: { Authorization: `Bearer ${token}`, "User-Agent": "ufc-fight-analytics-build" },
});
if (!response.ok) {
  throw new Error(
    `GitHub answered ${response.status} for ${repo}. ` +
    "Check that STATE_REPO_TOKEN has not expired and can read that repository.");
}

await rm(".data", { recursive: true, force: true });
await mkdir(".data");
await writeFile(".data/state.tar.gz", Buffer.from(await response.arrayBuffer()));
// Paths start with a folder named after the commit, so drop that and "site".
execFileSync("tar", [
  "-xzf", ".data/state.tar.gz", "-C", ".data", "--strip-components=2", "--wildcards", "*/site/*",
]);
await rm(".data/state.tar.gz");

// The versions the current model was saved with.
await cp(".data/matchup/requirements.txt", "requirements.txt");
await rm("ufc", { recursive: true, force: true });
await cp("../src/ufc", "ufc", { recursive: true, filter: (path) => !path.includes("__pycache__") });

const { model_version, data_through } = JSON.parse(await readFile(".data/v1/manifest.json", "utf8"));
console.log(`Site data ready: model ${model_version}, fights through ${data_through}.`);
