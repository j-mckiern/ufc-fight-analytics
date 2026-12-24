// Runs on Vercel before the build. Brings in what the site needs from outside
// this folder: the exported data, from the private data repository, and the
// Python package that the matchup function imports. See docs/hosting.md.
import { execFileSync } from "node:child_process";
import { cp, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";

const REPO = "git@github.com:j-mckiern/ufc-fight-analytics-data.git";
// GitHub's own key, from https://api.github.com/meta, so the build cannot be
// pointed at an impostor.
const GITHUB = "github.com ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOMqqnkVzrm0SdG6UOoqKLsabgH5C9okWi0dh2l9GKJl\n";

const key = process.env.STATE_REPO_KEY?.trim();
if (!key) throw new Error("STATE_REPO_KEY is not set, so the private data cannot be read.");

const work = await mkdtemp(path.join(tmpdir(), "state-"));
try {
  const at = (name: string) => path.join(work, name);
  // SSH rejects a key file without a final line break, which pasting often drops.
  await writeFile(at("key"), key.replaceAll("\r", "") + "\n", { mode: 0o600 });
  await writeFile(at("known_hosts"), GITHUB);
  const ssh = `ssh -F none -i ${at("key")} -o IdentitiesOnly=yes -o BatchMode=yes ` +
    `-o StrictHostKeyChecking=yes -o UserKnownHostsFile=${at("known_hosts")}`;
  execFileSync("git", ["clone", "--quiet", "--depth=1", REPO, at("repo")], {
    stdio: "inherit", env: { ...process.env, GIT_SSH_COMMAND: ssh },
  });
  await rm(".data", { recursive: true, force: true });
  await cp(at("repo/site"), ".data", { recursive: true });
} finally {
  await rm(work, { recursive: true, force: true });
}

// The versions the current model was saved with.
await cp(".data/matchup/requirements.txt", "requirements.txt");
await rm("ufc", { recursive: true, force: true });
await cp("../src/ufc", "ufc", { recursive: true, filter: (path) => !path.includes("__pycache__") });

const { model_version, data_through } = JSON.parse(await readFile(".data/v1/manifest.json", "utf8"));
console.log(`Site data ready: model ${model_version}, fights through ${data_through}.`);
