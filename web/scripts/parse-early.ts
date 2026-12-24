// Runs after `next build`. Asks Chrome to parse the framework's scripts on a
// background thread while they download. Otherwise it parses them function by
// function on the main thread, which was most of the startup delay on phones.
// Other browsers ignore the comment.
import { readFile, writeFile } from "node:fs/promises";

const HINT = "//# allFunctionsCalledOnLoad\n";
const { rootMainFiles } = JSON.parse(await readFile(".next/build-manifest.json", "utf8"));
if (!rootMainFiles?.length) throw new Error("Next's build manifest lists no main scripts.");

for (const name of rootMainFiles as string[]) {
  const file = `.next/${name}`;
  const code = await readFile(file, "utf8");
  if (!code.startsWith(HINT)) await writeFile(file, HINT + code);
}
