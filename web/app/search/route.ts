import { loadFighters } from "../../lib/data.ts";
import { fighterNote, searchFighters } from "../../lib/search.ts";

/** A few matching fighters. The full list stays on the server. */
export async function GET(request: Request) {
  const query = new URL(request.url).searchParams.get("q") ?? "";
  const matches = searchFighters(await loadFighters(), query.slice(0, 60));
  return Response.json(matches.map((f) => ({ id: f.id, name: f.name, note: fighterNote(f) })));
}
