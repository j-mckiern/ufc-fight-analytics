// Family names that ufcstats lists first, as in "Wang Cong". Splitting those
// after the first word would show the given name as the surname.
const FAMILY_NAME_FIRST = new Set([
  "Ding", "Feng", "Hu", "Li", "Liu", "Shi", "Song", "Wang", "Wu", "Xiao", "Yan", "Zhang", "Zhu",
]);

export function splitName(name: string): { first: string; last: string } {
  const [first, ...rest] = name.split(" ");
  if (rest.length === 0 || (rest.length === 1 && FAMILY_NAME_FIRST.has(first)))
    return { first: "", last: name };
  return { first, last: rest.join(" ") };
}

/** Surnames for a pair of fighters, or full names if they share one. */
export function shortNames(a: string, b: string): [string, string] {
  const [lastA, lastB] = [splitName(a).last, splitName(b).last];
  return lastA === lastB ? [a, b] : [lastA, lastB];
}
