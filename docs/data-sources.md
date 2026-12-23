# Data source comparison

Checked 2026-12-23 against each provider's own pages. No accounts were created, so nothing here has been tested with a live key.

## Recommendation

| Need | Source | Cost |
|---|---|---|
| Results, fight stats, fighter profiles, upcoming cards | UFCalendar Fight API, Hobby plan | $19/month |
| Moneylines from several US sportsbooks | The Odds API, free plan | $0 |

Start with free keys for both. Before paying, compare UFCalendar with fights already in `data/raw/`.

**Do not commit UFCalendar or The Odds API data to the public repository.** Both allow unlimited storage and showing data on a website, and both forbid offering it as a downloadable dataset or file.

## Results, stats and cards

| | UFCalendar | FighterAPI | SportsDataIO | Sportradar |
|---|---|---|---|---|
| UFC history | 1993 on | 2000 on | 1993 on | Not stated |
| Per-fighter fight totals we store | All, every plan | All, every plan | Listed in its coverage | Fields not confirmed |
| Profiles and career averages | Yes, same measures as ours | Yes, per 15 minutes | Not checked | Not confirmed |
| Upcoming cards with weight class | Yes | Yes | Not checked | Not confirmed |
| Price | Free 100 requests/month; $19 for 30,000 | Free 500 credits/month; $19 for 10,000 | Not found | Not found |
| Rate limit | 10/min free, 60/min Hobby | 60/min | Set per endpoint | Not found |
| Storage | Unlimited, kept after cancelling | Allowed; internal use only after closing | No clause found | Not found |
| Public website | Allowed, no credit needed | Allowed, no credit needed | Written consent to republish | Not found |
| Shares ids with ufcstats | No | No | Not checked | Not checked |

SportsDataIO's free trial is scrambled and its docs limit it to a football competition, so it cannot be evaluated for free.

### Requests needed from UFCalendar

One event costs about 39 requests: 1 card, about 13 fights, about 26 fighter profiles. (560 fights over 44 events in the last 12 months of our data.)

- Backlog: Wikipedia lists 9 events after 2026-10-03, about 350 requests.
- Ongoing: about 4 events a month, about 160 requests plus schedule checks.

The free plan's 100 does not cover either. Results and stats without profile refreshes would take about 55 a month and could fit, but career averages would go stale.

### Risks

- UFCalendar is a small independent company with no service guarantee and no licence from the UFC. It names ufcstats.com among its sources. We would be using its API as its terms allow, but its supply could be disrupted too.
- Its example profile has empty `str_def` and `sub_avg` values, which the model uses. Check how common this is with a free key.
- Its career averages are calculated by UFCalendar and may differ from ufcstats values.

## Odds

| | The Odds API | TheRundown | FighterAPI | UFCalendar | SportsGameOdds | odds-api.io |
|---|---|---|---|---|---|---|
| UFC moneylines | Yes | Yes | Yes | Yes | Yes | Yes |
| Separate US books | Yes, many | Free: DraftKings, FanDuel, BetMGM | Usually one book per fight since mid-2024 | No, one average line | Not checked | 2 books on cheapest plan |
| Price | Free 500 credits/month; $30 for 20,000 | Free; $69; $249 | From $0 | From $0 | UFC not on free; $99 | No new free accounts; from £49 |
| Storing snapshots | Allowed indefinitely | 24 hours maximum below the $599 plan | Allowed | Allowed | Delete within 30 days of leaving | Not addressed in what we read |
| Public website | Allowed | $249 plan and up, with credit | Allowed | Allowed | Allowed | Not addressed in what we read |

TheRundown's 24-hour limit rules it out, because scoring past picks needs saved odds. OddsPapi also covers UFC moneylines with a free key, but its price, limits and storage terms were not found.

The Odds API details:

- One request for US moneylines costs 1 credit. Every 2 hours is about 360 credits a month.
- The free plan's US books include DraftKings, FanDuel, BetMGM, BetRivers, BetOnline and Bovada. Caesars, Fanatics and Circa need a paid plan. Which of them price UFC fights is not stated.
- The feed covers all MMA with no promotion field, so UFC fights must be picked out by matching the upcoming card.
- Past odds, from June 2020, need a paid plan.

## Other routes

- **Ask ufcstats.com for permission.** Its `robots.txt` allows all paths, but the browser check is the stronger signal, so we should not fetch it without a yes.
- **Wikipedia's API** is open and lists upcoming and past cards, but has no fight stats. It is a possible free fallback for schedules.

## Matching fighters

None of the sources is known to share ufcstats ids. In `data/raw/fighters.csv`, only 534 of 2,750 fighters have a birth date, and the only exact duplicate name is Bruno Silva. Matching should therefore:

1. Use a saved id mapping when there is one.
2. Otherwise need a unique name match that birth date, height, reach or weight does not contradict.
3. Send anything ambiguous to a review list and never guess.

## Sources

- UFCalendar: [plans](https://www.ufcalendar.com/developers), [terms](https://www.ufcalendar.com/developers/terms), [spec](https://api.ufcalendar.com/openapi.json)
- The Odds API: [pricing](https://the-odds-api.com/), [MMA](https://the-odds-api.com/sports/mma-ufc-odds.html), [books](https://the-odds-api.com/sports-odds-data/bookmaker-apis.html), [terms](https://the-odds-api.com/terms-and-conditions.html)
- FighterAPI: [pricing](https://fighterapi.com/pricing), [odds coverage](https://fighterapi.com/data/ufc-odds), [terms](https://fighterapi.com/terms)
- TheRundown: [pricing](https://therundown.io/pricing/api), [terms](https://therundown.io/terms)
- SportsDataIO: [MMA coverage](https://sportsdata.io/ufc-mma-confirmed-coverage), [free trial](https://sportsdata.io/free-trial), [terms](https://sportsdata.io/terms-of-service)
- Sportradar: [MMA reference](https://developer.sportradar.com/mma/reference)
- SportsGameOdds: [pricing](https://sportsgameodds.com/pricing), [terms](https://sportsgameodds.com/terms)
- odds-api.io: [pricing](https://odds-api.io/pricing); OddsPapi: [MMA](https://oddspapi.io/sports/mma)
- Wikipedia: [2026 in UFC](https://en.wikipedia.org/wiki/2026_in_UFC)
