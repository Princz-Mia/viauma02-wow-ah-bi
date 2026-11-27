# Findings

Data: hourly snapshots of 8 EU connected realms and the region-wide commodity market,
2026-11-07 20:00 → 2026-11-27 (≈ 19.5 days), 99.4 % of source-hours captured (two hours missing in the
archive). Numbers as of **2026-11-27**; refresh them on the final dataset with
`sql/findings.sql` (see the header of that file).

## 1. Most listings never sell (Q2)

| Outcome of a realm auction | Share |
|---|---|
| likely expired | 71.0 % |
| likely cancelled (cheaper listing stayed, or reposted at the same price) | 19.2 % |
| likely sold | 4.0 % |
| still open | 4.5 % |
| ambiguous | 1.3 % |

Sell-through (sold ÷ (sold + expired)) is **4–8 %** on the large realms and 2.6 % on the smallest one.
Without the cancellation correction, sales would be overstated about five times: posting bots that cancel and
repost the same item every few hours look like sales (e.g. one seller on Zul'jin reposting a recipe at
1,499,859 gold produced ~20 apparent "sales" a day).

## 2. Market size per realm (Q2)

| Realm | Est. units sold / day | Est. turnover / day (million gold) | Sell-through |
|---|---|---|---|
| Silvermoon | 4,821 | 68.0 | 8.0 % |
| Draenor | 2,878 | 53.9 | 5.2 % |
| Tarren Mill | 2,095 | 46.1 | 4.7 % |
| Hyjal | 1,509 | 45.4 | 5.2 % |
| Blackmoore | 1,653 | 45.3 | 5.1 % |
| Kazzak | 2,029 | 44.5 | 4.0 % |
| Zul'jin | 846 | 20.5 | 4.1 % |
| Khadgar | 217 | 10.5 | 2.6 % |

## 3. What gold is worth (Q4)

The WoW Token costs 20 EUR and sold for **477,248 gold** on 2026-11-27: 1,000 gold ≈ **0.042 EUR ≈ 15.6 HUF**.
Silvermoon's estimated daily auction turnover (68 M gold) is therefore worth about 1.06 M HUF.
Token prices exist only from the start of the live collection (2026-11-26); earlier days use the nearest
observed price.

## 4. When to buy and sell (Q3)

- **Hour of day (commodities):** asking prices are lowest at **22:00–01:00 UTC** (≈ −0.7 % against the
  surrounding 24 hours) and highest at **11:00–15:00 UTC** (≈ +0.8 %): buying late in the evening and selling
  around midday captures ≈ 1.5 % before the 5 % auction cut.
- **Sales on the realm markets** peak at **13:00–21:00 UTC** (≈ 6,000–6,800 units per hour across the 8 realms)
  and are lowest at 03:00–04:00 UTC (≈ 1,500).
- **Weekly reset (Wednesday 04:00 UTC):** commodity prices are ≈ 2.8 % above their weekly median on reset day
  and fall steadily to ≈ 3 % below it six days later — sell right after the reset, buy before it.
  Based on only two complete WoW weeks.

## 5. Cross-realm arbitrage (Q1)

On 2026-11-26, **1,216** item variants had a profitable route that passes all filters (net margin ≥ 100 gold
and ≥ 10 % after the 5 % cut, ≥ 0.5 estimated sales a day on the sell realm, ≥ 3 observed sales in 7 days,
≤ 7 days expected to sell). Median net margin 1,190 gold; the largest are rare cosmetic weapons and mounts,
e.g. *Sliverblade*: buy on Draenor at ≈ 795 k, sell on Blackmoore at ≈ 2.02 M gold (≈ 17,600 HUF net).

Caveat: several top routes sell on Khadgar, the low-population realm, at round prices (699,000 /
999,000 gold) set by very few sellers; treat those with caution.

## Limitations

- Sales are inferred: cancellations without a visible repost still count as sales (upper bound).
- 19.5 days of data; weekly patterns rest on two complete weeks.
- Token price history only from 2026-11-26.
