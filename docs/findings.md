# Findings

Data: hourly snapshots of 8 EU connected realms and the region-wide commodity market,
2026-11-07 20:00 → 2026-12-11 (≈ 34 days); 98.6 % of the source-hours in the retained 30 days of raw data are
captured (the gaps are hours that neither the live collection nor the archive has). Numbers as of **2026-12-11**; refresh them on the final
dataset with `sql/findings.sql` (see the header of that file).

## 1. Most listings never sell (Q2)

| Outcome of a realm auction | Share |
|---|---|
| likely expired | 67.2 % |
| likely cancelled (cheaper listing stayed, or reposted at the same price) | 17.5 % |
| ambiguous (missed snapshot or unresolved MEDIUM) | 7.8 % |
| likely sold | 4.2 % |
| still open | 3.4 % |

Sell-through (sold ÷ (sold + expired)) is **4–8 %** on the large realms and 2.6 % on the smallest one.
Without the cancellation correction, sales would be overstated about five times: posting bots that cancel and
repost the same item every few hours look like sales (e.g. one seller on Zul'jin reposting a recipe at
1,499,859 gold produced ~20 apparent "sales" a day).

## 2. Market size per realm (Q2)

| Realm | Est. units sold / day | Est. turnover / day (million gold) | Sell-through |
|---|---|---|---|
| Silvermoon | 4,622 | 61.0 | 8.4 % |
| Draenor | 2,799 | 50.7 | 5.6 % |
| Blackmoore | 1,612 | 44.0 | 5.5 % |
| Kazzak | 1,975 | 42.4 | 4.4 % |
| Hyjal | 1,441 | 41.5 | 5.4 % |
| Tarren Mill | 1,791 | 33.8 | 5.7 % |
| Zul'jin | 697 | 14.3 | 4.8 % |
| Khadgar | 188 | 9.6 | 2.6 % |

Tarren Mill and Zul'jin saw a week-long flood of bot listings in early December (Tarren Mill grew from 51,000 to
238,000 listings), which disappeared at the weekly maintenance on 9 December (−83 % in one hour). GX check #1
stopped those hours; they were loaded after review with the `wow/row_count_baseline` override (see the runbook).

## 3. What gold is worth (Q4)

The WoW Token costs 20 EUR and sold for **494,112 gold** on 2026-12-11: 1,000 gold ≈ **0.041 EUR ≈ 14.9 HUF**.
Silvermoon's estimated daily auction turnover (61 M gold) is therefore worth about 0.91 M HUF.
Token prices exist only from the start of the live collection (2026-11-26); earlier days use the nearest
observed price.

## 4. When to buy and sell (Q3)

- **Hour of day (commodities):** asking prices are lowest at **22:00–01:00 UTC** (≈ −0.7 % against the
  surrounding 24 hours) and highest at **11:00–13:00 UTC** (≈ +0.8 %): buying late in the evening and
  selling around midday captures ≈ 1.5 % before the 5 % auction cut.
- **Sales on the realm markets** peak at **15:00–20:00 UTC** (≈ 6,200–6,400 units per hour across the 8 realms)
  and are lowest at 03:00–04:00 UTC (≈ 1,500).
- **Weekly reset (Wednesday 04:00 UTC):** commodity prices are ≈ 3.2 % above their weekly median on reset day
  and fall steadily to ≈ 3.3 % below it six days later — sell right after the reset, buy before it.
  Based on four complete WoW weeks.

## 5. Cross-realm arbitrage (Q1)

On 2026-12-11, **1,000** item variants had a profitable route that passes all filters (net margin ≥ 100 gold
and ≥ 10 % after the 5 % cut, ≥ 0.5 estimated sales a day on the sell realm, ≥ 3 observed sales in 7 days,
≤ 7 days expected to sell). Median net margin 1,019 gold; the largest are rare cosmetic weapons and mounts,
e.g. *Teebu's Scorching Straight Sword*: buy on Tarren Mill at ≈ 100 k, sell on Khadgar at ≈ 1.10 M gold
(≈ 14,000 HUF net).

Caveat: most top routes sell on Khadgar, the low-population realm, at round prices (699,000 / 999,000 gold)
set by very few sellers; treat those with caution.

## Limitations

- Sales are inferred: cancellations without a visible repost still count as sales (upper bound).
- About five weeks of data; weekly patterns rest on four complete weeks.
- Token price history only from 2026-11-26.
