-- Headline findings for the documentation and the demo. Re-run on the final dataset:
--   docker compose exec -T postgres psql -U reporter -d wow_ah_bi -f - < sql/findings.sql

\echo '1. Coverage (hours captured live / archive / missing)'
SELECT sum(live_hours) AS live_hours, sum(archive_hours) AS archive_hours, sum(missing_hours) AS missing_hours,
       round(100.0 * (sum(live_hours) + sum(archive_hours)) / sum(expected_hours), 2) AS coverage_pct
FROM ops.ops_source_coverage_daily;

\echo '2. Auction outcomes (realm markets, whole period)'
SELECT outcome, count(*) AS auctions, round(100.0 * count(*) / sum(count(*)) OVER (), 1) AS pct
FROM marts.fact_auction_lifecycle GROUP BY 1 ORDER BY 2 DESC;

\echo '3. Estimated daily sales and sell-through per realm (complete days)'
SELECT r.realm_name,
       round(sum(s.est_units_sold) / count(DISTINCT s.sales_date)) AS units_per_day,
       round(sum(s.est_turnover_gold) / count(DISTINCT s.sales_date) / 1e6, 1) AS million_gold_per_day,
       round(100.0 * sum(s.est_units_sold) / nullif(sum(s.est_units_sold) + sum(s.units_expired), 0), 1)
           AS sell_through_pct
FROM marts.fact_item_daily_sales s JOIN marts.dim_realm r USING (realm_key)
WHERE s.sales_date > (SELECT min(sales_date) FROM marts.fact_item_daily_sales) AND s.sales_date < current_date
GROUP BY 1 ORDER BY 3 DESC;

\echo '4. Value of gold (latest day)'
SELECT calendar_date, round(token_price_gold) AS token_gold, token_price_eur,
       round(eur_per_1000_gold, 4) AS eur_per_1000_gold, round(huf_per_1000_gold, 2) AS huf_per_1000_gold
FROM analytics.fact_gold_value_daily ORDER BY calendar_date DESC LIMIT 1;

\echo '5. Intraday price pattern, commodities (relative to the centred 24 h mean)'
SELECT hour_key AS hour_utc, round(avg(relative_price_index)::numeric, 4) AS relative_price
FROM analytics.agg_market_timing WHERE realm_key IS NULL GROUP BY 1 ORDER BY 1;

\echo '5b. Realm sales by hour (UTC), all realms'
SELECT hour_key AS hour_utc, round(sum(avg_units_sold)) AS avg_units_sold
FROM analytics.agg_market_timing WHERE realm_key IS NOT NULL GROUP BY 1 ORDER BY 1;

\echo '6. Weekly reset effect, commodities (relative price by day after the Wednesday reset)'
SELECT days_since_reset, round(avg(relative_price_index)::numeric, 4) AS relative_price, max(weeks_observed) AS weeks
FROM analytics.agg_reset_effect GROUP BY 1 ORDER BY 1;

\echo '7. Arbitrage: opportunities passing the filters (latest day, cheapest buy realm only)'
SELECT count(*) AS opportunities, round(avg(net_margin_gold)) AS avg_margin_gold,
       round(percentile_cont(0.5) WITHIN GROUP (ORDER BY net_margin_gold)) AS median_margin_gold,
       round(sum(net_margin_huf)) AS total_margin_huf
FROM analytics.fact_arbitrage_opportunity
WHERE as_of_date = (SELECT max(as_of_date) FROM analytics.fact_arbitrage_opportunity)
  AND passes_filters AND is_best_buy_realm;

\echo '7b. Top 10 by score'
SELECT v.variant_label, b.realm_name AS buy_on, s.realm_name AS sell_on, round(a.buy_price_gold) AS buy,
       round(a.sell_price_gold) AS sell, round(a.net_margin_gold) AS margin, round(a.liquidity_units_per_day, 1)
           AS sold_per_day, round(a.net_margin_huf) AS margin_huf
FROM analytics.fact_arbitrage_opportunity a
JOIN marts.dim_item_variant v USING (item_variant_key)
JOIN marts.dim_realm b ON b.realm_key = a.buy_realm_key
JOIN marts.dim_realm s ON s.realm_key = a.sell_realm_key
WHERE a.as_of_date = (SELECT max(as_of_date) FROM analytics.fact_arbitrage_opportunity)
  AND a.passes_filters AND a.is_best_buy_realm
ORDER BY a.score DESC LIMIT 10;
