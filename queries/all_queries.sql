-- ═══════════════════════════════════════════════════════════════════════════
-- Polymarket Insider Tracker - Standalone Queries
-- Para usar directo en: duckdb data/polymarket.db
-- SQL estándar, nada raro.
-- ═══════════════════════════════════════════════════════════════════════════


-- ── Database Stats ──────────────────────────────────────────────────────────

SELECT 'order_filled' AS t, count(*) AS rows FROM order_filled
UNION ALL SELECT 'condition_resolution', count(*) FROM condition_resolution
UNION ALL SELECT 'payout_redemption', count(*) FROM payout_redemption
UNION ALL SELECT 'markets', count(*) FROM markets;


-- ── Top 50 traders by PnL ───────────────────────────────────────────────────

WITH
    spend AS (
        SELECT taker AS trader, sum(taker_amount_usdc) AS total_spent
        FROM order_filled GROUP BY taker
    ),
    redeemed AS (
        SELECT redeemer AS trader, sum(payout_usdc) AS total_redeemed
        FROM payout_redemption GROUP BY redeemer
    )
SELECT
    coalesce(s.trader, r.trader) AS trader,
    round(coalesce(r.total_redeemed, 0), 2) AS redeemed,
    round(coalesce(s.total_spent, 0), 2) AS spent,
    round(coalesce(r.total_redeemed, 0) - coalesce(s.total_spent, 0), 2) AS pnl,
    round((coalesce(r.total_redeemed, 0) - coalesce(s.total_spent, 0)) / s.total_spent * 100, 2) AS roi_pct
FROM spend s
FULL OUTER JOIN redeemed r ON s.trader = r.trader
WHERE coalesce(s.total_spent, 0) > 100
ORDER BY pnl DESC
LIMIT 50;


-- ── Suspicious timing: trades < 2h before resolution ────────────────────────

WITH late AS (
    SELECT
        of.maker AS trader,
        of.maker_amount_usdc AS amount,
        m.question,
        round((cr.block_timestamp - of.block_timestamp) / 60.0, 1) AS minutes_before
    FROM order_filled of
    JOIN markets m ON of.maker_asset_id = m.token_id
    JOIN condition_resolution cr ON m.condition_id = cr.condition_id
    WHERE of.block_timestamp BETWEEN cr.block_timestamp - 7200 AND cr.block_timestamp
        AND of.maker_amount_usdc > 100
)
SELECT
    trader,
    count(*) AS late_trades,
    round(sum(amount), 2) AS volume,
    round(avg(minutes_before), 1) AS avg_min_before,
    round(min(minutes_before), 1) AS min_min_before
FROM late
GROUP BY trader
HAVING late_trades >= 2
ORDER BY volume DESC
LIMIT 50;


-- ── Win rate (mínimo 10 mercados) ───────────────────────────────────────────

WITH
    resolved AS (
        SELECT condition_id,
            CASE WHEN payout_numerators LIKE '[1%' THEN 'YES' ELSE 'NO' END AS winner
        FROM condition_resolution
    ),
    positions AS (
        SELECT of.maker AS trader, m.condition_id, m.outcome_label,
            round(sum(of.maker_amount_usdc), 2) AS size
        FROM order_filled of
        JOIN markets m ON of.maker_asset_id = m.token_id
        WHERE m.condition_id != ''
        GROUP BY of.maker, m.condition_id, m.outcome_label
        HAVING size > 10
    ),
    results AS (
        SELECT p.trader, p.size,
            CASE WHEN p.outcome_label = r.winner THEN 1 ELSE 0 END AS won
        FROM positions p
        JOIN resolved r ON p.condition_id = r.condition_id
    )
SELECT
    trader,
    count(*) AS bets,
    sum(won) AS wins,
    round(sum(won) * 100.0 / count(*), 1) AS win_pct,
    round(sum(size), 2) AS total_wagered
FROM results
GROUP BY trader
HAVING bets >= 10
ORDER BY win_pct DESC, total_wagered DESC
LIMIT 50;


-- ── Copy candidates (activos en últimos 30 días + profitable) ───────────────

WITH
    recent AS (
        SELECT maker AS trader, count(*) AS trades_30d
        FROM order_filled
        WHERE block_timestamp > (SELECT max(block_timestamp) - 2592000 FROM order_filled)
        GROUP BY maker HAVING trades_30d >= 5
    ),
    pnl AS (
        WITH s AS (SELECT taker t, sum(taker_amount_usdc) v FROM order_filled GROUP BY t),
             r AS (SELECT redeemer t, sum(payout_usdc) v FROM payout_redemption GROUP BY t)
        SELECT coalesce(s.t, r.t) AS trader,
            coalesce(r.v, 0) - coalesce(s.v, 0) AS pnl,
            coalesce(s.v, 0) AS spent
        FROM s FULL OUTER JOIN r ON s.t = r.t
    )
SELECT
    p.trader,
    round(p.pnl, 2) AS pnl_usdc,
    round(p.pnl / p.spent * 100, 2) AS roi_pct,
    rc.trades_30d
FROM pnl p
JOIN recent rc ON p.trader = rc.trader
WHERE p.pnl > 0 AND p.spent > 200
ORDER BY p.pnl DESC
LIMIT 30;


-- ── Wallet deep dive (reemplazá la address) ────────────────────────────────

-- SET VARIABLE wallet = '0x...YOUR_WALLET...';
-- O simplemente buscá y reemplazá '0xWALLET' abajo

/*
SELECT
    m.question,
    m.outcome_label,
    round(sum(of.maker_amount_usdc), 2) AS volume,
    count(*) AS trades,
    m.outcome AS market_outcome
FROM order_filled of
LEFT JOIN markets m ON of.maker_asset_id = m.token_id
WHERE lower(of.maker) = lower('0xWALLET')
GROUP BY m.question, m.outcome_label, m.outcome
ORDER BY volume DESC
LIMIT 20;
*/
