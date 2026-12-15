-- Checks on the curated products and promotions tables after an ingest_reference run.
-- Usage: spark-sql --hivevar ns=lake.kloudkart_dev -f check_reference.sql
SET spark.sql.cli.print.header=true;

-- 1. Products: rows and distinct product_id (both 1,200).
SELECT count(*) AS products, count(DISTINCT product_id) AS distinct_product_ids
FROM ${ns}.products;

-- 2. Promotions by kind (72 flash sales + 2 Black Fridays = 74).
SELECT CASE WHEN promo_code LIKE 'BLACKFRI%' THEN 'black_friday'
            WHEN promo_name LIKE 'Flash sale:%' THEN 'flash_sale' ELSE 'other' END AS kind,
       count(*) AS promotions, count(DISTINCT promo_code) AS distinct_codes
FROM ${ns}.promotions GROUP BY 1 ORDER BY 1;

-- 3. Parsed times reproduce the original local text exactly (mismatches should be 0).
SELECT count(*) AS promotions,
       sum(CASE WHEN date_format(starts_at, 'yyyy-MM-dd HH:mm') <> starts_at_local
                  OR date_format(ends_at, 'yyyy-MM-dd HH:mm') <> ends_at_local THEN 1 ELSE 0 END)
         AS text_mismatches,
       min((unix_seconds(ends_at) - unix_seconds(starts_at)) / 3600) AS min_hours,
       max((unix_seconds(ends_at) - unix_seconds(starts_at)) / 3600) AS max_hours
FROM ${ns}.promotions;

-- 4. The two Black Fridays as stored.
SELECT promo_code, promo_name, category, discount_pct, starts_at, ends_at
FROM ${ns}.promotions WHERE promo_code LIKE 'BLACKFRI%' ORDER BY starts_at;

-- 5. Promotions whose hero product is not in the products table (should be 0).
SELECT count(*) AS hero_not_in_products
FROM ${ns}.promotions p LEFT ANTI JOIN ${ns}.products r ON p.hero_product_id = r.product_id
WHERE p.hero_product_id IS NOT NULL;

-- 6. Latest reconciliation rows for the reference sources.
SELECT source, month, raw_rows, rejected_rows, curated_rows, balanced, checked_at
FROM ${ns}.reconciliation
WHERE source IN ('products', 'promotions')
  AND run_id = (SELECT run_id FROM ${ns}.reconciliation WHERE source = 'promotions'
                ORDER BY checked_at DESC LIMIT 1)
ORDER BY source;

-- 7. Rejected reference rows (empty when there are none).
SELECT source, reason, count(*) AS rows FROM ${ns}.rejected_rows
WHERE source IN ('products', 'promotions') GROUP BY source, reason;
