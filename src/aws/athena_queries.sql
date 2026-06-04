-- This query is executed by your BI tool (Amazon QuickSight / Tableau)
-- against Amazon Athena to generate a real-time dashboard from your S3 Data Lake.

SELECT
    symbol,
    window.start AS time_window,
    ROUND(avg_price, 2) AS average_trade_price,
    total_volume
FROM
    gold_trade_aggregates
WHERE
    window.start >= NOW() - INTERVAL '1' HOUR -- Get last hour of data
ORDER BY
    time_window DESC, total_volume DESC;
