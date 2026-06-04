-- This query is executed by your BI tool (Power BI)
-- against Azure Synapse Serverless SQL Pools to generate a real-time dashboard from your ADLS Data Lake.

SELECT
    symbol,
    window.start AS time_window,
    ROUND(avg_price, 2) AS average_trade_price,
    total_volume
FROM
    gold_trade_aggregates
WHERE
    window.start >= DATEADD(hour, -1, GETDATE()) -- Get last hour of data
ORDER BY
    time_window DESC, total_volume DESC;
