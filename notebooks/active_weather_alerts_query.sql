-- active_weather_alerts_query.sql
--
-- Powers a Databricks SQL Alert ("weather_alerts_notification") that checks this
-- query every 5 minutes. If it returns any rows (row count > 0), an email
-- notification is sent. This replaces the original video architecture's
-- Microsoft Fabric Data Activator, which required a Fabric-enabled work/school
-- account that wasn't available on a personal Gmail account.
--
-- Alert configuration (set in the Databricks SQL Editor UI, not in code):
--   Condition:        Count(event_time) > 0
--   Schedule:         Every 5 minutes
--   Notify:           Email, once per trigger, until status returns to OK
--   Empty result set:  treated as status OK (not an error) - an empty/no-alert
--                      state is the expected normal condition for this query.

SELECT *
FROM dbw_weather_streaming.default.silver_weather
WHERE alerts_raw IS NOT NULL
  AND alerts_raw != '[]'
ORDER BY event_time DESC
LIMIT 5;
