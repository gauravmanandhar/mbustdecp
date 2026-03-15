-- ============================================================
-- Observability: Daily AML Pipeline Success Alert
-- Database: MBUST_GAURAV_025MDS06
-- Schema:   GOLD
-- Purpose:  After a successful pipeline run, send a daily
--           summary email via Snowflake SYSTEM$SEND_EMAIL.


-- Step 1: Create Email Notification Integration (run once)
CREATE OR REPLACE NOTIFICATION INTEGRATION aml_email_integration
    TYPE = EMAIL
    ENABLED = TRUE
    ALLOWED_RECIPIENTS = ('gaurav.manandhar@mbust.edu.np');  -- 🔴 update this

-- Step 2: Create the Daily Summary Alert
CREATE OR REPLACE ALERT MBUST_GAURAV_025MDS06.GOLD.DAILY_AML_REPORT
    WAREHOUSE = COMPUTE_WH
    SCHEDULE  = 'USING CRON 0 9 * * * UTC'  -- runs at 09:00 UTC daily
    IF (EXISTS (
        -- Only fire if today's data has been loaded
        SELECT 1
        FROM MBUST_GAURAV_025MDS06.GOLD.FACT_TRANSACTIONS
        WHERE created_at::DATE = CURRENT_DATE
    ))
    THEN
        CALL SYSTEM$SEND_EMAIL(
            'aml_email_integration',
            'gaurav.manandhar@mbust.edu.np',           -- 🔴 update this
            'Daily AML Pipeline Success ✅',
            CONCAT(
                'Pipeline run date: ', CURRENT_DATE::VARCHAR,
                ' | Total Transactions: ',
                (SELECT COUNT(*)::VARCHAR
                 FROM MBUST_GAURAV_025MDS06.GOLD.FACT_TRANSACTIONS
                 WHERE created_at::DATE = CURRENT_DATE),
                ' | Laundering Cases: ',
                (SELECT COUNT(*)::VARCHAR
                 FROM MBUST_GAURAV_025MDS06.GOLD.FACT_TRANSACTIONS
                 WHERE is_laundering = TRUE
                   AND created_at::DATE = CURRENT_DATE),
                ' | Cross-Currency Transactions: ',
                (SELECT COUNT(*)::VARCHAR
                 FROM MBUST_GAURAV_025MDS06.GOLD.FACT_TRANSACTIONS
                 WHERE is_currency_changed = TRUE
                   AND created_at::DATE = CURRENT_DATE)
            )
        );

-- ⚠️ IMPORTANT: Alerts are SUSPENDED after creation.
-- You MUST run this line to activate the alert:
ALTER ALERT MBUST_GAURAV_025MDS06.GOLD.DAILY_AML_REPORT RESUME;

-- To pause the alert:
-- ALTER ALERT MBUST_GAURAV_025MDS06.GOLD.DAILY_AML_REPORT SUSPEND;

-- To check alert status:
-- SHOW ALERTS IN SCHEMA MBUST_GAURAV_025MDS06.GOLD;
