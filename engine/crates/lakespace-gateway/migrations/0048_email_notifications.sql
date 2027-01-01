-- Email notification integrations (grammar/ddl.md §5a, TYPE = EMAIL). An
-- email integration's sealed secret is its SMTP relay URL (with the relay's
-- user and password), sealed as a webhook URL is; `host` is the relay's
-- host. `from_address` is the sender and `allowed_recipients` the only
-- addresses its messages go to: a message names some of them in its
-- details (SYSTEM$SEND_EMAIL) or goes to all. Addresses are not secrets.
ALTER TABLE lakespace_engine.engine_notification_integrations
    DROP CONSTRAINT engine_notification_integrations_integration_type_check,
    ADD CONSTRAINT engine_notification_integrations_integration_type_check
        CHECK (integration_type IN ('WEBHOOK', 'EMAIL')),
    ADD COLUMN from_address text CHECK (from_address <> '' AND length(from_address) <= 254),
    ADD COLUMN allowed_recipients text[] NOT NULL DEFAULT '{}'
        CHECK (cardinality(allowed_recipients) <= 50),
    ADD CONSTRAINT engine_notification_integrations_email_check
        CHECK ((integration_type = 'EMAIL') = (from_address IS NOT NULL)
               AND (integration_type = 'EMAIL') = (cardinality(allowed_recipients) > 0));
