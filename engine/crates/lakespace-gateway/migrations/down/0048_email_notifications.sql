-- Reverses migrations/0048_email_notifications.sql. Run as the schema owner, in
-- one transaction, then delete its row from the schema's schema_migrations.
-- A downgrade cannot discard an email integration or its messages.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM lakespace_engine.engine_notification_integrations
               WHERE integration_type = 'EMAIL') THEN
        RAISE EXCEPTION 'email notification integrations require migration 0048';
    END IF;
END $$;
ALTER TABLE lakespace_engine.engine_notification_integrations
    DROP CONSTRAINT engine_notification_integrations_email_check,
    DROP COLUMN allowed_recipients,
    DROP COLUMN from_address,
    DROP CONSTRAINT engine_notification_integrations_integration_type_check,
    ADD CONSTRAINT engine_notification_integrations_integration_type_check
        CHECK (integration_type IN ('WEBHOOK'));
