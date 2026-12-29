-- Reverses migrations/0044_notifications.sql. Run as the schema owner, in
-- one transaction, then delete its row from the schema's schema_migrations.
-- Undelivered notifications are dropped with their table.
ALTER TABLE lakespace_engine.engine_tasks DROP COLUMN error_integration;
DROP TABLE lakespace_engine.engine_notifications;
DROP TABLE lakespace_engine.engine_notification_integrations;
