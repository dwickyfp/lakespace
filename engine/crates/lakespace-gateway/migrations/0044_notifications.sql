-- Notification integrations and their outbox (grammar/ddl.md §5a).
--
-- An integration is an account-level destination LakeSpace posts messages
-- to: an HTTPS webhook (Slack, Microsoft Teams, Discord or any service that
-- takes a JSON POST). Its URL usually carries the service's token, so it is
-- kept sealed (AES-256-GCM, `nonce || ciphertext || tag`) under the
-- gateway's notification key, bound to the integration's ID; `key_id`
-- names that key (a digest, never the key), so a gateway with another key
-- reports the URL as unreadable instead of sending to garbage. `host` is
-- the URL's host, the only part SHOW and DESCRIBE return. `allowed_roles`
-- may use the integration besides ACCOUNTADMIN, which alone creates,
-- changes and drops one.
--
-- A message is first written to engine_notifications, in the transaction
-- that decides it (a task run's failure, an alert's firing), and a gateway
-- worker then delivers it: a claim takes the row under a lease, a delivery
-- that fails for a temporary reason is tried again later, and a refused or
-- exhausted one ends 'failed'. A row keeps no URL, no credential and no
-- table data: the message LakeSpace wrote, its source and a fixed reason
-- for the last failure. Read and written by the engine's application login
-- only (default privileges of the schema).
CREATE TABLE lakespace_engine.engine_notification_integrations (
    integration_id   uuid        PRIMARY KEY,
    integration_name text        NOT NULL UNIQUE
                                 CHECK (integration_name <> '' AND length(integration_name) <= 255),
    integration_type text        NOT NULL CHECK (integration_type IN ('WEBHOOK')),
    host             text        NOT NULL CHECK (host <> '' AND host !~ '[[:space:]/?#@]'),
    url_sealed       bytea       NOT NULL CHECK (length(url_sealed) > 28),
    key_id           text        NOT NULL CHECK (key_id ~ '^[0-9a-f]{16}$'),
    allowed_roles    text[]      NOT NULL DEFAULT '{}',
    owner_role       text        CHECK (owner_role <> ''),
    comment          text,
    created_at       timestamptz NOT NULL DEFAULT now(),
    altered_at       timestamptz NOT NULL DEFAULT now(),
    revision         bigint      NOT NULL DEFAULT 1 CHECK (revision > 0)
);

CREATE TABLE lakespace_engine.engine_notifications (
    notification_id uuid        PRIMARY KEY,
    integration_id  uuid        NOT NULL
                                REFERENCES lakespace_engine.engine_notification_integrations (integration_id)
                                ON DELETE CASCADE,
    source          text        NOT NULL CHECK (source IN ('task', 'alert', 'call')),
    source_id       text        NOT NULL CHECK (source_id <> ''),
    message         text        NOT NULL CHECK (message <> '' AND length(message) <= 4000),
    details         jsonb       NOT NULL DEFAULT '{}' CHECK (jsonb_typeof(details) = 'object'),
    state           text        NOT NULL DEFAULT 'pending'
                                CHECK (state IN ('pending', 'sending', 'sent', 'failed')),
    attempts        integer     NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    lease_until     timestamptz,
    last_error      text,
    created_at      timestamptz NOT NULL DEFAULT now(),
    sent_at         timestamptz,
    CHECK ((state = 'sending') = (lease_until IS NOT NULL)),
    CHECK ((state = 'sent') = (sent_at IS NOT NULL))
);
CREATE INDEX engine_notifications_due ON lakespace_engine.engine_notifications (next_attempt_at)
    WHERE state IN ('pending', 'sending');
CREATE INDEX engine_notifications_integration
    ON lakespace_engine.engine_notifications (integration_id, created_at DESC);

-- The integration a task's failed runs are reported to, by name; a name
-- with no live integration reports nothing.
ALTER TABLE lakespace_engine.engine_tasks
    ADD COLUMN error_integration text CHECK (error_integration <> '');
