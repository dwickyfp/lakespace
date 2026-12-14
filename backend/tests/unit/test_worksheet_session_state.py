"""Worksheet session state is deleted on a role switch or sign-out."""

from __future__ import annotations


async def test_session_store_role_switch_deletes_worksheet_state():
    from app.core.redis import WORKSHEET_SESSION_PREFIX, SessionStore

    class FakeRedis:
        def __init__(self):
            self.deleted = []

        async def eval(self, *args):
            return 7

        async def delete(self, *keys):
            self.deleted += keys

    sessions = SessionStore()
    sessions._redis = FakeRedis()
    assert await sessions.set_active_role("s-1", "auditor") == 7
    await sessions.delete("s-2")
    assert sessions._redis.deleted == [
        f"{WORKSHEET_SESSION_PREFIX}s-1",
        "lakespace:session:s-2",
        f"{WORKSHEET_SESSION_PREFIX}s-2",
        # Astro files uploaded in that session and not yet sent (A7).
        "lakespace:assistant_upload:s-2",
    ]

