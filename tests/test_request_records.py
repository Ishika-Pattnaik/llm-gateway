import logging
import unittest
from uuid import uuid4

from gateway.request_records import save_request_record


class FakeSession:
    def __init__(self, fail_commit: bool = False) -> None:
        self.fail_commit = fail_commit
        self.record = None

    async def __aenter__(self) -> "FakeSession":
        return self

    async def __aexit__(self, *args: object) -> None:
        return None

    def add(self, record: object) -> None:
        self.record = record

    async def commit(self) -> None:
        if self.fail_commit:
            raise RuntimeError("database unavailable")


class RequestRecordSavingTests(unittest.IsolatedAsyncioTestCase):
    async def test_saves_record_with_given_values(self) -> None:
        session = FakeSession()
        request_id = uuid4()

        await save_request_record(
            session_factory=lambda: session,  # type: ignore[arg-type]
            team_id=1,
            api_key_id=2,
            model_requested="test-model",
            provider="fake",
            model_used="fake-v1",
            status="success",
            total_ms=30,
            provider_ms=20,
            request_id=request_id,
            input_tokens=3,
            output_tokens=4,
            total_tokens=7,
        )

        self.assertIsNotNone(session.record)
        self.assertEqual(session.record.id, request_id)
        self.assertEqual(session.record.team_id, 1)
        self.assertEqual(session.record.status, "success")
        self.assertEqual(session.record.total_tokens, 7)

    async def test_logs_commit_failure_without_raising(self) -> None:
        session = FakeSession(fail_commit=True)

        with self.assertLogs("gateway.request_records", level=logging.ERROR):
            await save_request_record(
                session_factory=lambda: session,  # type: ignore[arg-type]
                team_id=1,
                api_key_id=2,
                model_requested="test-model",
                provider="fake",
                model_used="fake-v1",
                status="provider_error",
                total_ms=30,
                provider_ms=20,
            )
