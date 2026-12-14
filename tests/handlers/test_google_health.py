"""Tests for src/handlers/google_health.py"""

from datetime import UTC, datetime, time
from unittest.mock import patch

from src.handlers.google_health import GoogleHealthClient


def _client() -> GoogleHealthClient:
    return GoogleHealthClient(min_request_interval=0)


class TestGetRecords:
    def test_window_is_whole_local_days(self):
        client = _client()
        with patch.object(client, 'extract', return_value=iter([])) as extract:
            # 01:30 IST on Jan 11 -> window starts at that day's local midnight
            list(
                client.get_records(['sleep'], last_mtime='2024-01-10T20:00:00Z')
            )

        start, end = extract.call_args.args[1:3]
        ist = client.civil_timezone
        assert start == datetime(2024, 1, 11, tzinfo=ist)
        assert end.astimezone(ist).time() == time(0)
        assert end <= datetime.now(UTC)

    def test_naive_last_mtime_is_local_time(self):
        client = _client()
        with patch.object(client, 'extract', return_value=iter([])) as extract:
            list(
                client.get_records(['sleep'], last_mtime='2024-01-10T23:00:00')
            )

        assert extract.call_args.args[1] == datetime(
            2024, 1, 10, tzinfo=client.civil_timezone
        )

    def test_daily_rollup_preferred_with_list_fallback(self):
        client = _client()
        with (
            patch.object(
                client, 'daily_roll_up', return_value=iter([])
            ) as rollup,
            patch.object(
                client, 'list_data_points', return_value=iter([])
            ) as listing,
        ):
            list(
                client.get_records(
                    ['steps', 'daily-resting-heart-rate'],
                    last_mtime='2024-01-10',
                    prefer='dailyRollUp',
                )
            )

        assert rollup.call_args.args[0] == 'steps'
        assert listing.called


class TestRecordId:
    def test_uses_resource_name_else_type_and_time(self):
        client = _client()
        spec_point = {'name': 'users/me/dataTypes/sleep/dataPoints/1'}
        with (
            patch.object(
                client,
                '_request',
                return_value={'dataPoints': [spec_point, {'steps': {}}]},
            ),
        ):
            records = list(client.list_data_points('steps'))

        assert records[0].id == 'users/me/dataTypes/sleep/dataPoints/1'
        assert records[1].id == 'steps:list:None'
