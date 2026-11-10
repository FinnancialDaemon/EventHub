"""The injectable clock."""
from datetime import datetime, timedelta, timezone

import pytest

from eventhub.clock import FakeClock, SystemClock

pytestmark = pytest.mark.unit


def test_system_clock_is_timezone_aware_utc():
    assert SystemClock().now().utcoffset() == timedelta(0)


def test_fake_clock_advances_and_rejects_naive_start():
    c = FakeClock()
    start = c.now()
    assert c.advance(hours=2) - start == timedelta(hours=2)
    assert c.now() == start + timedelta(hours=2)
    with pytest.raises(ValueError):
        FakeClock(datetime(2026, 1, 1))
    assert FakeClock(datetime(2026, 1, 1, 12, tzinfo=timezone(timedelta(hours=2)))).now().hour == 10


def test_errors_share_one_base():
    from eventhub.errors import AuthError, ConfigError, EventHubError
    assert issubclass(AuthError, EventHubError) and issubclass(ConfigError, EventHubError)
