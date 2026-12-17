import random

import pytest

from producer.websocket_client import backoff_delay


@pytest.mark.parametrize(("attempt", "ceiling"), [(0, 1), (1, 2), (2, 4), (5, 32), (6, 60), (50, 60)])
def test_delay_grows_exponentially_up_to_the_cap(attempt, ceiling):
    rng = random.Random(0)

    delays = [backoff_delay(attempt, initial_s=1, max_s=60, rng=rng) for _ in range(200)]

    assert all(ceiling / 2 <= d <= ceiling for d in delays)


def test_delay_is_jittered():
    rng = random.Random(0)

    delays = {backoff_delay(3, initial_s=1, max_s=60, rng=rng) for _ in range(20)}

    assert len(delays) == 20


def test_huge_attempt_number_does_not_overflow():
    assert backoff_delay(10_000, initial_s=1, max_s=60, rng=random.Random(0)) <= 60
