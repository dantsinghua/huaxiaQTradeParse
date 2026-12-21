"""批次业务编号不应用作 HTTP 状态码。"""
import pytest

from scripts.spot_eval.live import category


@pytest.mark.parametrize('fragment,expected', [
    ('HTTP 502 upstream id a4036b', 'transient'),
    ('HTTP 504 run 77740100', 'transient'),
    ('HTTP 502 Bad Gateway. id 429ab', 'transient'),
    ('HTTP 401', 'auth'), ('HTTP 403', 'auth'), ('429', 'throttle'),
    ('HTTP 429 insufficient_quota', 'quota'), ('code=503', 'transient'),
])
def test_status_boundaries(fragment, expected):
    assert category(fragment) == expected
