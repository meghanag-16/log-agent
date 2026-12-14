"""Redpanda integration test. Needs: docker compose --profile stream up -d"""

import urllib.request

import pytest

pytestmark = [pytest.mark.integration, pytest.mark.redpanda]


def test_broker_ready(settings):
    with urllib.request.urlopen(f"{settings.redpanda_admin_url}/v1/status/ready", timeout=5) as r:
        assert r.status == 200
