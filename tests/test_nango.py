import unittest
from types import SimpleNamespace
from unittest import mock

import tap_codex
from tap_codex import nango

NANGO_CONFIG = {
    "start_date": "2026-01-01T00:00:00Z",
    "workspace_id": "ws-1",
    "nango_secret_key": "secret",
    "nango_connection_id": "conn-1",
}


class FakeResponse:
    def __init__(self, payload, status_code=200):
        self.payload = payload
        self.status_code = status_code
        self.ok = status_code < 400
        self.reason = ""

    def json(self):
        return self.payload


def api_key_connection(api_key="key-1"):
    return FakeResponse({"credentials": {"type": "API_KEY", "apiKey": api_key}})


@mock.patch("tap_codex.nango.requests.get")
class TestNangoApiKey(unittest.TestCase):
    def test_api_key_is_read_from_the_connection(self, mock_get):
        mock_get.return_value = api_key_connection()

        self.assertEqual(nango.nango_api_key(NANGO_CONFIG), "key-1")
        args, kwargs = mock_get.call_args
        self.assertTrue(args[0].endswith("/connection/conn-1"))
        self.assertEqual(kwargs["params"], {"provider_config_key": "openai"})
        self.assertEqual(kwargs["headers"]["Authorization"], "Bearer secret")

    def test_custom_provider_config_key(self, mock_get):
        mock_get.return_value = api_key_connection()

        nango.nango_api_key({**NANGO_CONFIG, "nango_provider_config_key": "other"})

        self.assertEqual(mock_get.call_args.kwargs["params"]["provider_config_key"], "other")

    def test_connection_id_is_url_encoded(self, mock_get):
        mock_get.return_value = api_key_connection()

        nango.nango_api_key({**NANGO_CONFIG, "nango_connection_id": "a/b"})

        self.assertTrue(mock_get.call_args.args[0].endswith("/connection/a%2Fb"))

    def test_client_error_is_raised_without_retry(self, mock_get):
        mock_get.return_value = FakeResponse(
            {"error": {"code": "unknown_connection", "message": "gone"}}, 404
        )

        with self.assertRaises(nango.NangoError) as raised:
            nango.nango_api_key(NANGO_CONFIG)

        self.assertIn("unknown_connection: gone", str(raised.exception))
        self.assertEqual(mock_get.call_count, 1)

    @mock.patch("backoff._sync.time.sleep")
    def test_server_error_is_retried(self, _sleep, mock_get):
        mock_get.side_effect = [FakeResponse({}, 503), api_key_connection()]

        self.assertEqual(nango.nango_api_key(NANGO_CONFIG), "key-1")
        self.assertEqual(mock_get.call_count, 2)

    def test_connection_without_api_key_raises(self, mock_get):
        mock_get.return_value = FakeResponse({"credentials": {}})

        with self.assertRaises(nango.NangoError):
            nango.nango_api_key(NANGO_CONFIG)


class TestMainUsesNango(unittest.TestCase):
    def run_main(self, config):
        args = SimpleNamespace(
            config=config,
            discover=False,
            properties={"streams": []},
            catalog=None,
            state={},
        )
        with mock.patch("singer.utils.parse_args", return_value=args), \
                mock.patch("tap_codex.do_sync", create=True) as do_sync, \
                mock.patch("tap_codex.sync", create=True) as sync_fn, \
                mock.patch("tap_codex.nango.requests.get", return_value=api_key_connection("nango-key")):
            tap_codex.main()
        return do_sync, sync_fn

    def test_nango_key_is_used(self):
        config = dict(NANGO_CONFIG)

        self.run_main(config)

        self.assertEqual(config["api_key"], "nango-key")

    def test_nango_key_replaces_a_stored_key(self):
        config = {**NANGO_CONFIG, "api_key": "old-key"}

        self.run_main(config)

        self.assertEqual(config["api_key"], "nango-key")

    def test_config_key_is_used_without_nango(self):
        config = {"start_date": "2026-01-01T00:00:00Z", "workspace_id": "ws-1", "api_key": "own-key"}

        with mock.patch("tap_codex.nango.fetch_nango_connection") as fetch:
            self.run_main(config)

        fetch.assert_not_called()
        self.assertEqual(config["api_key"], "own-key")


if __name__ == "__main__":
    unittest.main()
