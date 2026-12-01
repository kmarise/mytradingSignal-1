"""Regression tests for recovering the KiteTicker stream that AQTE depends on."""

import asyncio
import time
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from services import market_feed
from services.market_feed import MarketFeedService, REST_WS_RECOVERY_SECONDS

NETWORK_DROP = "connection was closed uncleanly (peer dropped the TCP connection without previous WebSocket closing handshake)"
HANDSHAKE_403 = "connection was closed uncleanly (WebSocket connection upgrade failed (403 - Forbidden))"


def feed():
    service = MarketFeedService(Mock(), Mock(broadcast=AsyncMock()))
    service.kws = Mock()
    return service


class MarketFeedRecoveryTests(unittest.TestCase):
    def test_connection_preparation_retries_after_exception_without_another_socket_event(self):
        service = feed()
        service._is_connected = True
        generation = service._connection_generation
        service._prepare_request = (service.kws, generation)
        service._load_connection_context = Mock(side_effect=[RuntimeError("temporary failure"), True])
        with patch("services.aqte_service.get_aqte_service"), \
                patch.object(market_feed.asyncio, "sleep", new_callable=AsyncMock) as sleep, \
                self.assertLogs("services.market_feed", level="ERROR"):
            asyncio.run(service._prepare_connection())

        self.assertEqual(service._load_connection_context.call_count, 2)
        sleep.assert_awaited_once_with(60)
        self.assertIsNone(service._prepare_request)

    def test_failed_preparation_does_not_retry_a_disconnected_socket(self):
        service = feed()
        service._is_connected = True
        service._prepare_request = (service.kws, service._connection_generation)
        service._load_connection_context = Mock(side_effect=RuntimeError("temporary failure"))

        async def disconnect(_):
            service._is_connected = False
            service._connection_generation += 1

        with patch("services.aqte_service.get_aqte_service"), \
                patch.object(market_feed.asyncio, "sleep", new_callable=AsyncMock,
                             side_effect=disconnect) as sleep, \
                self.assertLogs("services.market_feed", level="ERROR"):
            asyncio.run(service._prepare_connection())

        service._load_connection_context.assert_called_once()
        sleep.assert_awaited_once_with(60)
        self.assertIsNone(service._prepare_request)

    def test_dashboard_queue_drain_processes_more_than_three_ticks(self):
        service = feed()
        service._tick_queue = market_feed.Queue()
        for value in range(8):
            service._tick_queue.put_nowait({"symbol": "NIFTY", "price": value})
        service._update_and_broadcast = AsyncMock()

        processed = asyncio.run(service._drain_tick_queue(budget_ms=1000))

        self.assertEqual(processed, 8)
        self.assertEqual(service._tick_queue.qsize(), 0)
        self.assertEqual(service._update_and_broadcast.await_count, 8)

    def test_network_drops_do_not_disable_kiteticker_retries(self):
        service = feed()
        with patch.object(market_feed, "feed_watchdog"), patch.object(market_feed, "auth_state_manager") as auth:
            for _ in range(3):
                service._on_error(service.kws, 1006, NETWORK_DROP)

        self.assertFalse(service._using_rest_fallback)
        self.assertEqual(service._consecutive_403_errors, 0)
        service.kws.close.assert_not_called()
        auth.mark_api_failure.assert_not_called()

    def test_rejected_handshake_switches_to_rest_after_three_403s(self):
        service = feed()
        with patch.object(market_feed, "feed_watchdog"), patch.object(market_feed, "auth_state_manager"):
            for _ in range(3):
                service._on_error(service.kws, 1006, HANDSHAKE_403)

        self.assertTrue(service._using_rest_fallback)
        service.kws.close.assert_called_once_with()

    def test_late_close_of_a_replaced_ticker_does_not_mark_the_new_connection_down(self):
        service = feed()
        replaced, service.kws = service.kws, Mock()
        service._is_connected = True
        generation = service._connection_generation
        with patch.object(market_feed, "feed_watchdog") as watchdog, \
                patch("services.aqte_service.get_aqte_service") as aqte:
            service._on_close(replaced, 1006, NETWORK_DROP)

        self.assertTrue(service._is_connected)
        self.assertEqual(service._connection_generation, generation)
        aqte.return_value.set_feed_connection.assert_not_called()
        watchdog.on_disconnect.assert_not_called()

    def test_close_of_the_current_ticker_marks_the_feed_down(self):
        service = feed()
        service._is_connected = True
        with patch.object(market_feed, "feed_watchdog") as watchdog, \
                patch("services.aqte_service.get_aqte_service") as aqte, \
                patch("services.engine_events.get_engine_event_service"):
            service._on_close(service.kws, 1006, NETWORK_DROP)

        self.assertFalse(service._is_connected)
        aqte.return_value.set_feed_connection.assert_called_once_with(False)
        watchdog.on_disconnect.assert_called_once_with()

    def test_rest_fallback_schedules_websocket_recovery_only_while_market_is_open(self):
        service = feed()
        service.running = True
        service._using_rest_fallback = True
        with patch.object(market_feed, "is_market_open", return_value=True), \
                patch.object(market_feed.time_module, "monotonic", side_effect=[100.0, 129.9, 130.0]):
            self.assertFalse(service._rest_ws_recovery_due())
            self.assertEqual(service._ws_recovery_after, 100.0 + REST_WS_RECOVERY_SECONDS)
            self.assertFalse(service._rest_ws_recovery_due())
            self.assertTrue(service._rest_ws_recovery_due())

        with patch.object(market_feed, "is_market_open", return_value=False):
            self.assertFalse(service._rest_ws_recovery_due())
        self.assertIsNone(service._ws_recovery_after)

    def test_valid_token_keeps_rest_until_websocket_connects(self):
        service = feed()
        service._using_rest_fallback = True
        service._consecutive_403_errors = 2
        kite = Mock()
        kite.profile.return_value = {"user_name": "trader", "email": "trader@example.com"}
        settings = SimpleNamespace(zerodha_api_key="key", zerodha_access_token="token")
        with patch("kiteconnect.KiteConnect", return_value=kite), patch("config.get_settings", return_value=settings):
            self.assertTrue(asyncio.run(service._validate_token_before_connect()))

        self.assertTrue(service._using_rest_fallback)
        self.assertEqual(service._consecutive_403_errors, 0)

    def test_feed_loop_retries_websocket_from_rest_fallback(self):
        service = feed()
        service._using_rest_fallback = True
        service._ws_recovery_after = 0.0
        settings = SimpleNamespace(zerodha_api_key="key", zerodha_access_token="token")

        async def reconnect():
            service.running = False

        service._attempt_reconnect = AsyncMock(side_effect=reconnect)
        service._fetch_and_cache_last_data = AsyncMock(return_value=True)
        service._fetch_and_cache_last_data_safe = AsyncMock()
        watchdog = Mock(start=AsyncMock(), trigger_reconnect=AsyncMock())
        auth = SimpleNamespace(requires_login=False)
        with patch.object(market_feed, "reload_settings", return_value=settings), \
                patch.object(market_feed, "get_settings", return_value=settings), \
                patch.object(market_feed, "feed_watchdog", watchdog), \
                patch.object(market_feed, "auth_state_manager", auth), \
                patch.object(market_feed, "is_market_open", return_value=True), \
                patch.object(market_feed, "get_market_status", return_value="LIVE"), \
                patch("kiteconnect.KiteTicker"):
            started = time.monotonic()
            asyncio.run(service.start())

        service._attempt_reconnect.assert_awaited_once_with()
        self.assertGreaterEqual(service._ws_recovery_after, started + REST_WS_RECOVERY_SECONDS)
        self.assertFalse(service._feed_loop_active)


if __name__ == "__main__":
    unittest.main()
