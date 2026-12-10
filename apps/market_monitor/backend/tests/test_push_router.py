from __future__ import annotations

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

try:
    from alert_config import load_alert_config
    from alerts.discovery import DiscoveryPusher
    from alerts.push_router import PushRouter
except ModuleNotFoundError:
    from apps.market_monitor.backend.alert_config import load_alert_config
    from apps.market_monitor.backend.alerts.discovery import DiscoveryPusher
    from apps.market_monitor.backend.alerts.push_router import PushRouter

CONFIG_PATH = Path(__file__).resolve().parents[2] / "config" / "config.json"


def _row(symbol="AAAUSDT", direction="up", triggers=("T2",), runup=8.5, kind="new"):
    return {"symbol": symbol, "direction": direction, "triggers": list(triggers), "runup_pct": runup,
            "kind": kind, "price": 1.0, "change_1m_pct": 1.0, "rvol": 2.0, "runup_minutes": 60}


class PushRouterTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.router = PushRouter({"enabled": True, "runtime_dir": self.tmp.name})
        self.features = {}
        self.router.feature_provider = lambda symbol, direction: dict(self.features)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_disabled_by_default(self) -> None:
        self.assertFalse(PushRouter({}).enabled)

    def test_legacy_up_types_and_windows(self) -> None:
        r = self.router.route_legacy(symbol="AAAUSDT", direction="up", alert_type="startup_alert", window="5m")
        self.assertTrue(r.send)
        self.assertFalse(r.silent)
        r = self.router.route_legacy(symbol="BBBUSDT", direction="up", alert_type="risk_alert", window="1m")
        self.assertTrue(r.send)
        self.assertTrue(r.silent)
        r = self.router.route_legacy(symbol="CCCUSDT", direction="up", alert_type="actionable_alert", window="15m")
        self.assertFalse(r.send)
        self.assertEqual(r.reason, "legacy_window_filtered")

    def test_legacy_down_keeps_only_strong_direct(self) -> None:
        r = self.router.route_legacy(symbol="AAAUSDT", direction="down", alert_type="risk_alert", window="1m")
        self.assertFalse(r.send)
        r = self.router.route_legacy(symbol="AAAUSDT", direction="down", alert_type="strong_direct_alert", window="1m")
        self.assertTrue(r.send)
        self.assertFalse(r.silent)

    def test_discovery_t2_low_needs_volume_and_rings_on_strong_volume(self) -> None:
        self.features = {"vol5x": 1.2}
        self.assertEqual(self.router.route_discovery(_row("A1USDT")).reason, "t2_low_no_volume")
        self.features = {"vol5x": 2.5}
        r = self.router.route_discovery(_row("A2USDT"))
        self.assertTrue(r.send and r.silent)
        self.features = {"vol5x": 4.0}
        r = self.router.route_discovery(_row("A3USDT"))
        self.assertTrue(r.send)
        self.assertFalse(r.silent)

    def test_discovery_t2_low_without_history_is_sent_silently(self) -> None:
        self.features = {}
        r = self.router.route_discovery(_row())
        self.assertTrue(r.send and r.silent)

    def test_discovery_t1_up_requires_fast_move(self) -> None:
        self.features = {"speed_min": 45}
        self.assertEqual(self.router.route_discovery(_row("A1USDT", triggers=("T1",))).reason, "t1_slow_move")
        self.features = {"speed_min": 12}
        r = self.router.route_discovery(_row("A2USDT", triggers=("T1",)))
        self.assertTrue(r.send)
        self.assertFalse(r.silent)

    def test_discovery_down_rules(self) -> None:
        self.features = {"vol5x": 9.0, "qv24": 1e6}
        self.assertEqual(self.router.route_discovery(_row("D1USDT", "down", runup=8.5)).reason, "t2_low_disabled")
        self.assertEqual(self.router.route_discovery(_row("D2USDT", "down", runup=12.0)).reason, "t2_high_low_liquidity")
        self.features = {"qv24": 2e7}
        r = self.router.route_discovery(_row("D3USDT", "down", runup=12.0))
        self.assertTrue(r.send and r.silent)
        self.features = {"speed_min": 55}
        r = self.router.route_discovery(_row("D4USDT", "down", triggers=("T1",)))
        self.assertTrue(r.send)

    def test_shared_thread_blocks_second_push_across_strategies(self) -> None:
        self.features = {"vol5x": 4.0}
        first = self.router.route_discovery(_row("AAAUSDT"))
        self.assertTrue(first.send)
        second = self.router.route_legacy(symbol="AAAUSDT", direction="up", alert_type="strong_direct_alert", window="1m")
        self.assertFalse(second.send)
        self.assertTrue(second.reason.startswith("thread_dedupe"))
        other_dir = self.router.route_legacy(symbol="AAAUSDT", direction="down", alert_type="strong_direct_alert", window="1m")
        self.assertTrue(other_dir.send)

    def test_thread_expires(self) -> None:
        router = PushRouter({"enabled": True, "runtime_dir": self.tmp.name, "thread_minutes": 60})
        with patch("time.time", return_value=1000.0):
            self.assertTrue(router.route_legacy(symbol="AAAUSDT", direction="up", alert_type="startup_alert", window="1m").send)
        with patch("time.time", return_value=1000.0 + 3599):
            self.assertFalse(router.route_legacy(symbol="AAAUSDT", direction="up", alert_type="startup_alert", window="1m").send)
        with patch("time.time", return_value=1000.0 + 3601):
            self.assertTrue(router.route_legacy(symbol="AAAUSDT", direction="up", alert_type="startup_alert", window="1m").send)

    def test_release_frees_the_thread(self) -> None:
        r = self.router.route_legacy(symbol="AAAUSDT", direction="up", alert_type="startup_alert", window="1m")
        self.router.release(r)
        self.assertTrue(self.router.route_legacy(symbol="AAAUSDT", direction="up", alert_type="startup_alert", window="1m").send)

    def test_decorate_inserts_context_before_link(self) -> None:
        self.features = {"vol5x": 1.0}
        self.router.route_discovery(_row("AAAUSDT"))  # filtered, but noted as a co-signal
        self.features = {"speed_min": 7, "vol5x": 3.4, "qv24": 2.5e8}
        r = self.router.route_legacy(symbol="AAAUSDT", direction="up", alert_type="risk_alert", window="1m")
        text = self.router.decorate("title\n💵 现价 1\n🔗 https://x", r)
        lines = text.split("\n")
        self.assertEqual(lines[-1], "🔗 https://x")
        self.assertIn("📊 起涨7分钟 | 5分钟量 3.4倍 | 24h额 2.50亿", lines)
        self.assertIn("🤝 30分钟内同时命中：异动持续", lines)
        self.assertIn("🔕 次要信号（静音）", lines)

    def test_dropped_families_can_be_readmitted_silently(self) -> None:
        router = PushRouter({"enabled": True, "runtime_dir": self.tmp.name, "discovery": {
            "up": {"t1_slow_mode": "silent", "t2_low_weak_mode": "silent"}, "down": {"t2_low_enabled": True}}})
        features = {"vol5x": 1.2, "speed_min": 45}
        router.feature_provider = lambda symbol, direction: dict(features)
        weak = router.route_discovery(_row("A1USDT"))
        self.assertTrue(weak.send and weak.silent)
        self.assertEqual(weak.reason, "t2_low_weak_silent")
        slow = router.route_discovery(_row("A2USDT", triggers=("T1",)))
        self.assertTrue(slow.send and slow.silent)
        self.assertEqual(slow.reason, "t1_slow_silent")
        down = router.route_discovery(_row("D1USDT", "down", runup=8.5))
        self.assertTrue(down.send and down.silent)

    def test_ring_takes_over_thread_held_by_silent_push(self) -> None:
        first = self.router.route_legacy(symbol="AAAUSDT", direction="up", alert_type="risk_alert", window="1m")
        self.assertTrue(first.send and first.silent)
        ring = self.router.route_legacy(symbol="AAAUSDT", direction="up", alert_type="startup_alert", window="1m")
        self.assertTrue(ring.send)
        self.assertFalse(ring.silent)
        again = self.router.route_legacy(symbol="AAAUSDT", direction="up", alert_type="startup_alert", window="1m")
        self.assertFalse(again.send)
        silent_again = self.router.route_legacy(symbol="AAAUSDT", direction="up", alert_type="risk_alert", window="1m")
        self.assertFalse(silent_again.send)

    def test_blocked_instrument_types_are_dropped(self) -> None:
        router = PushRouter({"enabled": True, "runtime_dir": self.tmp.name, "blocked_instrument_types": ["stock"]})
        r = router.route_legacy(symbol="TSLAUSDT", direction="up", alert_type="startup_alert", window="1m", instrument_type="stock")
        self.assertFalse(r.send)
        self.assertEqual(r.reason, "instrument_blocked")
        r = router.route_legacy(symbol="AAAUSDT", direction="up", alert_type="startup_alert", window="1m", instrument_type="crypto")
        self.assertTrue(r.send)
        r = router.route_legacy(symbol="BBBUSDT", direction="up", alert_type="startup_alert", window="1m")
        self.assertTrue(r.send)

    def _escalating_router(self, **escalation) -> PushRouter:
        settings = {"enabled": True, "min_move_pct": 15.0, "directions": ["up"]}
        settings.update(escalation)
        return PushRouter({"enabled": True, "runtime_dir": self.tmp.name, "escalation": settings})

    def test_escalation_rings_again_when_price_runs_past_last_push(self) -> None:
        router = self._escalating_router()
        legacy = dict(symbol="AAAUSDT", direction="up", window="1m")
        self.assertTrue(router.route_legacy(alert_type="startup_alert", price=1.0, **legacy).send)
        # +10% inside the thread: still deduped.
        self.assertFalse(router.route_legacy(alert_type="strong_direct_alert", price=1.10, **legacy).send)
        # +16%: rings again, even for a type that would otherwise be silent or filtered.
        r = router.route_legacy(alert_type="risk_alert", price=1.16, **legacy)
        self.assertTrue(r.send)
        self.assertFalse(r.silent)
        self.assertEqual(r.reason, "escalation_ring")
        self.assertIn("🚀 行情加速：较上次推送再涨 16.0%", router.decorate("title\n🔗 https://x", r).split("\n"))
        # The next escalation is measured from the escalated push, not from the first one.
        self.assertFalse(router.route_legacy(alert_type="startup_alert", price=1.30, **legacy).send)
        filtered = router.route_legacy(symbol="AAAUSDT", direction="up", alert_type="startup_alert", window="15m", price=1.34)
        self.assertEqual(filtered.reason, "escalation_ring")
        rows = [json.loads(line) for line in (Path(self.tmp.name) / "push_router_shadow.jsonl").read_text("utf-8").splitlines()]
        self.assertEqual(rows[-1]["base_reason"], "legacy_window_filtered")
        self.assertEqual(rows[-1]["features"]["price"], 1.34)

    def test_escalation_applies_to_discovery_rows_and_only_inside_a_thread(self) -> None:
        router = self._escalating_router()
        router.feature_provider = lambda symbol, direction: {"vol5x": 4.0}
        # No earlier push: a filtered signal stays filtered whatever its price.
        self.assertFalse(router.route_legacy(symbol="BBBUSDT", direction="up", alert_type="startup_alert", window="15m", price=9.0).send)
        self.assertTrue(router.route_discovery(dict(_row("AAAUSDT"), price=1.0)).send)
        upgrade = router.route_discovery(dict(_row("AAAUSDT", kind="upgrade"), price=1.2))
        self.assertEqual(upgrade.reason, "escalation_ring")
        self.assertFalse(upgrade.silent)

    def test_escalation_respects_direction_and_missing_price(self) -> None:
        router = self._escalating_router()
        down = dict(symbol="AAAUSDT", direction="down", alert_type="strong_direct_alert", window="1m")
        self.assertTrue(router.route_legacy(price=1.0, **down).send)
        self.assertFalse(router.route_legacy(price=0.7, **down).send)
        up = dict(symbol="BBBUSDT", direction="up", alert_type="startup_alert", window="1m")
        self.assertTrue(router.route_legacy(**up).send)
        self.assertFalse(router.route_legacy(price=5.0, **up).send)
        blocked = PushRouter({"enabled": True, "runtime_dir": self.tmp.name, "blocked_instrument_types": ["stock"],
                              "escalation": {"enabled": True, "directions": ["up"]}})
        stock = dict(symbol="TSLAUSDT", direction="up", alert_type="startup_alert", window="1m")
        blocked._threads[("TSLAUSDT", "up")] = (__import__("time").time(), False, 1.0)
        self.assertFalse(blocked.route_legacy(price=2.0, instrument_type="stock", **stock).send)

    def test_escalation_is_off_by_default(self) -> None:
        legacy = dict(symbol="AAAUSDT", direction="up", alert_type="startup_alert", window="1m")
        self.assertTrue(self.router.route_legacy(price=1.0, **legacy).send)
        self.assertFalse(self.router.route_legacy(price=2.0, **legacy).send)

    def test_every_verdict_is_recorded(self) -> None:
        self.router.route_legacy(symbol="AAAUSDT", direction="down", alert_type="risk_alert", window="1m")
        rows = [json.loads(line) for line in (Path(self.tmp.name) / "push_router_shadow.jsonl").read_text("utf-8").splitlines()]
        self.assertEqual(rows[-1]["reason"], "legacy_type_filtered")
        self.assertFalse(rows[-1]["send"])


class BurstDigestTests(unittest.IsolatedAsyncioTestCase):
    def _router(self, tmp: str, notifier) -> PushRouter:
        router = PushRouter({"enabled": True, "runtime_dir": tmp, "burst": {
            "enabled": True, "min_coins": 3, "window_sec": 60, "quiet_sec": 0.05, "max_hold_sec": 0.2}})
        router.notifier = notifier
        router.feature_provider = lambda symbol, direction: {"qv24": 1e7}
        return router

    async def test_market_wide_move_is_merged_into_one_digest(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            notifier = SimpleNamespace(notify_text=AsyncMock(return_value=True))
            router = self._router(tmp, notifier)
            routes = [router.route_discovery(_row(f"C{i}USDT", "down", triggers=("T1",), runup=-6.0)) for i in range(6)]
            # The first two still go out on their own; from the third coin on they are held for the digest.
            self.assertEqual([r.send for r in routes], [True, True, False, False, False, False])
            self.assertEqual(routes[2].reason, "market_burst:t1_ring")
            await asyncio.sleep(0.4)
            self.assertEqual(notifier.notify_text.await_count, 1)
            message = notifier.notify_text.await_args.args[0]
            self.assertIn("市场集体急跌 | 4 个币同时异动", message)
            self.assertIn("• C5 | 异动1分钟急变 | -6.0% | 24h额 1000万", message)
            self.assertEqual(notifier.notify_text.await_args.kwargs["rule_name"], "market_burst")
            # Absorbed coins keep their thread, and the other direction is unaffected.
            self.assertFalse(router.route_discovery(_row("C5USDT", "down", triggers=("T1",))).send)
            self.assertTrue(router.route_discovery(_row("C5USDT", "up", triggers=("T1",))).send)

    async def test_same_coin_repeats_do_not_trigger_burst(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            notifier = SimpleNamespace(notify_text=AsyncMock(return_value=True))
            router = self._router(tmp, notifier)
            for _ in range(5):
                router.route_discovery(_row("AAAUSDT", "down", triggers=("T1",)))
            self.assertTrue(router.route_discovery(_row("BBBUSDT", "down", triggers=("T1",))).send)
            await asyncio.sleep(0.3)
            self.assertEqual(notifier.notify_text.await_count, 0)

    def test_burst_is_off_without_notifier(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            router = self._router(tmp, None)
            routes = [router.route_discovery(_row(f"C{i}USDT", "down", triggers=("T1",))) for i in range(6)]
            self.assertTrue(all(r.send for r in routes))


class DiscoveryPusherRoutingTests(unittest.TestCase):
    def test_routed_push_is_silent_and_filtered_push_is_dropped(self) -> None:
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                notifier = AsyncMock()
                notifier.notify_text = AsyncMock(return_value=True)
                pusher = DiscoveryPusher({"followup_enabled": False}, notifier)
                pusher.router = PushRouter({"enabled": True, "runtime_dir": tmp})
                features = {"vol5x": 2.5}
                pusher.router.feature_provider = lambda s, d: dict(features)
                task = pusher.push(_row("AAAUSDT"))
                await task
                self.assertTrue(notifier.notify_text.await_args.kwargs.get("silent"))
                features["vol5x"] = 0.5
                self.assertIsNone(pusher.push(_row("BBBUSDT")))
                self.assertEqual(notifier.notify_text.await_count, 1)

        asyncio.run(run())

    def test_unrouted_pusher_sends_without_silent_flag(self) -> None:
        async def run():
            notifier = AsyncMock()
            notifier.notify_text = AsyncMock(return_value=True)
            pusher = DiscoveryPusher({"followup_enabled": False}, notifier)
            await pusher.push(_row())
            self.assertNotIn("silent", notifier.notify_text.await_args.kwargs)

        asyncio.run(run())


class LegacyPipelineRoutingTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _pipeline(self):
        try:
            from strategy_pipeline import AlertStrategyPipeline
        except ModuleNotFoundError:
            from apps.market_monitor.backend.strategy_pipeline import AlertStrategyPipeline
        pipeline = AlertStrategyPipeline.__new__(AlertStrategyPipeline)
        pipeline.settings = {"telegram_detail_level": "compact", "legacy_push_directions": ["down"]}
        pipeline._record_factor_quality = Mock()
        pipeline.push_router = PushRouter({"enabled": True, "runtime_dir": self.tmp.name})
        return pipeline

    @staticmethod
    def _candidate(direction: str, window: str = "1m"):
        try:
            from candidates.candidate_models import Candidate
        except ModuleNotFoundError:
            from apps.market_monitor.backend.candidates.candidate_models import Candidate
        return Candidate(
            candidate_id="METUSDT", symbol="METUSDT", base_asset="MET", event_count=1,
            latest_features={"event_type": "short_breakout", "direction": direction, "window": window,
                             "change_pct": 5.0 if direction == "up" else -5.0, "price": 1.0, "rvol": 3.0},
        )

    async def test_router_replaces_direction_mute_and_drops_risk_down(self) -> None:
        try:
            from alerts.alert_policy import AlertDecision
        except ModuleNotFoundError:
            from apps.market_monitor.backend.alerts.alert_policy import AlertDecision
        pipeline = self._pipeline()
        notifier = SimpleNamespace(notify_text=AsyncMock(return_value=True))
        # Up is muted by legacy_push_directions, but the router takes over and lets startup ring.
        sent = await pipeline._send_decision(
            notifier=notifier, candidate=self._candidate("up"),
            decision=AlertDecision(True, alert_type="startup_alert", reason="accepted"),
        )
        self.assertTrue(sent)
        self.assertNotIn("silent", notifier.notify_text.await_args.kwargs)
        sent = await pipeline._send_decision(
            notifier=notifier, candidate=self._candidate("down"),
            decision=AlertDecision(True, alert_type="risk_alert", reason="accepted"),
        )
        self.assertFalse(sent)
        self.assertEqual(notifier.notify_text.await_count, 1)

    async def test_failed_send_releases_thread(self) -> None:
        pipeline = self._pipeline()
        failing = SimpleNamespace(notify_text=AsyncMock(return_value=False))
        self.assertFalse(await pipeline._send_strong_direct(notifier=failing, candidate=self._candidate("down")))
        working = SimpleNamespace(notify_text=AsyncMock(return_value=True))
        self.assertTrue(await pipeline._send_strong_direct(notifier=working, candidate=self._candidate("down")))


class CompactSilentTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.features = {"vol5x": 2.5}

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _router(self, **settings):
        router = PushRouter({"enabled": True, "runtime_dir": self.tmp.name, "silent_compact": True, **settings})
        router.feature_provider = lambda symbol, direction: dict(self.features)
        return router

    def test_silent_discovery_push_becomes_one_line_with_link_on_the_coin(self) -> None:
        router = self._router()
        route = router.route_discovery(dict(_row("AKEUSDT", runup=8.4), price=0.002701))
        self.assertTrue(route.send and route.silent)
        message = router.decorate("**🔎 异动发现 | AKE（触发1次）**\n📈 近60分钟 +8.40%\n🔗 https://x", route)
        self.assertEqual(
            message,
            "🔕 📈 [AKE](https://www.binance.com/futures/AKEUSDT) 持续拉升 +8.4% | 5分钟量 2.5倍 | 现价 0.002701",
        )

    def test_ringing_push_keeps_the_full_card(self) -> None:
        self.features = {"vol5x": 4.0}
        router = self._router()
        route = router.route_discovery(_row("AKEUSDT"))
        self.assertFalse(route.silent)
        message = router.decorate("**🔎 异动发现 | AKE（触发1次）**\n🔗 https://x", route)
        self.assertEqual(message.split("\n")[0], "**🔎 异动发现 | AKE（触发1次）**")
        self.assertNotIn("🔕", message)

    def test_silent_risk_alert_keeps_its_reason(self) -> None:
        router = self._router()
        route = router.route_legacy(symbol="AKEUSDT", direction="up", alert_type="risk_alert", window="1m",
                                    change_pct=5.2, price=1.5)
        message = router.decorate("**🚨 高风险提醒 | AKE（触发1次）**\n⚠️ 风险：1m涨幅过热 | 量能确认偏弱\n🔗 https://x", route)
        self.assertEqual(
            message,
            "🔕 📈 [AKE](https://www.binance.com/futures/AKEUSDT) 高风险提醒 +5.2% | 风险：1m涨幅过热 | 量能确认偏弱"
            " | 5分钟量 2.5倍 | 现价 1.5",
        )

    def test_silent_upgrade_shows_move_since_previous_alert(self) -> None:
        router = self._router()
        row = dict(_row("AKEUSDT", "down", kind="upgrade", runup=-30.0), price=0.8, prev_price=1.0)
        route = router.route_discovery(row)
        self.assertTrue(route.send and route.silent)
        self.assertTrue(router.decorate("x", route).startswith(
            "🔕 📉 [AKE](https://www.binance.com/futures/AKEUSDT) 行情加速 较上次 -20.0%"))

    def test_non_ascii_symbol_is_percent_encoded_in_the_link(self) -> None:
        router = self._router()
        route = router.route_discovery(_row("币安人生USDT"))
        self.assertIn("[币安人生](https://www.binance.com/futures/%E5%B8%81%E5%AE%89%E4%BA%BA%E7%94%9FUSDT)",
                      router.decorate("x", route))

    def test_dropped_up_upgrade_still_escalates_inside_a_thread(self) -> None:
        router = self._router(
            escalation={"enabled": True, "min_move_pct": 15.0, "directions": ["up"]},
            discovery={"up": {"upgrade_mode": "drop"}},
        )
        # On its own an up upgrade is no longer pushed.
        alone = router.route_discovery(dict(_row("BBBUSDT", kind="upgrade"), price=1.2, prev_price=1.0))
        self.assertFalse(alone.send)
        self.assertEqual(alone.reason, "upgrade_drop")
        # Inside a thread, +15% beyond the delivered push rings as an escalation, without a duplicate line.
        self.features = {"vol5x": 4.0}
        self.assertTrue(router.route_discovery(dict(_row("AAAUSDT"), price=1.0)).send)
        upgrade = router.route_discovery(dict(_row("AAAUSDT", kind="upgrade"), price=1.2, prev_price=1.0))
        self.assertEqual(upgrade.reason, "escalation_ring")
        self.assertFalse(upgrade.silent)
        self.assertNotIn("🚀 行情加速", router.decorate("**🔥 行情加速 | AAA（触发1次）**\n🔗 https://x", upgrade))


class MarkdownLinkTests(unittest.TestCase):
    def test_link_survives_markdown_v2_conversion(self) -> None:
        from packages.notifier.telegram_alert import _to_markdown_v2

        text = _to_markdown_v2("🔕 📈 [AKE](https://www.binance.com/futures/AKEUSDT) 持续拉升 +8.4% | 现价 0.0027")
        self.assertEqual(
            text,
            "🔕 📈 [AKE](https://www.binance.com/futures/AKEUSDT) 持续拉升 \\+8\\.4% \\| 现价 0\\.0027",
        )

    def test_bold_and_plain_brackets_are_unchanged(self) -> None:
        from packages.notifier.telegram_alert import _to_markdown_v2

        self.assertEqual(_to_markdown_v2("**A | B** [x] (y)"), "*A \\| B* \\[x\\] \\(y\\)")


class ConfigTests(unittest.TestCase):
    def test_production_config_enables_router_with_strategy_a(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with patch.dict("os.environ", {"ALERT_STRATEGY_RUNTIME_DIR": tmp}):
                config = load_alert_config(str(CONFIG_PATH))
                router = PushRouter.from_config(config.raw)
        self.assertTrue(router.enabled)
        self.assertEqual(router.thread_sec, 3600)
        self.assertEqual(router.discovery["up"]["t2_low_min_vol5x"], 2.0)
        self.assertEqual(router.discovery["up"]["t2_low_weak_mode"], "silent")
        self.assertTrue(router.discovery["down"]["t2_low_enabled"])
        self.assertEqual(router.blocked_instruments, {"stock"})
        self.assertTrue(router.burst_enabled)
        self.assertEqual(router.burst_min_coins, 6)
        self.assertEqual(router.discovery["up"]["t1_max_speed_minutes"], 0)
        self.assertEqual(router.discovery["up"]["upgrade_mode"], "drop")
        self.assertFalse(config.raw["discovery"]["followup_enabled"])
        self.assertFalse(config.raw["alert_strategy"]["extreme_fast_followup_enabled"])
        # 2026-12 backtest cut: up core types only, ringing, at most 2 per coin a day, no chasing.
        self.assertFalse(router.escalation_enabled)
        self.assertFalse(router.deliver_silent)
        self.assertEqual(router.muted_directions, {"down"})
        self.assertEqual(router.daily_cap, 2)
        self.assertTrue(router.chase_enabled)
        self.assertFalse(router.chase_shadow_only)
        self.assertEqual(router.chase_max_move, {"up": 12.0, "down": 0.0})
        self.assertEqual(router.legacy["up"]["ring_types"], ["strong_direct_alert"])
        self.assertEqual(router.legacy["up"]["silent_types"], [])
        self.assertFalse(router.discovery["up"]["t2_low_enabled"])
        self.assertEqual(router.discovery["up"]["t2_high_mode"], "ring")
        rules = config.raw["rules"]
        self.assertFalse(rules["early_start"]["enabled"])
        self.assertFalse(rules["trend_acceleration"]["enabled"])
        self.assertFalse(rules["long_anomaly"]["enabled"])
        self.assertTrue(rules["short_breakout"]["enabled"])
        self.assertFalse(config.raw["alert_strategy"]["startup_alert_enabled"])


class PolicyFilterTests(unittest.TestCase):
    """deliver_silent / muted_directions / daily_cap_per_coin / chase_filter / t2_high_mode."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.features = {}

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _router(self, **settings) -> PushRouter:
        router = PushRouter({"enabled": True, "runtime_dir": self.tmp.name, **settings})
        router.feature_provider = lambda symbol, direction: dict(self.features)
        return router

    def _shadow_rows(self) -> list:
        path = Path(self.tmp.name) / "push_router_shadow.jsonl"
        return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]

    def test_silent_push_is_not_delivered_and_does_not_claim_the_thread(self) -> None:
        router = self._router(deliver_silent=False)
        held = router.route_legacy(symbol="AAAUSDT", direction="up", alert_type="risk_alert", window="1m")
        self.assertFalse(held.send)
        self.assertEqual(held.reason, "silent_suppressed:legacy_silent")
        ring = router.route_legacy(symbol="AAAUSDT", direction="up", alert_type="strong_direct_alert", window="1m")
        self.assertTrue(ring.send)
        self.assertFalse(ring.silent)

    def test_muted_direction_is_not_delivered(self) -> None:
        router = self._router(muted_directions=["down"])
        down = router.route_discovery(_row("AAAUSDT", "down", triggers=("T1",), runup=-6.0))
        self.assertFalse(down.send)
        self.assertEqual(down.reason, "direction_muted:t1_ring")
        self.assertTrue(router.route_discovery(_row("AAAUSDT", "up", triggers=("T1",))).send)

    def test_daily_cap_counts_both_directions_and_release_gives_the_slot_back(self) -> None:
        router = self._router(daily_cap_per_coin=2, thread_minutes=0)
        first = router.route_discovery(_row("AAAUSDT", "up", triggers=("T1",)))
        second = router.route_discovery(_row("AAAUSDT", "down", triggers=("T1",)))
        third = router.route_discovery(_row("AAAUSDT", "up", triggers=("T1",)))
        self.assertEqual([first.send, second.send, third.send], [True, True, False])
        self.assertEqual(third.reason, "daily_cap:t1_ring")
        self.assertTrue(router.route_discovery(_row("BBBUSDT", "up", triggers=("T1",))).send)
        router.release(second)
        self.assertTrue(router.route_discovery(_row("AAAUSDT", "up", triggers=("T1",))).send)

    def test_daily_cap_resets_on_the_next_local_day(self) -> None:
        router = self._router(daily_cap_per_coin=1, thread_minutes=0)
        # 1765382340 is 15:59:00 UTC, i.e. 23:59 in UTC+8; one minute later is the next local day.
        with patch("time.time", return_value=1765382340.0):
            self.assertTrue(router.route_discovery(_row("AAAUSDT", "up", triggers=("T1",))).send)
            self.assertFalse(router.route_discovery(_row("AAAUSDT", "up", triggers=("T1",))).send)
        with patch("time.time", return_value=1765382400.0):
            self.assertTrue(router.route_discovery(_row("AAAUSDT", "up", triggers=("T1",))).send)

    def test_chase_filter_blocks_a_move_beyond_the_limit_and_records_it(self) -> None:
        router = self._router(chase_filter={"enabled": True, "shadow_only": False, "max_move_pct": {"up": 12.0}})
        self.features = {"ref_price_15m": 0.88}  # push price 1.0 -> +13.6% in 15 minutes
        chased = router.route_discovery(_row("AAAUSDT", "up", triggers=("T1",)))
        self.assertFalse(chased.send)
        self.assertEqual(chased.reason, "chase_filtered:t1_ring")
        self.features = {"ref_price_15m": 0.95}  # +5.3%
        ok = router.route_discovery(_row("BBBUSDT", "up", triggers=("T1",)))
        self.assertTrue(ok.send)
        rows = self._shadow_rows()
        self.assertEqual(rows[0]["features"]["move15_pct"], 13.64)
        self.assertTrue(rows[0]["features"]["chase_over_limit"])
        self.assertEqual(rows[1]["features"]["move15_pct"], 5.26)
        self.assertNotIn("ref_price_15m", rows[1]["features"])

    def test_chase_filter_shadow_only_records_but_sends(self) -> None:
        router = self._router(chase_filter={"enabled": True, "shadow_only": True, "max_move_pct": {"up": 12.0}})
        self.features = {"ref_price_15m": 0.8}
        route = router.route_discovery(_row("AAAUSDT", "up", triggers=("T1",)))
        self.assertTrue(route.send)
        self.assertTrue(self._shadow_rows()[0]["features"]["chase_over_limit"])

    def test_chase_move_is_signed_by_direction_and_off_without_a_limit(self) -> None:
        router = self._router()
        self.features = {"ref_price_15m": 1.25}  # price fell 20% -> a 20% move for a down signal
        route = router.route_discovery(_row("AAAUSDT", "down", triggers=("T1",), runup=-20.0))
        self.assertTrue(route.send)
        self.assertEqual(route.features["move15_pct"], 20.0)
        self.assertIn("15分钟 -20.0%", router.decorate("title\n🔗 link", route))

    def test_t2_high_mode(self) -> None:
        ring = self._router(discovery={"up": {"t2_high_mode": "ring"}})
        route = ring.route_discovery(_row("AAAUSDT", "up", runup=12.0))
        self.assertEqual((route.send, route.silent, route.reason), (True, False, "t2_high_ring"))
        drop = self._router(discovery={"up": {"t2_high_mode": "drop"}})
        self.assertEqual(drop.route_discovery(_row("BBBUSDT", "up", runup=12.0)).reason, "t2_high_dropped")


class RefPrice15mTests(unittest.TestCase):
    """The realtime watcher keeps closed 1m opens so the router can measure the 15-minute move."""

    def _watcher(self):
        try:
            from realtime_ws import RealtimeKlineWatcher
        except ModuleNotFoundError:
            from apps.market_monitor.backend.realtime_ws import RealtimeKlineWatcher
        watcher = RealtimeKlineWatcher.__new__(RealtimeKlineWatcher)
        watcher._realtime_1m_open_history = {}
        return watcher

    def test_reference_is_the_open_fifteen_minutes_before_the_current_minute(self) -> None:
        watcher = self._watcher()
        base = 1_765_000_000_000 - 1_765_000_000_000 % 60000
        for i in range(25):
            watcher._update_realtime_1m_open_history(
                symbol="AAAUSDT", candle_start_ms=base + i * 60000, open_price=1.0 + i, is_closed=True)
        self.assertEqual(len(watcher._realtime_1m_open_history["AAAUSDT"]), 20)
        # Current minute is base+24m (+30s into it): reference candle starts at base+9m.
        self.assertEqual(watcher._ref_price_15m("AAAUSDT", now_ms=base + 24 * 60000 + 30000), 10.0)
        # Live (unclosed) candles and repeats are ignored.
        watcher._update_realtime_1m_open_history(
            symbol="AAAUSDT", candle_start_ms=base + 25 * 60000, open_price=99.0, is_closed=False)
        self.assertEqual(watcher._realtime_1m_open_history["AAAUSDT"][-1][1], 25.0)

    def test_no_reference_without_history_or_after_a_long_gap(self) -> None:
        watcher = self._watcher()
        self.assertIsNone(watcher._ref_price_15m("AAAUSDT", now_ms=1_765_000_000_000))
        base = 1_765_000_000_000 - 1_765_000_000_000 % 60000
        watcher._update_realtime_1m_open_history(
            symbol="AAAUSDT", candle_start_ms=base, open_price=1.0, is_closed=True)
        self.assertIsNone(watcher._ref_price_15m("AAAUSDT", now_ms=base + 40 * 60000))
        # Too recent: the only candle is newer than the 15-minute target.
        self.assertIsNone(watcher._ref_price_15m("AAAUSDT", now_ms=base + 5 * 60000))


class HeldPushBurstTests(unittest.IsolatedAsyncioTestCase):
    async def test_muted_direction_still_produces_one_digest_listing_every_coin(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            notifier = SimpleNamespace(notify_text=AsyncMock(return_value=True))
            router = PushRouter({"enabled": True, "runtime_dir": tmp, "muted_directions": ["down"], "burst": {
                "enabled": True, "min_coins": 3, "window_sec": 60, "quiet_sec": 0.05, "max_hold_sec": 0.2}})
            router.notifier = notifier
            router.feature_provider = lambda symbol, direction: {"qv24": 1e7}
            routes = [router.route_discovery(_row(f"C{i}USDT", "down", triggers=("T1",), runup=-6.0)) for i in range(4)]
            self.assertFalse(any(r.send for r in routes))
            self.assertEqual(routes[0].reason, "direction_muted:t1_ring")
            self.assertEqual(routes[2].reason, "market_burst:direction_muted:t1_ring")
            await asyncio.sleep(0.4)
            self.assertEqual(notifier.notify_text.await_count, 1)
            message = notifier.notify_text.await_args.args[0]
            # The two coins held back before the burst started are listed too.
            self.assertIn("市场集体急跌 | 4 个币同时异动", message)
            self.assertIn("• C0 |", message)

    async def test_held_pushes_below_the_burst_threshold_send_nothing(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            notifier = SimpleNamespace(notify_text=AsyncMock(return_value=True))
            router = PushRouter({"enabled": True, "runtime_dir": tmp, "muted_directions": ["down"], "burst": {
                "enabled": True, "min_coins": 3, "window_sec": 60, "quiet_sec": 0.05, "max_hold_sec": 0.2}})
            router.notifier = notifier
            for i in range(2):
                router.route_discovery(_row(f"C{i}USDT", "down", triggers=("T1",)))
            await asyncio.sleep(0.3)
            self.assertEqual(notifier.notify_text.await_count, 0)


if __name__ == "__main__":
    unittest.main()
