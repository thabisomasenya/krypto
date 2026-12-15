"""Entry point: run every configured source concurrently into one Kafka topic.

python -m producer.main
"""

from __future__ import annotations

import asyncio
import logging
import signal

from .config import Settings
from .kafka_sink import KafkaSink
from .sources import binance, coingecko, synthetic

log = logging.getLogger("producer")
SOURCES = {"binance": binance.stream, "coingecko": coingecko.stream, "synthetic": synthetic.stream}


async def run_source(name: str, settings: Settings, sink: KafkaSink) -> None:
    """Run one source forever, reconnecting with capped exponential backoff."""
    backoff = 1.0
    while True:
        try:
            async for tick in SOURCES[name](settings):
                sink.send(tick)
                backoff = 1.0
            log.warning("%s stream ended; reconnecting", name)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # network errors, HTTP errors, closed sockets
            log.warning("%s failed (%s: %s); retrying in %.0fs", name, type(exc).__name__, exc, backoff)
        await asyncio.sleep(backoff)
        backoff = min(backoff * 2, 60)


async def report_stats(sink: KafkaSink, interval: float) -> None:
    while True:
        await asyncio.sleep(interval)
        log.info("Sent so far: %s; delivery failures: %d", dict(sink.sent), sink.failed)


async def main_async() -> None:
    settings = Settings.from_env()
    sink = KafkaSink(settings.kafka_bootstrap, settings.kafka_topic)
    await asyncio.to_thread(sink.ensure_topic, settings.kafka_partitions)
    log.info("Streaming %s from %s into topic %s", settings.assets, settings.sources, settings.kafka_topic)

    tasks = [asyncio.create_task(run_source(s, settings, sink), name=s) for s in settings.sources]
    tasks.append(asyncio.create_task(report_stats(sink, settings.stats_interval_seconds)))

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    await stop.wait()

    log.info("Shutting down")
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    remaining = sink.flush()
    log.info("Flushed; %d message(s) left undelivered", remaining)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    asyncio.run(main_async())


if __name__ == "__main__":
    main()
