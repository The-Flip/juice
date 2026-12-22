"""The `airtap` command line.

Conventions borrowed from `tap`/juice: heavy imports inside command bodies,
`envvar=` on options, long-running commands as a nested `async def _run()`
finished with `asyncio.run`. This is the only module in `airtap` that prints.
"""

from __future__ import annotations

import asyncio
import logging
import logging.handlers
import sys

import click

from airtap import __version__
from airtap.config import Config, ConfigError, load


def _setup_logging(cfg: Config) -> None:
    root = logging.getLogger()
    root.setLevel(cfg.log_level)
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s")
    stream = logging.StreamHandler(sys.stderr)
    stream.setFormatter(fmt)
    root.addHandler(stream)
    if cfg.log_dir:
        cfg.log_dir.mkdir(parents=True, exist_ok=True)
        fileh = logging.handlers.TimedRotatingFileHandler(
            cfg.log_dir / "airtap.log",
            when="midnight",
            utc=True,
            backupCount=cfg.log_retention_days,
        )
        fileh.setFormatter(fmt)
        root.addHandler(fileh)


def _load(path: str | None) -> Config:
    try:
        return load(path)
    except ConfigError as exc:
        raise click.ClickException(str(exc)) from None


@click.group()
@click.version_option(__version__)
@click.option("--config", "config_path", default=None, help="Path to airtap.toml.")
@click.pass_context
def cli(ctx: click.Context, config_path: str | None) -> None:
    """Collect Qingping air-monitor data over the LAN and ship it to juice."""
    ctx.obj = {"config": config_path}


@cli.command()
@click.pass_context
def run(ctx: click.Context) -> None:
    """Read every configured monitor once a minute and upload to juice."""
    from airtap.buffer import Buffer
    from airtap.collector import Collector
    from airtap.device import Device
    from airtap.uplink import Uplink

    cfg = _load(ctx.obj["config"])
    _setup_logging(cfg)
    log = logging.getLogger("airtap")
    log.info(
        "airtap %s starting: %d monitor(s), buffer %s",
        __version__,
        len(cfg.devices),
        cfg.buffer_path,
    )
    if not cfg.ssh.password:
        log.warning("No ssh password configured (AIR_SSH_PASSWORD); reads will fail")

    async def _run() -> None:
        buffer = Buffer(cfg.buffer_path)
        state_dir = cfg.buffer_path.parent / "ssh"
        devices = [Device(spec, cfg.ssh, state_dir) for spec in cfg.devices]
        collector = Collector(cfg, buffer, devices)
        uplink = Uplink(cfg.uplink, buffer)
        try:
            async with asyncio.TaskGroup() as tg:
                tg.create_task(collector.run(), name="collector")
                tg.create_task(uplink.run(cfg.poll_seconds), name="uplink")
        finally:
            buffer.close()

    try:
        asyncio.run(_run())
    except KeyboardInterrupt:
        log.info("airtap stopped")


@cli.command()
@click.argument("ip")
@click.option("--mac", default="probe", help="MAC/label for the probed device.")
@click.pass_context
def probe(ctx: click.Context, ip: str, mac: str) -> None:
    """Read one monitor once and print what it returned (operator diagnostic)."""
    from airtap.config import DeviceSpec
    from airtap.device import Device, SSHError
    from airtap.readings import Offset, learn_offset, parse_gather, to_juice_row

    cfg = _load(ctx.obj["config"])
    _setup_logging(cfg)

    async def _run() -> int:
        spec = DeviceSpec(ip=ip, mac=mac.upper(), name=mac)
        dev = Device(spec, cfg.ssh, cfg.buffer_path.parent / "ssh")
        try:
            text = await dev.gather()
        except SSHError as exc:
            raise click.ClickException(str(exc)) from None
        finally:
            await dev.close()
        import datetime

        r = parse_gather(datetime.datetime.now(datetime.UTC), spec.mac, text)
        offset = learn_offset(r) or Offset()
        click.echo(f"device {ip}")
        click.echo(f"  sysfs temp/humidity : {r.temp_raw} / {r.humidity_raw}")
        click.echo(f"  db    temp/humidity : {r.db_temperature} / {r.db_humidity}")
        click.echo(f"  learned offset      : {offset.temperature} / {offset.humidity}")
        click.echo(f"  pm1/2.5/10          : {r.pm1} / {r.pm25} / {r.pm10}")
        click.echo(f"  light / noise       : {r.light} / {r.noise}")
        click.echo(f"  co2 raw / db        : {r.co2_raw} / {r.db_co2}")
        click.echo(f"  voc raw / db tvoc   : {r.voc_raw} / {r.db_tvoc}")
        click.echo(f"  battery / db_ts     : {r.db_battery} / {r.db_ts}")
        click.echo(f"  -> juice row        : {to_juice_row(r, offset)}")
        return 0

    raise SystemExit(asyncio.run(_run()))


if __name__ == "__main__":
    cli()
