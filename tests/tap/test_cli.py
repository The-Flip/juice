"""Tests for the tap CLI's guards -- the parts that refuse -- and `tap alias`."""

from __future__ import annotations

import pytest
from click.testing import CliRunner

from tap.cli import cli
from tests.tap.fakes import FakeDevice


class TestBench:
    def test_bench_refuses_a_live_buffer_dir(self, tmp_path):
        """`tap bench --buffer-dir <live dir>` used to write `BENCH0000...`
        outlets into the one devices table the roster is read from, and from
        then on every roster frame carried a dozen fake strips."""
        (tmp_path / "meta.sqlite").write_bytes(b"")
        result = CliRunner().invoke(cli, ["bench", "--buffer-dir", str(tmp_path), "--ticks", "1"])
        assert result.exit_code == 2, result.output
        assert "live buffer" in result.output
        assert not list(tmp_path.glob("readings-*.sqlite"))

    def test_bench_runs_in_an_empty_dir(self, tmp_path):
        result = CliRunner().invoke(
            cli, ["bench", "--buffer-dir", str(tmp_path / "b"), "--ticks", "2", "--devices", "1"]
        )
        assert result.exit_code == 0, result.output
        assert "rows written" in result.output


class TestAlias:
    @pytest.fixture
    def device(self, tmp_path, monkeypatch):
        """A strip on the end of `tap alias`, and no tap.toml to find."""
        monkeypatch.chdir(tmp_path)
        device = FakeDevice(device_id="STRIP", host="10.0.0.9", outlets=3)
        monkeypatch.setattr("tap.poller.build_device", lambda _spec, _config: device)
        return device

    def test_writes_the_label_and_reads_it_back(self, device):
        result = CliRunner().invoke(
            cli, ["alias", "10.0.0.9:STRIP01", "Blackout - M0013", "--family", "iot"]
        )
        assert result.exit_code == 0, result.output
        assert device.alias_calls == [("STRIP01", "Blackout - M0013")]
        assert "10.0.0.9:STRIP01 -> 'Blackout - M0013'" in result.output
        assert "reads back 'Blackout - M0013' (16 characters)" in result.output

    def test_says_so_when_the_strip_kept_less_than_it_was_given(self, device):
        """How the longest label is found: write a long one and see what stays."""
        device.label_max = 10
        result = CliRunner().invoke(
            cli, ["alias", "10.0.0.9:STRIP01", "Blackout - M0013", "--family", "iot"]
        )
        assert result.exit_code == 0, result.output
        assert "reads back 'Blackout -' (10 characters), not what was written" in result.output

    def test_a_label_the_strip_refuses_is_one_line_not_a_traceback(self, device, monkeypatch):
        from tap.errors import TapError

        async def refuse(child_id, alias):
            raise TapError("10.0.0.9: label refused: err_code -41 (string is too long)")

        monkeypatch.setattr(device, "set_alias", refuse)
        result = CliRunner().invoke(cli, ["alias", "10.0.0.9:STRIP01", "x" * 40, "--family", "iot"])
        assert result.exit_code == 1
        assert "Error: 10.0.0.9: label refused: err_code -41 (string is too long)" in result.output
        assert not isinstance(result.exception, TapError), "click handled it"

    def test_an_outlet_the_strip_does_not_have_is_an_error(self, device):
        result = CliRunner().invoke(cli, ["alias", "10.0.0.9:NOPE", "Unused", "--family", "iot"])
        assert result.exit_code != 0
        assert "no outlet NOPE" in result.output
