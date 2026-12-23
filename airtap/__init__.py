"""`airtap` — a standalone LAN collector for Qingping air-monitor data.

`airtap` reads the museum's Qingping air monitors over SSH on the local network
once a minute, buffers every reading to disk, and ships the fields juice already
stores to juice over HTTPS. It is the air-side sibling of `tap` (which does the
same job for Kasa power strips), and it replaced juice's Qingping *cloud* poll:
the monitors keep reporting to their own local SQLite database even when the
cloud path is dead, and they expose live sensor values over sysfs, so the LAN is
a strictly better source than the cloud.

**`airtap` imports nothing from `juice.*`, and must not.** It knows about air
monitors, sensor values and how to hand them to a server. It does not know what
a room, a dashboard panel or a retention policy is. The coupling surface is the
small JSON body it POSTs (`airtap.readings`), duplicated on the server side
rather than shared. `tests/airtap/test_isolation.py` enforces the import rule;
it is an invariant, not a convention — airtap is meant to deploy to an edge box
(bumper) without juice's dependencies.

Two cadences, because the hardware has two. The directly-read sysfs sensors
(temperature, humidity, PM, light, noise) update every minute; CO₂, tVOC and
battery only land in the device's database every ~15 minutes, so those are
carried forward from the latest database row between its updates. Temperature
and humidity read ~2 °C/%RH off the firmware-calibrated values, so airtap learns
a per-device offset from the database and applies it — see `airtap.readings`.
"""

__version__ = "0.1.0"
