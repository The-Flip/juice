# Power graphs

A game page shows what the game draws; a strip page shows what each outlet
draws, stacked to the strip's total. They replace the old pages' graphs
(`/old/machine/…`). Built in four steps: the per-minute table, the history
API, the game graph, the strip graph.

Everything below was settled in a throwaway prototype on a production backup
(`prototype/power-graphs/` on the local branch `proto/power-graphs`).

## What was asked for

1. A game page has a power graph. A strip page has a stacked graph of each
   outlet and the total.
2. It opens on the recent past and updates as readings arrive.
3. History is easy to rummage through, on a desktop and on a phone.

Nearly always (95%) it is opened to see **the number now**. The rest of the
design follows from that.

## Decided (December 2026)

**Both graphs**

1. **Everything but the graph is beneath it.** One row: the time on the left,
   the watts on the right, and the "•••" button and the Live button spaced
   evenly between. No controls above, no tooltip over the drawing.
2. **"•••" opens every other control**: how long a stretch to show, earlier and
   later, a date, and a bar for each day. Too many controls was the complaint
   about the first version.
3. **One pixel is one second to begin with**, so each new reading visibly
   arrives. A phone then shows about six minutes, a desktop about twenty. The
   original request said an hour; trying it changed that.
4. **The row always states one moment**: now while Live, or the one pointed at.
   A tapped moment stays put while time passes.
5. **The Live light goes out** while an older moment is being read. Tapping
   Live returns to now; tapping it again returns to one pixel a second.

**A game's graph**

6. **Power events are on it**: a line at the moment, its words turned 90°
   ("rebooted by william").
7. **A solid bar along the bottom few pixels** shows the status (playing,
   attract, off, …) in the status colours.
8. **Visitors get the graph and the bar, not the events**, which name people.

**A strip's graph**

9. **The scale reaches 1900 W** even when the strip draws less, so a strip near
   its limit looks near its limit and two strips can be compared by eye. It
   grows if the draw does.
10. **No status bars and no events.** Six of each is noise. The statuses stay
    in the list of outlets under it, which takes the stack's colours and
    follows the moment being read.

**Accepted limits**

11. Before the per-minute table begins (about 21 September 2026) there are only
    hourly figures, and no status bar. Nothing is shown from before July 2026:
    those readings can't be trusted.
12. This doesn't replace the old pages for usage, cost, air or play hours.

## Why a row a minute

juice keeps raw readings for 90 days, at one a second. Reading them for one
strip took 0.16 s for a day, 1.1 s for 7 days and 5.1 s for 30. From a row a
minute, 21 days took 0.01 s and everything since July 0.05 s.

`minute_power` (`juice/minutes.py`) has the average, the peak and the status of
each outlet for each minute, and is never pruned. About 75,000 rows a day.

- **The peak is kept** because an average hides the surge a graph is often
  opened to find.
- **The status is stored**, not worked out when asked: classifying is the slow
  part (a few seconds for a day of the whole floor).
- **It isn't rewritten by a later calibration.** It records what juice thought,
  as play hours are rebuilt but the floor's history never was. Each minute is
  classified from the hour of readings before it, as the floor is, so where a
  pass happened to start makes no difference. The one exception: readings that
  arrive late (a tap catching up) rewrite the minutes they fall in, classified
  with the calibration of that moment. Keeping every minute's calibration to
  avoid that wasn't worth it for a change that lands within hours of the
  original.
- **The first fill is done at night**, six hours of readings a minute. Until it
  reaches the oldest reading, nothing is pruned.

## Where the numbers come from

`GET /api/v2/machines/{asset_id}/power` and `GET /api/v2/strips/{device_id}/power`
(`api_v2.md` §7, `juice/power_history.py`) answer a stretch in buckets of a
chosen size: raw readings under a minute, `minute_power` above, and hourly
totals before the minutes begin. On a copy of production with 90 days of
minutes, every request a graph makes took under 0.3 s.

## What the prototype taught us

**The library is ECharts**, not Recharts. The prototype needed pinch, drag and
flick on a phone, stacking, and thousands of points.

| | Compressed | |
|---|---|---|
| ECharts | 188 kB | Does all of it. Loaded only when a graph is shown |
| Recharts | 135 kB | Draws SVG. Has pinch and drag code but no public way found to enable it |
| Lightweight Charts | 55 kB | No stacking; requires an attribution |
| uPlot | 23 kB | Its author rules out stacking and built-in dragging |

**Handle touch ourselves.**

- ECharts' own pinch zooms 10% per event, however far the fingers moved. It
  also ignores `touchcancel`, so after the page scrolls it believes a finger is
  still down and the graph sticks to it.
- What works: our own listeners in the capture phase, `touch-action: pan-y` so
  the page still scrolls, the moment under the fingers kept under them, and a
  flick that coasts. `preventDefault` on a tap, or the browser follows it with
  a pretend mouse click that moves the cursor again.

**Draw the status bar, the events and the cursor on a canvas over the chart**,
from its `rendered` event. Drawn at any other time they trail it by a frame
while dragging.

**Live edge.** The outlets of a strip don't report at the same instant. Hold
the newest 1–3 seconds until all have, or the stack's right edge is ragged.

**Long stretches.** Past three weeks use whole-day averages, or the nights turn
the graph into a solid block. They include the closed hours, so they look low,
and the row has to say they are averages.

**Event labels.** Within 15 pixels they share one ("…, and 2 more"). Past three
days they are hidden. A reboot's off and on are one event, and so is All on or
All off.

## What building it in the app taught us

**The stream says only what changed.** `reading_tick` carries a game only
when its status or draw moves, so a game drawing a steady 220 W is heard once,
then never again. The graph counts the floor's current reading as heard at the
moment of each read, and holds the last one heard until the next. Without that
a steady game's graph ended in "no reading" a minute and a half after it was
opened (the server holds a reading 90 s).

**A dropped stream holds nothing.** While the stream is down the graph holds the
last reading only until the last tick, and back up it reads the stretch it
missed before holding anything past it, or a gap would be filled with a value
nobody measured.

**Its own chunk.** ECharts and the graph load only on a page that shows one (a
177 kB compressed chunk); the rest of the app grew by 1 kB. A chunk that fails
to load, as in a tab left open across a deploy, says so in place of the graph.
The controls are disabled until that code has loaded, so a quick tap isn't
lost.

**Keyboard and screen reader.** The drawing is a canvas, which neither can
use. In front of it is a real range input through time: arrows move it, plus
and minus zoom, and it says the time and watts showing.

**Unit tests don't draw it.** jsdom has no canvas or `ResizeObserver`, so the
screens' tests stand the graph in with an empty region (`src/test-setup.ts`).
Its arithmetic is in `src/domain/power.ts`, tested on its own, and what a
person sees and does with it is in `e2e/power.spec.ts`.

**What the stream adds is redone every second, so it stays small.** A read
in the past is never extended; a live graph reads again once the stream has
added half a view to it. Without that a page left live all day rebuilt hours
of buckets every second, and a past day pinched in to seconds built millions.

**One read at a time, and a failed one waits.** A live graph moves every
second; a newer read replaced a slow one before it could fail, so a failure
never showed and the server was asked again every second. Now a read at a
step finishes, and a failed one is tried again after 2 s, 4, 8, up to 30,
saying so meanwhile. A read the server never answers fails after 20 s, and
one that lands checks the view again, since it may have moved past what was
asked for. Events that can't be read say so too, rather than look
like nothing was done.

**The server's clock.** The buckets are in the server's time and the stream's
readings arrive in the browser's; a phone a few seconds out would put the live
edge in the wrong bucket. The graph keeps the server's time, by how far apart
the two were at the last read.

## Decided after trying it on a phone (December 20)

- **The scale refits on zooming out, and holds on zooming in or dragging.**
  Refitting on every move made it jump about while zooming. It still grows
  when a drag brings in a peak above the top, so the line never runs off it.
  A span or a day refits, once its read lands. **Live never changes the
  scale**: neither pressing it nor time passing, except to keep the line on
  the graph.
- **A gap between the plot and the status bar** (4 px), or a game drawing
  0 W merges into a black Off bar.

## The strip graph (December 20)

- **One drawing for both.** A game's graph is one lane; a strip's is one per
  outlet, stacked by outlet number with outlet 1 on top, as it is at the top
  of the outlet list beneath (decided after trying it on a phone), and the
  total on top in the ink. A
  hairline of the page between outlets keeps their colours apart.
- **Colours follow the outlet number**, never its place in a list
  (`outletColour`): the dataviz skill's six validated categorical slots,
  `--series-1`…`--series-6`. Four are under 3:1 against white, so the outlet
  list beside the graph is their labels: each row has its colour as a bar at
  its edge (a bar, so it is never taken for the status square) and its watts.
- **The list follows the graph.** Live, a row shows the outlet now, as
  before. At a moment pointed at, its watts then, marked "then", and they add
  up to the total beneath the graph; otherwise its average over what is in
  view, marked "average". Its status stays the one now: a strip's history
  has none.
- **Its scale holds as a game's does**, with 1900 W as its floor: Live,
  zooming in and dragging never shrink it, or a strip near 1.9 kW would flip
  between scales as play spikes.
- **Live, without a stream for every outlet.** The stream carries games, so
  outlets with a game follow it; an outlet with no game holds its last
  reading, and a live strip reads again every 15 s, or every bucket when
  that is longer.
- **No graph for a plug with no meter**: there is nothing to draw.
