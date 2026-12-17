"""Validated Korean LX3 HEV calendar, receive-only; see docs/LX3_CAN_TIME.md."""
from datetime import datetime, timedelta, timezone

MESSAGE = 'LX3_LOCAL_TIME'
MAX_AGE_NS = 2_500_000_000
KST = timezone(timedelta(hours=9))


def calendar_millis(signals):
  try:
    year = int(signals['YEAR'])
    if not 0 <= year <= 99:
      return 0
    stamp = datetime(2000 + year, int(signals['MONTH']), int(signals['DATE']),
                     int(signals['HOURS']), int(signals['MINUTES']), int(signals['SECONDS']), tzinfo=KST)
    return int(stamp.timestamp() * 1000)
  except (KeyError, TypeError, ValueError, OverflowError):
    return 0


class Lx3Clock:
  """Require progressing frames; cached, frozen or discontinuous calendars expire."""
  def __init__(self):
    self.reset()

  def reset(self):
    self.received_ns = 0
    self.changed_ns = 0
    self.millis = 0
    self.advances = 0

  def update(self, signals, received_ns, now_ns):
    if received_ns <= 0 or not 0 <= now_ns - received_ns <= MAX_AGE_NS:
      self.reset()
      return 0
    if received_ns != self.received_ns:
      millis = calendar_millis(signals)
      if not millis:
        self.reset()
        return 0
      if self.received_ns:
        elapsed = (received_ns - self.received_ns) / 1e9
        advance = (millis - self.millis) / 1000
        if elapsed <= 0 or elapsed > 2.5 or advance < 0 or abs(advance - elapsed) > 1.5:
          self.reset()
      if not self.received_ns or millis != self.millis:
        if self.received_ns:
          self.advances = min(2, self.advances + 1)
        self.changed_ns = received_ns
      self.received_ns, self.millis = received_ns, millis
    if now_ns - self.changed_ns > MAX_AGE_NS:
      self.reset()
      return 0
    # Owner-confirmed Korea-only vehicle: timezone is fixed, independent of
    # absent country-code messages and potentially frozen UTC snapshots.
    # Repeated calendar frames carry whole seconds. Interpolate only
    # inside that second; never advance past an observed second on our own.
    fraction_ms = min(999, (now_ns - self.changed_ns) // 1_000_000)
    return self.millis + fraction_ms if self.advances >= 2 else 0


# Persist a lower bound, never assume how long the unpowered unit was off.
# File I/O runs at boot and on the first verified network sync only.
class NetworkClock:
  def __init__(self, path=None):
    from pathlib import Path
    self.path = Path(path or "/data/lx3-network-time-v1")
    self.saved = False
    self.floor = 0
    try:
      with self.path.open("rb") as f:
        raw = f.read(16)
      if len(raw) == 10 and raw.isdigit() and 1735689600 <= int(raw) < 2051222400:
        self.floor = int(raw)
    except OSError:
      pass

  def save(self, now):
    if self.saved or not 1735689600 <= now < 2051222400 or now <= self.floor:
      return
    self.saved = True
    tmp = self.path.with_suffix(".tmp")
    try:
      tmp.write_text(str(int(now)), encoding="ascii")
      tmp.replace(self.path)
      self.floor = int(now)
    except OSError:
      pass

  def accepts(self, now):
    return 1735689600 <= now < 2051222400 and now >= self.floor - 120


def display_time(sm, now_ns, wall, valid, memory):
  """Display-only KST fallback. Never set the OS clock from moving vehicle data."""
  import time
  if valid and memory.accepts(wall):
    return time.gmtime(wall + 9 * 3600)
  if not sm.valid["carState"] or not 0 <= now_ns - sm.logMonoTime["carState"] < 500_000_000:
    return None
  cs = sm["carState"]
  if not cs.canValid or cs.canTimeout or not memory.accepts(cs.datetime / 1000):
    return None
  return time.gmtime(cs.datetime / 1000 + 9 * 3600)
