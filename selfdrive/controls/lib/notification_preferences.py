"""Notification preferences and presentation of informational alerts."""
from dataclasses import dataclass
import json
import math
import os
from pathlib import Path
import threading
import uuid

from openpilot.selfdrive.controls.lib.approach_comfort import DrivingPreferences

KEY = 'NotificationBorderPulse'
_LOCK = threading.RLock()


class NotificationPreferences:
  def __init__(self, path='/data/community/notification_preferences.json'):
    self.path = Path(path)

  def read(self):
    try:
      if self.path.is_symlink() or not 0 < self.path.stat().st_size <= 1024:
        raise ValueError('invalid notification preferences')
      row = json.loads(self.path.read_text(encoding='utf8'))
      if (not isinstance(row, dict) or set(row) != {'schema', 'border'} or
          type(row['schema']) is not int or row['schema'] != 1 or
          type(row['border']) is not int or row['border'] not in (0, 1)):
        raise ValueError('invalid notification preferences')
      return row['border']
    except (OSError, ValueError, TypeError):
      return 1

  def set(self, value):
    if type(value) is not int or value not in (0, 1):
      raise ValueError('border must be 0 or 1')
    with _LOCK:
      if self.path.is_symlink():
        raise ValueError('notification preferences must not be a symlink')
      self.path.parent.mkdir(parents=True, exist_ok=True)
      temporary = self.path.with_name(self.path.name+'.'+uuid.uuid4().hex+'.tmp')
      try:
        with temporary.open('x', encoding='utf8') as stream:
          json.dump({'schema': 1, 'border': value}, stream)
          stream.flush()
          os.fsync(stream.fileno())
        os.replace(temporary, self.path)
        if os.name == 'posix':
          fd = os.open(self.path.parent, os.O_RDONLY | os.O_DIRECTORY)
          try:
            os.fsync(fd)
          finally:
            os.close(fd)
      finally:
        temporary.unlink(missing_ok=True)
    return value


def border_pulse(critical, notification, enabled, now):
  """Critical visual emphasis is unconditional; optional alerts obey preference.

  One flash per second. No alert text, alert state, audio or CAN modification.
  """
  if not (critical or (notification and enabled)) or not math.isfinite(now) or now < 0:
    return None
  if now % 1.0 >= 0.5:
    return None
  return (201, 34, 49, 255) if critical else (218, 111, 37, 255)


class BorderPulse:
  """Anchor pulses to onset; short optional alerts get one half-second flash."""
  def __init__(self):
    self.token = None
    self.started = None
    self.until = 0.0
    self.critical_started = None

  def update(self, critical, token, enabled, now):
    if not math.isfinite(now) or now < 0:
      self.__init__()
      return None
    if critical:
      self.token, self.started, self.until = None, None, 0.0
      if self.critical_started is None:
        self.critical_started = now
      return border_pulse(True, False, True, now-self.critical_started)
    self.critical_started = None
    if not enabled:
      self.token, self.started, self.until = None, None, 0.0
      return None
    if token is not None and token != self.token:
      self.started, self.until = now, now+0.5
    self.token = token
    if self.started is None or (token is None and now >= self.until):
      self.started = None
      return None
    return border_pulse(False, True, True, now-self.started)


class TrafficHapticPreferences(DrivingPreferences):
  """Notification options have their own store, independent of driving profiles."""
  DEFINITIONS = {'TrafficHapticMode': (0, 2, 0), 'TrafficHapticPulses': (1, 3, 2)}

  def __init__(self, path='/data/community/traffic_haptic_preferences.json'):
    super().__init__(path)


@dataclass(frozen=True)
class SignalObservation:
  source: str
  stamp: float
  position: tuple[float, float]
  lamp: str

  def same_target(self, other):
    # Camera coordinates are normalized, navigation coordinates are degrees.
    tolerance = 0.07 if self.source == 'detect' else 0.00005
    return self.source == other.source and all(abs(a-b) <= tolerance for a, b in zip(self.position, other.position))


class TrafficSignalNotice:
  """Confirm reported lamp transitions independently of the stop planner."""
  DETECTOR_LABELS = {'Red Light': 'red', 'Yellow Light': 'yellow', 'Green Light': 'green', 'Left turn': 'left'}
  LAMPS = frozenset(('green', 'red', 'left', 'right', 'uturn', 'yellow'))
  ALERTS = ('trafficSignGreen', 'trafficSignChanged')

  def __init__(self, memory, preferences, params):
    self.memory = memory
    self.preferences = preferences
    self.params = params
    self.mode = None
    self.enabled = False
    self.next_poll = self.next_preferences = 0.0
    self.command_index = None
    self.camera = self.previous = None
    self.stable = None
    self.candidate_since = 0.0
    self.notice = 'none'
    self.hold_until = 0.0

  def _reset_track(self):
    self.previous = self.stable = None
    self.hold_until = 0.0

  def _detector(self, msg, stamp, now):
    if msg is None or not 0 <= now - stamp <= 0.6:
      self.camera = None
    elif self.command_index != msg.carrotCmdIndex:
      if self.command_index is not None and msg.carrotCmdIndex < self.command_index:
        self._reset_track()
      self.command_index = msg.carrotCmdIndex
      if msg.carrotCmd == 'DETECT':
        self.camera = None
        try:
          label, x, y, confidence = (v.strip() for v in msg.carrotArg.split(','))
          x, y, confidence = float(x), float(y), float(confidence)
          if label in self.DETECTOR_LABELS and 0 <= x <= 1 and 0 <= y <= 1 and 0.6 <= confidence <= 1:
            self.camera = SignalObservation('detect', stamp, (x, y), self.DETECTOR_LABELS[label])
        except (TypeError, ValueError):
          pass
    if self.camera and 0 <= now - self.camera.stamp <= 0.6:
      return self.camera
    return None

  def _navigation(self, now):
    try:
      raw = self.memory.get('TrafficLight')
      if not raw or len(raw) > 2048:
        return None
      data = json.loads(raw)
      stamp, lat, lon = (float(data[k]) for k in ('ts', 'lat', 'lon'))
      age = now - stamp
      if (0 <= age <= 2.5 and float(data['remain']) > age and 0 <= float(data['distance']) <= 120 and
          -90 < lat < 90 and -180 < lon < 180 and (lat, lon) != (0, 0) and data['lamp'] in self.LAMPS):
        return SignalObservation('nav', stamp, (lat, lon), data['lamp'])
    except (OSError, ValueError, TypeError, KeyError, OverflowError):
      pass
    return None

  def _observe(self, sample, stopped):
    if sample is None:
      self._reset_track()
      return
    previous = self.previous
    if previous is None or not sample.same_target(previous) or sample.stamp < previous.stamp or (
        sample.stamp - previous.stamp > (0.6 if sample.source == 'detect' else 2.5)):
      self._reset_track()
      previous = None
    elif sample.stamp == previous.stamp:
      return
    self.previous = sample
    if previous is None or previous.lamp != sample.lamp:
      self.candidate_since = sample.stamp
      return
    if self.stable == sample.lamp or sample.stamp - self.candidate_since < 0.14:
      return
    old, self.stable = self.stable, sample.lamp
    if old is not None and (self.mode == 0 or
        (self.mode == 1 and 'green' in (old, sample.lamp)) or
        (self.mode == 2 and stopped and old == 'red' and sample.lamp == 'green')):
      return 'trafficSignGreen' if sample.lamp == 'green' else 'trafficSignChanged'

  def update(self, now, msg, stamp, original, *, eligible, stopped):
    # Only carControl's notification token is selected here. selfdriveState's
    # original alert remains the source of display and speaker notifications.
    alert = str(original)
    other = alert not in ('none', *self.ALERTS)
    if not eligible or other:
      self._reset_track()
      return original if other else 'none'
    if now >= self.next_preferences:
      self.next_preferences = now + 0.5
      mode = self.preferences.read()['TrafficHapticMode']
      enabled = self.params.get_bool('C3xLiteHapticNotifications') and self.params.get_bool('C3xLiteHapticTraffic')
      if mode != self.mode or enabled != self.enabled:
        self.mode, self.enabled = mode, enabled
        self._reset_track()
    if not self.enabled:
      return 'none'
    if now >= self.next_poll:
      self.next_poll = now + 0.05
      sample = self._detector(msg, stamp, now) or self._navigation(now)
      notice = self._observe(sample, stopped)
      if notice:
        self.notice = notice
        self.hold_until = now + 0.16
    return self.notice if now < self.hold_until else 'none'

  def for_car_control(self, sm, command, car_state, now):
    state = sm['selfdriveState']
    return self.update(
      now, sm['carrotMan'] if sm.valid['carrotMan'] else None, sm.logMonoTime['carrotMan'] * 1e-9,
      state.alertSound,
      eligible=((command.latActive or command.longActive) and car_state.canValid and not car_state.canTimeout and
                not (car_state.leftBlinker or car_state.rightBlinker) and str(state.alertStatus) == 'normal' and
                str(command.hudControl.visualAlert) == 'none'),
      stopped=car_state.standstill and abs(car_state.vEgo) < 0.1)
