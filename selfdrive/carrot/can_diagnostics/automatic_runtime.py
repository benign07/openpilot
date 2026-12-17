"""Worker-owned read-only msgq subscriptions, independent of HUD connections."""
import hashlib
import importlib
import json
import math
from bisect import bisect_left
from itertools import islice
from pathlib import Path
import shutil
import threading
import time
from collections import deque

from .automatic import AutoRecorder, ChunkStore, PriorityCapsuleWriter

FIELDS = {
  'deviceState': ('started', 'startedMonoTime', 'cpuTempC', 'gpuTempC', 'memoryTempC', 'pmicTempC',
                  'maxTempC', 'thermalStatus', 'cpuUsagePercent', 'gpuUsagePercent',
                  'memoryUsagePercent', 'fanSpeedPercentDesired', 'powerDrawW', 'somPowerDrawW'),
  'carState': ('vEgo', 'aEgo', 'standstill', 'gearShifter', 'canValid', 'canTimeout', 'brakePressed',
               'vCruise', 'softHoldActive',
               'gasPressed', 'steeringPressed', 'steeringAngleDeg', 'steeringRateDeg', 'steeringTorque', 'leftBlinker',
               'rightBlinker', 'leftBlindspot', 'rightBlindspot', 'cruiseState', 'latEnabled',
               'steerFaultTemporary', 'steerFaultPermanent', 'buttonEvents', 'lx3Authority', 'lx3SteeringLimited',
               'leftLaneLine', 'rightLaneLine'),
  'carControl': ('enabled', 'latActive', 'longActive', 'actuators', 'lx3Authority',
                 'manualSteeringScale', 'manualSteeringResume', 'hudControl'),
  'carOutput': ('actuatorsOutput',),
  'modelV2': ('frameId', 'timestampEof', 'meta', 'laneLineProbs', 'laneLineStds'),
  'selfdriveState': ('enabled', 'active', 'state', 'alertText1', 'alertText2', 'alertType', 'alertSound', 'lx3LongRequest', 'lx3LongRefused', 'lx3RefuseAfterSequence'),
  'controlsState': ('longControlState', 'forceDecel', 'curvature', 'desiredCurvature'),
  'radarState': ('leadOne', 'leadTwo', 'mdMonoTime', 'radarErrors', 'errors', 'leadsLeft', 'leadsRight', 'leadsCutIn'),
  'longitudinalPlan': ('hasLead', 'longitudinalPlanSource', 'fcw', 'shouldStop', 'speeds', 'accels',
                       'aTarget', 'vTargetNow', 'jTargetNow', 'modelMonoTime', 'cruiseTarget',
                       'jerks', 'tFollow', 'desiredDistance', 'myDrivingMode'),
  'carrotMan': ('leftSec', 'desiredSpeed'),
}
# These installed publishers use Python cereal.messaging.new_message,
# including modeld.py. This tags the envelope, not timestamps inside payloads.
SERVICE_CLOCKS = {name: 'monotonic' for name in FIELDS}
PARAMS = ('MyDrivingMode', 'MyDrivingModeAuto', 'LongitudinalPersonality', 'TFollowGap1', 'TFollowGap2',
          'TFollowGap3', 'TFollowGap4', 'LaneChangeNeedTorque', 'AlwaysLateral', 'TurnSpeedControlMode',
          'ModelTurnSpeedFactor', 'AutoNaviSpeedCtrlMode', 'EnableRadarTracks', 'EnableCornerRadar',
          'HardwareC3xLite', 'DisableDM', 'SoundVolumeAdjust', 'C3xLiteBuzzerMute', 'C3xLiteHapticNotifications',
          'CanfdDebug', 'HapticFeedbackWhenSpeedCamera', 'HDPuse',
          'ApproachComfortEnabled', 'ApproachCoastStrength', 'ApproachBrakeMargin', 'ApproachStopSmooth',
          'ApproachTrafficCalm', 'ApproachFlexibleGap', 'ApproachFlexibleGapMin',
          'EnableSpeedTF', 'TFollowDecelBoost', 'DynamicTFollow', 'DynamicTFollowLC', 'StopDistanceCarrot', 'ManualSteerWithBlinker',
          'CruiseStartCurrentSpeed')
PARAMS += tuple('CruiseMaxVals'+str(i) for i in range(7)) + (
  'AChangeCostStarting', 'CruiseEcoControl', 'LongActuatorDelay', 'VEgoStopping', 'StoppingAccel',
  'LongTuningKpV', 'LongTuningKiV', 'LongTuningKf')
PARAMS += ('C3xLiteHapticEngage','C3xLiteHapticTraffic','C3xLiteHapticLaneChange',
  'C3xLiteHapticStopping','C3xLiteHapticNavigation','C3xLiteHapticReverse','C3xLiteHapticPattern')
PARAMS += ('UseLaneLineSpeed', 'UseLaneLineCurveSpeed', 'PathOffset', 'AdjustLaneOffset',
           'LatMpcInputOffset', 'LaneLineCheck')
PARAMS += ('OpenpilotEnabledToggle', 'RecordRoadCam', 'DisableLogging')
PARAMS += ('LatSuspendAngleDeg',)


def settings_snapshot(params, driving_preferences=None, cruise_button_preferences=None, response_preferences=None):
  """Observe registered keys only; older native Params registries stay intact."""
  registered = {key.decode() if isinstance(key, bytes) else key for key in params.all_keys()}
  values = {key: read_param(params, key) for key in PARAMS if key in registered}
  values['unsupported_on_this_build'] = [key for key in PARAMS if key not in registered]
  values['driving_preferences'] = (driving_preferences.read() if driving_preferences is not None
                                   else {'status': 'module_not_installed'})
  values['cruise_button_preferences'] = cruise_button_snapshot(cruise_button_preferences)
  values['response_preferences'] = cruise_button_snapshot(response_preferences)
  return values


def optional_driving_preferences():
  try:
    from openpilot.selfdrive.controls.lib.approach_comfort import DrivingPreferences
  except ModuleNotFoundError as exc:
    if exc.name != 'openpilot.selfdrive.controls.lib.approach_comfort':
      raise
    return None
  return DrivingPreferences()


def optional_cruise_button_preferences():
  module_name = 'openpilot.selfdrive.controls.lib.approach_comfort'
  try:
    module = importlib.import_module(module_name)
  except ModuleNotFoundError as exc:
    if exc.name != module_name:
      raise
    return None
  reader = getattr(module, 'CruiseButtonPreferences', None)
  return reader() if reader is not None else None


def optional_response_preferences():
  module_name = 'openpilot.selfdrive.controls.lib.approach_comfort'
  try:
    module = importlib.import_module(module_name)
  except ModuleNotFoundError as exc:
    if exc.name != module_name:raise
    return None
  reader = getattr(module,'ResponsePreferences',None)
  return reader() if reader is not None else None


def cruise_button_snapshot(preferences):
  """Keep effective fallback values distinct from an observed stored setting."""
  if preferences is None:
    return {'status': 'not_available_on_this_build', 'values': None}
  try:
    values = preferences.read()
  except Exception as exc:
    # Optional evidence must not take down the passive CAN reader.
    return {'status': 'read_failed', 'values': None, 'error': type(exc).__name__}
  error = preferences.error
  status = ('invalid_preferences_defaulted' if error else
            'missing_file_defaulted' if preferences.signature is None else 'observed')
  return {'status': status, 'values': values, 'error': error}


def vehicle_capture_context(cp):
  return {'passive': bool(cp.passive), 'dashcam_only': bool(cp.dashcamOnly),
          'safety_configs': [{'model': str(config.safetyModel), 'param': int(config.safetyParam)}
                             for config in cp.safetyConfigs],
          'longitudinal_control': {key: getattr(cp, key, None) for key in
            ('openpilotLongitudinalControl', 'startingState', 'startAccel', 'stopAccel',
             'vEgoStarting', 'stoppingDecelRate', 'longitudinalActuatorDelay')},
          'scope': 'host_CarParams_not_live_Panda_mode_or_physical_relay_verification'}


def update_vehicle_metadata(metadata, raw, car_params, mono_ns):
  # CarParams is cleared at onroad transitions. Never carry the prior trip's
  # passive/safety plan into a new header while the next card is identifying.
  fingerprint = None
  context = {'status': 'car_params_absent', 'observed_mono_ns': mono_ns}
  if raw:
    with car_params.from_bytes(raw) as cp:
      fingerprint = cp.carFingerprint
      context = {**vehicle_capture_context(cp), 'status': 'observed', 'observed_mono_ns': mono_ns}
  metadata.update(car_fingerprint=fingerprint, vehicle_capture_context=context)


def recording_storage_status(root, usage=None):
  """Mirror stock loggerd retention thresholds; never change or bypass them."""
  try:
    capacity = usage if usage is not None else shutil.disk_usage(root)
    minimum_bytes, minimum_percent = 5 * 1024**3, 30
    required = max(minimum_bytes, (capacity.total * minimum_percent + 99) // 100)
    return {'status': 'low_space' if capacity.free < required else 'ok',
            'free_bytes': capacity.free, 'total_bytes': capacity.total,
            'required_free_bytes': required, 'needed_bytes': max(0, required - capacity.free),
            'meaning': 'stock_loggerd_may_delete_completed_segments_not_encoder_failure_proof'}
  except OSError:
    return {'status': 'unknown', 'meaning': 'filesystem_capacity_unavailable'}


def native_clock_offset_ns(clock=time):
  """Installed C++ CAN/pandaStates use BOOTTIME; Python sendcan uses MONOTONIC.

  Keep evidence on the collector's monotonic axis and retain each native raw
  logMonoTime. Re-read after suspend instead of assuming both clocks coincide.
  """
  boot = getattr(clock, 'CLOCK_BOOTTIME', None)
  if boot is None:
    return 0
  before = clock.monotonic_ns()
  native = clock.clock_gettime_ns(boot)
  after = clock.monotonic_ns()
  return max(0, native - (before + after) // 2)


def packet_evidence_time(stream, source_mono_ns, native_offset_ns):
  return source_mono_ns - native_offset_ns if stream in ('can', 'pandaStates') else source_mono_ns


def spi_host_fields(message):
  """Bounded native counters only; no generic log interpretation or CAN input."""
  if not isinstance(message,str) or not message.startswith('SPI_HOST_STATS ') or len(message)>2048:return None
  allowed={'mono_ms','attempts','retries','header_io','header_nack','header_timeout','data_io','data_nack',
    'data_timeout','read_io','bad_length','bad_checksum','recovery_failed','failed','success',
    'window_max_call_attempts','window_max_charged_us','window_max_budget_permille'}
  fields={}
  for token in message.split()[1:]:
    pair=token.split('=')
    if len(pair)!=2 or pair[0] not in allowed or pair[0] in fields or not pair[1].isascii() or not pair[1].isdigit():return None
    value=int(pair[1])
    if value>=2**64:return None
    fields[pair[0]]=value
  return fields if fields.keys()==allowed else None


def spi_profile_fields(message):
  if not isinstance(message,str) or not message.startswith('SPI_PROFILE_STATS ') or len(message)>4096:return None
  fields={}
  expected={group+'_'+endpoint for group in ('attempts','header_nack','data_nack','checksum') for endpoint in ('ctrl','rx','tx','other')}
  expected|={'lock_us_'+endpoint+'_max' for endpoint in ('ctrl','rx','tx','other')}
  expected|={'ready_requested_us','ready_actual_us','ready_max_us','ready_overshoot_max_us','call_wall_max_us','profile','source_sha'}
  for token in message.split()[1:]:
    pair=token.split('=')
    if len(pair)!=2 or pair[0] not in expected or pair[0] in fields:return None
    key,value=pair
    if key=='profile':
      if value not in ('observed','turnaround'):return None
    elif key=='source_sha':
      if len(value)!=64 or any(char not in '0123456789abcdef' for char in value):return None
    else:
      if not value.isascii() or not value.isdigit() or int(value)>=2**64:return None
      value=int(value)
    fields[key]=value
  return fields if fields.keys()==expected else None


def spi_error_category(message):
  if not isinstance(message,str) or len(message)>512 or not message.startswith(('SPI:','transfer failed,')):return None
  for needle,category in (('bad checksum','bad_checksum'),('length','bad_length'),('got NACK','nack'),
      ('timed out','timeout'),('failed to send header','header_io'),('failed to send data','data_io'),
      ('failed to read','read_io'),('failed to send ACK','ack_io'),('transfer failed,','transfer_failed')):
    if needle in message:return category
  return None


def read_param(params, key):
  # This device's typed Params API does not accept the legacy encoding keyword.
  value = params.get(key)
  return value.decode('utf-8', errors='replace') if isinstance(value, bytes) else value


def selected_fields(reader, fields):
  result = {}
  for key in fields:
    value = getattr(reader, key, None)
    if key in ('gearShifter', 'state', 'longitudinalPlanSource', 'alertSound', 'longControlState', 'thermalStatus') and value is not None:
      value = str(value)
    elif key in ('speeds', 'accels', 'jerks', 'cpuTempC', 'gpuTempC', 'pmicTempC', 'cpuUsagePercent',
                 'laneLineProbs', 'laneLineStds') and value is not None:
      value = list(value)
    elif key in ('leadsLeft', 'leadsRight', 'leadsCutIn') and value is not None:
      # Publisher order, not a claim that these are the nearest/only objects.
      value = [{field: getattr(lead, field, None) for field in
                ('status', 'radar', 'radarTrackId', 'dRel', 'yRel', 'dPath', 'vRel', 'vLead', 'modelProb')}
               for lead in islice(value, 3)]
    elif key == 'errors' and value is not None:
      value = [str(error) for error in value]
    elif key == 'buttonEvents' and value is not None:
      value = [{'type': str(button.type), 'pressed': bool(button.pressed),
                **({k:getattr(button,k) for k in ('physical','physicalKey','durationMs','observedMonoTime')}
                   if getattr(button,'physical',False) else {})} for button in value]
    elif hasattr(value, 'to_dict'):
      value = value.to_dict()
    result[key] = value
  return result


def lateral_geometry_summary(model):
  """Small model-frame samples, never measured lane position or free-space proof."""
  points = (0., 10., 20.)
  def sample(line):
    if line is None:
      return None
    xs, ys = list(islice(line.x, 65)), list(islice(line.y, 65))
    if (not 2 <= len(xs) <= 64 or len(xs) != len(ys)
        or not all(math.isfinite(v) for v in xs+ys) or any(b <= a for a,b in zip(xs,xs[1:]))):
      return None
    values=[]
    for point in points:
      if not xs[0] <= point <= xs[-1]:
        values.append(None)
        continue
      i = max(1, bisect_left(xs, point))
      values.append(ys[i-1]+(ys[i]-ys[i-1])*(point-xs[i-1])/(xs[i]-xs[i-1]))
    return values
  lanes, edges = getattr(model, 'laneLines', ()), getattr(model, 'roadEdges', ())
  return {'forward_m': list(points), 'lane_y': [sample(lanes[i]) if len(lanes)>i else None for i in (1,2)],
          'path_y': sample(getattr(model, 'position', None)),
          'road_edge_y': [sample(edges[i]) if len(edges)>i else None for i in (0,1)],
          'scope': 'model_frame_y_right_positive_not_ground_truth_or_free_space'}


def predicted_lead(model):
  """Only the five lead scalars used in the PC comparison."""
  leads = getattr(model, 'leadsV3', ())
  if leads:
    lead = leads[0]
    if (len(lead.t) == len(lead.x) == 6 and len(lead.y) and len(lead.v) and
        lead.t[0] == 0 and abs(lead.t[1] - 2.) < .001 and lead.probTime == 0):
      values = (lead.prob, lead.x[0], lead.y[0], lead.v[0], lead.x[1] - lead.x[0])
      if all(math.isfinite(v) for v in values) and values[-1] >= 0:
        return dict(zip(('prob', 'x0', 'y0', 'v0', 'travel_2s_m'), values))
  return None


def forward_preview_inputs(model):
  """Compact observations for PC replay. Model x is in the device frame at prediction time."""
  observation = {}
  yaw = getattr(getattr(model, 'orientationRate', None), 'z', ())
  speed = getattr(getattr(model, 'velocity', None), 'x', ())
  if len(yaw) == len(speed) == 33:
    accel = [abs(y) * v for y, v in zip(yaw, speed)]
    if all(math.isfinite(a) and a >= 0 for a in accel):
      accel.sort()
      # Linear p97 of 33 model points, as used by sunnypilot's vision controller.
      observation['curve_p97_mps2'] = accel[31] + .04 * (accel[32] - accel[31])
  lead = predicted_lead(model)
  if lead is not None:
    observation['lead'] = lead
  return observation


def radar_source_lead(recent_leads, source_ns, radar_ns):
  if type(source_ns) != int or source_ns <= 0 or not 0 <= radar_ns-source_ns <= 50_000_000:
    return None
  for stamp, lead in reversed(recent_leads):
    if stamp == source_ns:
      return {'model_mono_ns':stamp,'lead':lead} if lead is not None else None
  return None


def selected_tx_identity(frame):
  identity = getattr(frame, 'lx3Identity', None)
  if identity is None or not identity.valid:
    return None
  # Intended host identity, not a received MCU admission stamp or ECU ACK.
  return {key: int(getattr(identity, key)) for key in ('epoch', 'generation', 'axis')}


def panda_summary(panda):
  buses = (panda.canState0, panda.canState1, panda.canState2)
  result = {
    'safety_model': str(panda.safetyModel), 'safety_param': int(panda.safetyParam),
    'controls_allowed': bool(panda.controlsAllowed),
    'tx_blocked': int(panda.safetyTxBlocked),
    'rx_overflow': int(panda.rxBufferOverflow), 'tx_overflow': int(panda.txBufferOverflow),
    'spi_checksum_errors': int(panda.spiChecksumErrorCount),
    'rx_checks_invalid': bool(panda.safetyRxChecksInvalid),
    'faults': [str(fault) for fault in panda.faults],
    'buses': [{'rx': int(bus.totalRxCnt), 'rx_lost': int(bus.totalRxLostCnt),
              'errors': int(bus.totalErrorCnt), 'bus_off': bool(bus.busOff),
              **{out: getattr(bus, source, None) for out, source in (
                ('tx', 'totalTxCnt'), ('tx_lost', 'totalTxLostCnt'), ('core_resets', 'canCoreResetCnt'),
                ('tx_errors', 'transmitErrorCnt'), ('rx_errors', 'receiveErrorCnt'),
                ('error_warning', 'errorWarning'))}} for bus in buses],
  }
  a = getattr(panda, 'lx3Authority', None)
  if a is not None and a.version:
    result['lx3_authority'] = a.to_dict()
    # Do not promote heartbeat age/sequence and cumulative counters into edges.
    result['lx3_authority_state'] = selected_fields(a, ('version','profile','epoch','allowed','armed','reason',
      'inputReady','config','lateralGeneration','longitudinalGeneration','lateralRevision','longitudinalRevision',
      'pendingGeneration','longPendingGeneration','oemEmergency'))
  return result


class LX3ModelPerf:
  """Bounded subscriber for producer-side model evidence, independent of control."""
  def __init__(self):
    self.frames = deque(maxlen=96)
    self.overflows = self.errors = self.invalid = 0
    self.sock = self.manager = None
    self.last = self.retry = -math.inf
    self.process = self.pid = self.manager_time = None
    self.build = self.model = None
    self.since_ns = 0

  def reset(self, now):
    self.frames.clear()
    self.since_ns = int(now * 1e9)
    self.last = now
    self.process = None
    self.overflows = self.errors = self.invalid = 0

  @staticmethod
  def _number(path):
    try:
      return int(Path(path).read_text().strip())
    except (OSError, ValueError):
      return None

  def _identity(self):
    try:
      self.build = json.loads(Path('/data/community/hud_updates/installed.json').read_bytes())['source_commit']
    except (OSError, ValueError, KeyError, TypeError):
      self.build = None
    # The chunk manifest contains only a count. Label sampled artifact bytes
    # explicitly. The device's installed files do not prove backend selection.
    models = Path(__file__).resolve().parents[3] / 'selfdrive/modeld/models'
    ids = []
    for prefix in ('', 'big_'):
      path = models / (prefix + 'driving_tinygrad.pkl')
      try:
        if not path.is_file():
          count = int(Path(str(path)+'.chunkmanifest').read_text())
          path = Path(str(path)+f'.chunk01of{count:02d}')
        with path.open('rb') as f:
          ids.append(prefix + 'tinygrad:first4096:' + hashlib.sha256(f.read(4096)).hexdigest())
      except (OSError, ValueError):
        pass
    self.model = ','.join(ids) or None

  def _cpu(self, messaging, now):
    import os
    if self.manager is None:
      self.manager = messaging.sub_sock('managerState', timeout=0, conflate=True)
    raw = self.manager.receive(non_blocking=True)
    if raw is not None:
      msg = messaging.log_from_bytes(raw)
      self.pid = next((int(p.pid) for p in msg.managerState.processes
                       if p.name == 'modeld' and p.running and p.pid > 0), None) if msg.valid else None
      self.manager_time = now
    if not self.pid or now - self.manager_time > 5:
      self.process = None
      return None
    # stat fields 14/15 in ticks, 22 for process start. One logical core = 100%.
    fields = Path(f'/proc/{self.pid}/stat').read_text().rsplit(')', 1)[1].split()
    key = (self.pid, fields[19])
    ticks = int(fields[11]) + int(fields[12])
    prev, self.process = self.process, (key, ticks, now)
    if prev and key == prev[0] and ticks >= prev[1] and 0 < now - prev[2] <= 6:
      return round(100 * (ticks-prev[1]) / os.sysconf('SC_CLK_TCK') / (now-prev[2]), 2)
    return None

  def _hardware(self, sm, messaging, now):
    hw = dict(cpu_pct=None, gpu_pct=None, modeld_cpu_pct=None, cpu_max_c=None, gpu_max_c=None,
              cpu_khz=None, gpu_hz=None, thermal=None, npu_pct=None, dsp_pct=None, throttled=None)
    try:
      hw['modeld_cpu_pct'] = self._cpu(messaging, now)
    except (OSError, ValueError, IndexError, AttributeError):
      self.process = None
    hw['cpu_khz'] = [self._number(f'/sys/devices/system/cpu/cpufreq/policy{i}/scaling_cur_freq') for i in (0, 4)]
    hw['gpu_hz'] = self._number('/sys/class/kgsl/kgsl-3d0/gpuclk')
    if sm.alive['deviceState'] and sm.valid['deviceState'] and 0 <= now - sm.logMonoTime['deviceState']/1e9 < 3:
      d = sm['deviceState']
      usage = [v for v in d.cpuUsagePercent if 0 <= v <= 100]
      hw.update(cpu_pct=round(sum(usage)/len(usage), 2) if usage else None,
                gpu_pct=d.gpuUsagePercent if 0 <= d.gpuUsagePercent <= 100 else None,
                cpu_max_c=max(d.cpuTempC, default=None), gpu_max_c=max(d.gpuTempC, default=None),
                thermal=str(d.thermalStatus))
    return hw

  def _frame(self, msg):
    if msg.logMonoTime < self.since_ns:
      return
    if not msg.valid:
      self.invalid += 1
      return
    m = msg.modelV2
    if not (0 < m.modelExecutionTime < 10 and math.isfinite(m.frameDropPerc)):
      self.invalid += 1
      return
    if len(self.frames) == self.frames.maxlen:
      self.overflows += 1
    # modeld times model.run; this is not the interval between two publications.
    self.frames.append([int(m.frameId), int(msg.logMonoTime), int(m.timestampEof),
                        round(m.modelExecutionTime * 1e6), round(m.frameDropPerc, 5), int(m.frameAge)])

  def poll(self, messaging, sm, recorder, now):
    if now < self.retry:
      return
    try:
      if self.sock is None:
        self._identity()
        self.sock = messaging.sub_sock('modelV2', timeout=0, conflate=False)
        self.last = now
      # Do not block the CAN reader or change its existing conflated subscription.
      for _ in range(16):
        raw = self.sock.receive(non_blocking=True)
        if raw is None:
          break
        self._frame(messaging.log_from_bytes(raw))
      if now-self.last >= 2 and self.frames:
        self.last = now
        hw = self._hardware(sm, messaging, now)
        recorder.event('lx3_model_perf_v1', now, frames=list(self.frames), hw=hw, build=self.build,
                       model=self.model, overflows=self.overflows, errors=self.errors, invalid=self.invalid,
                       scope='modelV2_valid_observations_only')
        self.frames.clear()
    except Exception:
      # Telemetry failures cannot stop the main recorder. No rapid retries.
      self.errors += 1
      self.frames.clear()
      self.retry = now + 5


class AutomaticController:
  def __init__(self, root='/data/community/automatic_drive'):
    self.root = Path(root)
    self.lock = threading.RLock()
    self.shutdown = threading.Event()
    self.worker = None
    self.recorder = None
    self.priority_writer = PriorityCapsuleWriter(self.root)
    self.error = None
    self.restart_count = 0
    self.retry_after_seconds = 0
    self.thermal_last = None
    self.thermal_errors = 0

  def start(self):
    if self.worker is None:
      self.worker = threading.Thread(target=self.run, name='passive_drive_recorder', daemon=True)
      self.worker.start()

  def status(self):
    with self.lock:
      result = self.recorder.status() if self.recorder else {'state': 'starting'}
      if self.error:
        result.update(state='error', error=self.error, retry_after_seconds=self.retry_after_seconds)
      result['recorder_restart_count'] = self.restart_count
      result['thermal_last'] = self.thermal_last
      result['thermal_evidence_errors'] = self.thermal_errors
      if self.recorder:
        result['recording_retention'] = self.recorder.metadata.get('recording_retention', {'status': 'unknown'})
      return result

  def close(self):
    self.shutdown.set()
    if self.worker:
      self.worker.join(timeout=5)

  def chunks(self):
    with self.lock:
      store = self.recorder.store if self.recorder else None
    # Manifests are atomically published and never modified or deleted by HTTP.
    # A large download index must not hold up the CAN reader's lock.
    return store.list_chunks() if store else []

  def run(self):
    delay = 5
    while not self.shutdown.is_set():
      started = time.monotonic()
      try:
        self.live_loop()
      except Exception as exc:
        if time.monotonic() - started >= 60:
          delay = 5
        with self.lock:
          self.error = f'{type(exc).__name__}: {str(exc)[:160]}'
          self.restart_count += 1
          self.retry_after_seconds = delay
      finally:
        with self.lock:
          if self.recorder:
            try:
              self.recorder.close()
            except Exception as exc:
              self.error = f'close: {type(exc).__name__}: {str(exc)[:160]}'
      if self.shutdown.wait(delay):
        break
      delay = min(60, delay * 2)

  def live_loop(self):
    from cereal import car, messaging
    from openpilot.common.params import Params

    params = Params()
    driving_preferences = optional_driving_preferences()
    cruise_button_preferences = optional_cruise_button_preferences()
    response_preferences = optional_response_preferences()
    sm = messaging.SubMaster(list(FIELDS))
    sockets = {name: messaging.sub_sock(name, timeout=0, conflate=False) for name in ('can', 'sendcan')}
    panda_socket = messaging.sub_sock('pandaStates', timeout=0, conflate=True)
    evidence_socket = messaging.sub_sock('logMessage', timeout=0, conflate=False)
    # loggerd writes qRoadEncodeIdx into qlog/rlog, but does not publish it.
    # The PC imports that completed log alongside qcamera; no dead live socket.
    boot = Path('/proc/sys/kernel/random/boot_id').read_text().strip()
    metadata = {'boot_id': boot, 'route': None, 'car_fingerprint': None,
                'device_dongle_id': read_param(params, 'DongleId'),
                'rate_hz': 5, 'can_per_key_max_hz': 10, 'panda_max_hz': 20, 'panda_periodic_max_hz': 2,
                'host_tx_identity_scope': 'sendcan_intent_not_native_admission_or_ecu_ack',
                'panda_state_changes': 'received_valid_lx3_snapshots_bypass_periodic_limit',
                'button_trace': {'physical_input': 'bus0/0x10B', 'pre_s': 2, 'post_s': 8,
                                 'max_window_s': 30, 'max_traces_per_trip': 24,
                                 'max_frames_per_trace': 20000, 'can_source': 'selected_unthrottled',
                                 'host_context_max_hz': 20, 'panda_max_hz': 20, 'panda_periodic_max_hz': 10},
                'physical_ecu_origin': 'not_inferred_from_bus'}
    metadata['diagnostic_trace'] = {'triggers': ['oem_fault_edge', 'panda_authority_edge',
                                                'transport_counter_change', 'observer_gap', 'blindspot_warning_candidate',
                                                'adas_setting_candidate_edge'],
                                    'max_extra_traces_per_trip': 8, 'min_new_window_interval_s': 30,
                                    'spi_scope': 'existing_health_aggregate_only_not_stage_reasons',
                                    'echo_scope': 'MCU_controller_submission_not_bus_ack_or_receiving_ECU_ack'}
    metadata['adas_state_evidence'] = {
      'schema': 1, 'source': 'selected_raw_CAN_fields_in_installed_LX3_DBC',
      'addresses': [f'0x{address:03X}' for address in AutoRecorder.ADAS_STATE_FIELDS],
      'maximum_observations_per_second': AutoRecorder.ADAS_OBSERVATIONS_PER_SECOND,
      'rx_reserved_observations_per_second': AutoRecorder.ADAS_RX_OBSERVATIONS_PER_SECOND,
      'host_observations_per_second': AutoRecorder.ADAS_HOST_OBSERVATIONS_PER_SECOND,
      'settings_windows_per_trip': AutoRecorder.SETTINGS_TRACE_MAX_PER_TRIP,
      'settings_window_interval_s': AutoRecorder.SETTINGS_TRACE_INTERVAL,
      'classification': 'dbc_candidate_not_setting_ack_or_cause',
      'integrity': 'not_validated_by_recorder',
      'ordering': 'equal_packet_timestamps_keep_collector_frame_order_not_per_frame_hardware_time',
      'coverage': 'changed_fields_not_every_CAN_frame; raw_rlog_remains_independent_source'}
    metadata['longitudinal_evidence'] = {'schema': 1, 'producer_clock': 'monotonic',
                                       'source': 'existing_logMessage_and_rlog', 'maximum_frame_bytes': 32768,
                                       'comparison': 'same_filter_state_ceiling_not_alternative_command_or_placebo_proof'}
    metadata['driver_position_review'] = {
      'schema':1, 'automatic':True, 'max_episodes_per_trip':128, 'pre_samples':12, 'pre_max_s':2.5,
      'effort_raw_min':150, 'angle_error_deg_min':.5, 'confirmation_s':.2,
      'context_hz':5, 'ongoing_event_max_hz':1, 'after_s':2,
      'nearby_limit_per_list':3, 'nearby_order':'publisher_order_not_guaranteed_nearest_or_complete',
      'meaning':'review_candidate_not_confirmed_driver_intent_or_training_target',
      'geometry':'model_frame_not_measured_vehicle_lane_position', 'control_changes':False}
    metadata['blindspot_trace'] = {'pre_s': 2, 'post_s': 8, 'max_extra_windows_per_trip': 4,
                                 'min_new_window_interval_s': 30, 'raw_rear_indicator_address': '0x1BA',
                                 'trigger': 'fresh_same_side_blinker_and_object_not_confirmed_warning_or_haptic',
                                 'unknown_address_search': 'full_rlog_on_PC_not_all_bus_python_capture'}
    metadata['clock_contract'] = {'version': 2, 'evidence': 'host_monotonic',
                                 'native_raw': 'source_log_mono_ns',
                                 'normalized_native_streams': ['can', 'pandaStates'],
                                 'nested_service_timestamps': 'producer_logMonoTime_unchanged_source_clock',
                                 'sendcan': 'python_monotonic_unchanged'}
    metadata['native_clock_offset_ns'] = native_clock_offset_ns()
    repo = Path(__file__).resolve().parents[3]
    sources = ('selfdrive/carrot/can_diagnostics/automatic.py', 'selfdrive/carrot/can_diagnostics/automatic_runtime.py',
               'opendbc_repo/opendbc/car/hyundai/carcontroller.py', 'opendbc_repo/opendbc/car/hyundai/carstate.py',
               'opendbc_repo/opendbc/car/hyundai/hyundaicanfd.py',
               'opendbc_repo/opendbc/car/hyundai/radar_interface.py', 'selfdrive/controls/controlsd.py',
               'selfdrive/car/cruise.py', 'selfdrive/car/lx3_authority.py',
               'selfdrive/carrot/manual_steering.py', 'cereal/car.capnp',
               'selfdrive/carrot/carrot_functions.py', 'selfdrive/controls/lib/approach_comfort.py',
               'selfdrive/controls/lib/flexible_gap.py', 'selfdrive/controls/lib/longitudinal_planner.py',
               'selfdrive/controls/lib/longcontrol.py', 'selfdrive/controls/lib/drive_helpers.py',
               'selfdrive/controls/lib/longitudinal_mpc_lib/long_mpc.py', 'selfdrive/controls/beep.py',
               'selfdrive/controls/lib/lateral_planner.py', 'selfdrive/controls/lib/lane_planner_2.py')
    metadata['source_hashes'] = {rel: hashlib.sha256((repo / rel).read_bytes()).hexdigest()
                               for rel in sources if (repo / rel).is_file()}
    dbc = repo / 'opendbc_repo/opendbc/dbc/generator/hyundai/hyundai_canfd_lx3_hev.dbc'
    if dbc.exists():
      metadata['dbc_sha256'] = hashlib.sha256(dbc.read_bytes()).hexdigest()
    with self.lock:
      self.recorder = AutoRecorder(ChunkStore(self.root, rolling=True), metadata, priority_writer=self.priority_writer)
      self.error = None
      self.retry_after_seconds = 0
    last_metadata = last_context = last_storage = -100
    last_thermal = -100
    thermal_recent = deque(maxlen=120)
    thermal_at_start = None
    thermal_emitted = False
    thermal_started_at_first_sample = None
    services = {}
    recent_leads = deque(maxlen=3)
    lead_context = None
    perf = LX3ModelPerf()
    perf_active = False
    while not self.shutdown.is_set():
      sm.update(0)
      now = time.monotonic()
      native_offset_ns = native_clock_offset_ns()
      # Route identity must not wait for the five-second settings refresh.
      # This tmpfs read runs in the existing passive worker, never controlsd.
      current_route = read_param(params, 'CurrentRoute') or None
      try:
        if now - last_thermal >= 1 and sm.valid['deviceState'] and sm.alive['deviceState'] and 0 <= now - sm.logMonoTime['deviceState'] / 1e9 < 3:
          sample = {'mono_ns': int(sm.logMonoTime['deviceState']), **selected_fields(sm['deviceState'], FIELDS['deviceState'])}
          json.dumps(sample, allow_nan=False)
          if thermal_started_at_first_sample is None:
            thermal_started_at_first_sample = sample['started']
          thermal_recent.append(sample)
          with self.lock:
            self.thermal_last = sample
          if sample['started'] and thermal_at_start is None:
            thermal_at_start = list(thermal_recent)
          last_thermal = now
      except Exception:
        self.thermal_errors += 1  # No additional fsync or failure of the CAN reader.
      with self.lock:
        metadata['route'] = current_route
        if abs(native_offset_ns - metadata['native_clock_offset_ns']) > 2_000_000:
          before = metadata['native_clock_offset_ns']
          metadata['native_clock_offset_ns'] = native_offset_ns
          if self.recorder.state == 'recording':
            self.recorder.event('native_clock_offset_changed', now, before_ns=before, after_ns=native_offset_ns,
                                meaning='clock_mapping_changed_not_producer_outage_proof')
        self.recorder.observer_tick(now)
      if now - last_metadata >= 5:
        metadata['settings'] = settings_snapshot(params, driving_preferences, cruise_button_preferences, response_preferences)
        raw = params.get('CarParams')
        update_vehicle_metadata(metadata, raw, car.CarParams, int(now*1e9))
        last_metadata = now
      if now - last_storage >= 30:
        metadata['recording_retention'] = recording_storage_status(self.root)
        with self.lock:
          if self.recorder.state == 'recording':
            self.recorder.event('recording_retention', now, **metadata['recording_retention'])
        last_storage = now
      context = (current_route, metadata.get('car_fingerprint'))
      if context != lead_context:
        recent_leads.clear()
        perf_active = False
        lead_context = context
      lx3 = context[1] == 'HYUNDAI_PALISADE_LX3_HEV'
      if lx3 and sm.updated['modelV2']:
        stamp = int(sm.logMonoTime['modelV2'])
        lead = predicted_lead(sm['modelV2']) if sm.valid['modelV2'] and sm.alive['modelV2'] else None
        recent_leads.append((stamp,lead))
      if now - last_context >= (.05 if self.recorder.trace_active(now) else .2):
        # Read only required fields at the recorded rate. Full carState/deviceState
        # conversion on every CAN drain needlessly copies unrelated payloads.
        for name, fields in FIELDS.items():
          services[name] = {'mono_ns': int(sm.logMonoTime[name]), 'valid': bool(sm.valid[name]),
                            'source_clock': SERVICE_CLOCKS[name],
                            'alive': bool(sm.alive[name]),
                            'data': selected_fields(sm[name], fields)}
          if name == 'modelV2':
            services[name]['data']['lateral_geometry'] = lateral_geometry_summary(sm[name])
            if lx3 and sm.valid[name] and sm.alive[name]:
              services[name]['data']['forward_preview'] = forward_preview_inputs(sm[name])
          elif name == 'radarState' and lx3 and sm.valid[name] and sm.alive[name]:
            data = services[name]['data']
            if data.get('mdMonoTime') != sm.logMonoTime['modelV2']:
              source_lead = radar_source_lead(recent_leads,data.get('mdMonoTime'),int(sm.logMonoTime[name]))
              if source_lead is not None:
                data['source_model_lead'] = source_lead
        last_context = now
      with self.lock:
        self.recorder.update(services, now)
        recording_perf = lx3 and self.recorder.state == 'recording'
        if recording_perf:
          if not perf_active:
            perf.reset(now)
          perf.poll(messaging, sm, self.recorder, now)
        perf_active = recording_perf
        if not thermal_emitted and thermal_at_start is not None and self.recorder.state == 'recording':
          try:
            self.recorder.event('boot_thermal_samples', now, samples=thermal_at_start,
                                started_at_first_sample=thermal_started_at_first_sample, restart_count=self.restart_count,
                                scope='collector_start_to_first_onroad_not_kernel_boot_or_causal_proof')
            thermal_emitted = True
          except Exception:
            self.thermal_errors += 1
      # Bounded drains; lag is recorded explicitly and stale CAN is discarded.
      for name, sock in sockets.items():
        for _ in range(32):
          raw = sock.receive(non_blocking=True)
          if raw is None:
            break
          event = messaging.log_from_bytes(raw)
          if not event.valid:
            continue
          with self.lock:
            for frame in getattr(event, name):
              if frame.address in self.recorder.ADDRESSES or frame.address in self.recorder.priority.ADDRESSES:
                source_ns = int(event.logMonoTime)
                self.recorder.can_frame(frame.src, frame.address, bytes(frame.dat),
                                        packet_evidence_time(name, source_ns, native_offset_ns), time.monotonic(),
                                        'tx_requested' if name == 'sendcan' else 'rx', source_mono_ns=source_ns,
                                        identity=selected_tx_identity(frame) if name == 'sendcan' else None)
      raw = panda_socket.receive(non_blocking=True)
      if raw is not None:
        event = messaging.log_from_bytes(raw)
        if event.valid and event.which() == 'pandaStates':
          with self.lock:
            source_ns = int(event.logMonoTime)
            self.recorder.panda_snapshot([panda_summary(p) for p in islice(event.pandaStates, 4)],
                                         packet_evidence_time('pandaStates', source_ns, native_offset_ns),
                                         time.monotonic(), source_mono_ns=source_ns)
      # Existing logmessaged remains the sole publisher. This reader neither
      # changes the CAN drain budget nor conflates away short launch decisions.
      for _ in range(16):
        raw = evidence_socket.receive(non_blocking=True)
        if raw is None:
          break
        event = messaging.log_from_bytes(raw)
        if not event.valid or event.which() != 'logMessage':
          continue
        text = str(event.logMessage)
        if len(text) > 65536 or not any(key in text for key in ('lx3_longitudinal_evidence', 'lx3_lateral_margin',
            'SPI_HOST_STATS ','SPI_PROFILE_STATS ','SPI:','transfer failed,')):
          continue
        try:
          message = json.loads(text).get('msg', {})
          stats=spi_host_fields(message) or spi_profile_fields(message)
          if stats is not None:
            with self.lock:self.recorder.spi_host_stats(stats,int(event.logMonoTime),time.monotonic())
            continue
          error=spi_error_category(message)
          if error is not None:
            with self.lock:self.recorder.spi_error_observation(error,int(event.logMonoTime),time.monotonic())
            continue
          row = message.get('lx3_longitudinal_evidence')
          lateral = message.get('lx3_lateral_margin')
        except (ValueError, AttributeError):
          continue
        with self.lock:
          if row is not None:
            self.recorder.longitudinal_evidence(row, int(event.logMonoTime), time.monotonic())
          if lateral is not None:
            self.recorder.lateral_evidence(lateral, int(event.logMonoTime), time.monotonic())
      self.shutdown.wait(.05)
