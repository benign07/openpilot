"""Offline LX3 comparisons on the recorder's monotonic clock."""
from bisect import bisect_right
from collections import Counter, deque
from math import isfinite, sqrt
from statistics import median
import binascii


LX3 = 'HYUNDAI_PALISADE_LX3_HEV'
NS = 1_000_000_000
MAX_GAP = 250_000_000  # the ordinary diagnostic stream samples at 5 Hz


def finite(*values):
  return all(type(v) in (float, int) and isfinite(v) for v in values)


def fault_window(header, rows):
  """Each observation is relative to a single recorder trigger in one boot."""
  trigger = header.get('trigger') or {}
  origin = trigger.get('mono_ns')
  phase = header.get('capsule_phase')
  if (header.get('car_fingerprint') != LX3 or not header.get('boot_id') or not header.get('trip_id')
      or not isinstance(origin, int) or origin <= 0 or phase not in ('initial_present', 'onset', 'final')):
    return None
  # 0xCB is the LX3 angle command, 0xEA is physical MDPS status on bus 0.
  channels = {(0xCB, 'tx_requested', 0): 'host_request', (0xCB, 'tx_echo', 128): 'controller_echo',
              (0xCB, 'tx_rejected', 192): 'rejected', (0xEA, 'rx', 0): 'mdps_status'}
  times = {name: [] for name in channels.values()}
  mdps_edges, spi_intervals = [], []
  summary = {}
  snapshots = 0
  trigger_interval = None
  last_status = last_counter = None
  spi_status = Counter()
  for row in sorted(rows, key=lambda r: r.get('mono_ns', 0)):
    t = row.get('mono_ns')
    if type(t) != int:
      continue
    ms = round((t - origin) / 1e6, 3)
    if row.get('kind') == 'event' and row.get('name') == 'priority_capsule_summary':
      summary = {k: row.get(k) for k in ('stale','evicted','dropped','bad_crc','out_of_order',
                                          'queue_dropped','writer_errors','serialization_dropped')}
    elif row.get('kind') == 'can_sample':
      name = channels.get((row.get('address'), row.get('direction'), row.get('bus')))
      if not name:
        continue
      if row.get('dlc') != 24:
        if name == 'mdps_status':
          last_status = None
        continue
      if name == 'mdps_status':
        try:
          data = bytes.fromhex(row['data'])
        except (KeyError, ValueError, TypeError):
          last_status = None
          continue
        if len(data) != 24 or int.from_bytes(data[:2], 'little') != (binascii.crc_hqx(data[2:] + b'\xea\x00', 0) ^ 0x819d):
          last_status = None
          continue
        bits = int.from_bytes(data, 'little')
        status = ((bits >> 48) & 1, (bits >> 54) & 1, (bits >> 144) & 3, (bits >> 149) & 1)
        if last_status and t - last_status[0] <= MAX_GAP and status != last_status[1]:
          mdps_edges.append({'ms': ms, 'before': last_status[1], 'after': status})
        last_status = t, status
      times[name].append(t)
    elif row.get('kind') == 'panda_snapshot':
      snapshots += 1
      states = row.get('states') or []
      s = states[0] if states else {}
      count = s.get('spi_checksum_errors')
      identity = (s.get('safety_model'), s.get('safety_param'), (s.get('lx3_authority_state') or {}).get('epoch'))
      if type(count) != int or not 0 <= count <= 65535 or None in identity or identity[2] == 0:
        spi_status['missing'] += 1
        last_counter = None
        continue
      if last_counter is not None:
        prev_t, prev_identity, prev_count = last_counter
        interval = {'from_ms': round((prev_t-origin)/1e6, 3), 'to_ms': ms}
        if identity != prev_identity or count < prev_count:
          quality = 'discontinuity'
        elif not 0 < t - prev_t <= 500_000_000:
          quality = 'observation_gap'
        elif count == 65535:
          quality = 'saturated'
        else:
          interval['increase'] = count-prev_count
          quality = 'increased' if count > prev_count else 'unchanged'
          if quality == 'increased':
            spi_intervals.append(interval)
        spi_status[quality] += 1
        if prev_t < origin <= t:
          trigger_interval = {**interval, 'quality':quality}
      last_counter = (t, identity, count)

  observations = {}
  for name, values in times.items():
    i = bisect_right(values, origin)
    observations[name] = {'count': len(values), 'last_at_or_before_ms': round((values[i-1]-origin)/1e6,3) if i else None,
                          'first_after_ms': round((values[i]-origin)/1e6,3) if i < len(values) else None}
  return {'t': origin, 'phase': phase, 'boot_id': header['boot_id'], 'trip_id': header['trip_id'],
          'observations': observations, 'mdps_field_changes': mdps_edges, 'spi_increase_intervals': spi_intervals,
          'mdps_field_order':['LKA_ACTIVE','LKA_FAULT','LFA2_ACTIVE','LFA2_FAULT'],
          'panda_snapshots': snapshots, 'spi_interval_quality': dict(spi_status), 'spi_trigger_interval':trigger_interval,
          'capture_quality': summary,
          'trigger': 'initially_present' if trigger.get('initial_fault_present') else trigger.get('rule'),
          'scope': 'observations around an OEM LSS field; controller echo is not ECU acceptance or measured CAN latency'}


def curve_phase(previous, ahead, current):
  # Replay of the entering/turning/leaving thresholds in sunnypilot Smart Cruise Control Vision.
  if previous == 'entering':
    if current >= 1.6:
      return 'turning'
    return 'idle' if ahead < 1.1 else 'entering'
  if previous == 'turning':
    return 'leaving' if current <= 1.3 else 'turning'
  if previous == 'leaving':
    if current >= 1.6:
      return 'turning'
    return 'idle' if current < 1.1 else 'leaving'
  return 'entering' if ahead >= 1.3 else 'idle'


def forward_review(streams, at):
  """A paired 2 s radar observation is required to score a model forecast."""
  phases, curve_speeds = Counter(), []
  coverage = Counter()
  phase, last_model = 'idle', None
  for m in streams.get('modelV2', []):
    t = m['t']
    car, ctl = at('carState', t), at('controlsState', t)
    cc = at('carControl', t)
    ahead = (m.get('forward_preview') or {}).get('curve_p97_mps2')
    if m.get('valid') is True and m.get('source_stamp') is True and m.get('alive') is not False:
      coverage['curve_models'] += int(finite(ahead))
      coverage['lead_models'] += int('lead' in (m.get('forward_preview') or {}))
    if (m.get('valid') is not True or m.get('source_stamp') is not True or m.get('alive') is False
        or not car or not ctl or not cc or not cc.get('longActive') or not driving_sample(car)
        or not finite(ahead, car.get('vEgo'), ctl.get('curvature')) or car['vEgo'] <= 20/3.6):
      last_model, phase = None, 'idle'
      continue
    if last_model is None or t - last_model > MAX_GAP:
      phase = 'idle'
    last_model = t
    phase = curve_phase(phase, ahead, abs(ctl['curvature']) * car['vEgo']**2)
    phases[phase] += 1
    if phase != 'idle' and ahead > 0:
      curve_speeds.append(min(250., car['vEgo'] * 3.6 * sqrt(2. / ahead)))

  # x(2)-x(0) is lead travel in the prediction-time frame. Measured lead
  # travel is change in bumper gap plus the integral of our own speed.
  pending = deque()
  previous = None
  trajectory_errors, constant_errors = [], []
  counts = Counter()
  prev_prediction_ns = None
  for row in streams.get('radarState', []):
    t = row['t']
    lead = row.get('leadOne') or {}
    car, cc = at('carState', t), at('carControl', t)
    track = lead.get('radarTrackId')
    errors = row.get('radarErrors')
    if (row.get('valid') is not True or row.get('source_stamp') is not True or row.get('alive') is False
        or not isinstance(errors, dict) or any(errors.get(k) is not False for k in
            ('canError', 'radarFault', 'wrongConfig', 'radarUnavailableTemporary'))
        or not lead.get('status') or not lead.get('radar')
        or type(track) != int or track < 0 or not car or not cc or not cc.get('longActive')
        or not driving_sample(car)
        or not finite(car.get('vEgo'), lead.get('dRel'), lead.get('vLead'), lead.get('vRel')) or car['vEgo'] < 0
        or lead['dRel'] <= 0 or lead['vLead'] < 0):
      counts['censored'] += len(pending)
      pending.clear()
      previous = prev_prediction_ns = None
      continue
    speed, gap = car['vEgo'], lead['dRel']
    continuous = previous is not None and previous[1] == track and 0 < t - previous[0] <= MAX_GAP
    if continuous:
      dt = (t-previous[0])/NS
      expected_gap_change = .5*(previous[6]+lead['vRel'])*dt
      continuous = abs(gap-previous[3]-expected_gap_change) <= 2.
    if not continuous:
      counts['censored'] += len(pending)
      pending.clear()
      distance = 0.
      start = t
      prev_prediction_ns = None
    else:
      prev_t, _, prev_speed, prev_gap, prev_distance, start, _ = previous
      distance = prev_distance + (prev_speed + speed)*.5*dt
      while pending and pending[0][0] <= t:
        when, d0, gap0, predicted, constant = pending.popleft()
        f = (when-prev_t)/(t-prev_t)
        at_distance = prev_distance + dt*f*(prev_speed + .5*f*(speed-prev_speed))
        observed = prev_gap + f*(gap-prev_gap) - gap0 + at_distance - d0
        trajectory_errors.append(abs(predicted-observed))
        constant_errors.append(abs(constant-observed))
    previous = (t, track, speed, gap, distance, start, lead['vRel'])
    model_time = row.get('mdMonoTime')
    if type(model_time) != int or not 0 <= t-model_time <= 50_000_000:
      continue
    model, plan = at('modelV2', model_time), at('longitudinalPlan', t)
    recorded = row.get('source_model_lead') or {}
    if model and model['t'] == model_time:
      vision = (model.get('forward_preview') or {}).get('lead') or {}
    elif recorded.get('model_mono_ns') == model_time:
      vision = recorded.get('lead') or {}
    else:
      continue
    if (model_time == prev_prediction_ns or t-start < 500_000_000
        or not plan or not finite(plan.get('aTarget')) or speed < 80/3.6 or plan['aTarget'] <= .1
        or plan.get('fcw') is not False or plan.get('shouldStop') is not False or not finite(lead.get('aLeadK'), lead.get('vRel'),
             lead.get('modelProb'), lead.get('yRel'), *(vision.get(k) for k in ('prob','x0','y0','v0','travel_2s_m')))):
      continue
    if (lead['aLeadK'] >= 0 or lead['vRel'] >= 0 or min(lead['modelProb'],vision['prob']) < .8
        or abs(vision['x0'] - 1.52 - gap) > 3. or abs(vision['y0'] + lead['yRel']) > 1.
        or abs(vision['v0'] - lead['vLead']) > 3. or vision['travel_2s_m'] < 0):
      continue
    prev_prediction_ns = model_time
    constant = 2.*lead['vLead']
    predicted = vision['travel_2s_m']
    counts['matched_approach_samples'] += 1
    if predicted + .5 <= constant:
      counts['shadow_coast_samples'] += 1
      pending.append((t+2*NS, distance, gap, predicted, constant))
  counts['censored'] += len(pending)
  return {'curve_model_samples': coverage['curve_models'], 'lead_model_samples': coverage['lead_models'],
          'curve_phase_samples': dict(phases), 'curve_reference_median_kph': median(curve_speeds) if curve_speeds else None,
          'matched_approach_samples': counts['matched_approach_samples'],
          'shadow_coast_samples': counts['shadow_coast_samples'], 'paired_2s_samples': len(trajectory_errors),
          'censored_2s_samples': counts['censored'],
          'model_travel_mae_m': sum(trajectory_errors)/len(trajectory_errors) if trajectory_errors else None,
          'constant_speed_travel_mae_m': sum(constant_errors)/len(constant_errors) if constant_errors else None,
          'scope': 'recorded ego motion and radar observations; no counterfactual braking, headway or actuation'}


def driving_sample(car):
  return (car.get('canValid') is True and car.get('canTimeout') is False
          and car.get('brakePressed') is False and car.get('gasPressed') is False)
