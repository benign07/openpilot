"""Curve input regressions and offline LX3 observation contracts."""
import ast
import gzip
import json
import math
import os
from pathlib import Path
from types import SimpleNamespace as NS

import numpy as np
import pytest

from selfdrive.carrot.can_diagnostics.automatic_runtime import forward_preview_inputs, radar_source_lead
from selfdrive.modeld.constants import ModelConstants
from tools.lx3_drive_quality import collect, evaluate_route
from tools.lx3_forward_review import LX3, curve_phase, fault_window


ROOT = Path(__file__).resolve().parents[3]
NOW = 10_000_000_000


@pytest.fixture
def curve(monkeypatch):
  clock = NS(monotonic_ns=lambda: NOW)
  if os.getenv('LX3_TEST_RUNTIME_IMPORT') == '1':
    from openpilot.selfdrive.carrot import carrot_man
    monkeypatch.setattr(carrot_man, 'time', clock)
    cls = carrot_man.CarrotMan
  else:
    # The portable CI runner has no Linux device bindings. Execute the methods
    # from the production class itself; the native job imports the real module.
    source = ROOT/'selfdrive/carrot/carrot_man.py'
    node = next(c for c in ast.parse(source.read_bytes()).body if isinstance(c, ast.ClassDef) and c.name == 'CarrotMan')
    node.body = [f for f in node.body if getattr(f, 'name', None) in ('carrot_curve_speed', 'vturn_speed', 'carrot_curve_speed_params')]
    env = {'time':clock, 'math':math, 'np':np, 'ModelConstants':ModelConstants}
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(source), 'exec'), env)
    cls = env['CarrotMan']
  c = cls.__new__(cls)
  c.params = NS(get_int=lambda _:100)
  return c


class Services(dict):
  def __init__(self, yaw=.05):
    super().__init__(modelV2=NS(orientationRate=NS(z=[yaw]*33), velocity=NS(x=[20.]*33)),
                     carState=NS(vEgo=20., canValid=True, canTimeout=False))
    self.alive = dict.fromkeys(self, True)
    self.valid = dict.fromkeys(self, True)
    self.logMonoTime = dict.fromkeys(self, NOW-200_000_000)


@pytest.mark.parametrize('direction', [-1, 1])
def test_healthy_signed_curve_at_freshness_boundary(curve, direction):
  sm = Services(direction*.05)
  assert curve.carrot_curve_speed(sm) == pytest.approx(direction*72*math.sqrt(1.9))


@pytest.mark.parametrize('service', ['carState','modelV2'])
@pytest.mark.parametrize('fault', ['alive','valid','future','old','zero'])
def test_either_bad_source_releases_only_the_curve_limit(curve, service, fault):
  sm = Services()
  if fault in ('alive','valid'):
    getattr(sm, fault)[service] = False
  else:
    sm.logMonoTime[service] = {'future':NOW+1, 'old':NOW-200_000_001, 'zero':0}[fault]
  assert curve.carrot_curve_speed(sm) == 250


@pytest.mark.parametrize('fault', ['can_timeout','can_invalid','short_yaw','short_velocity','straight','nan','bad_speed','disabled'])
def test_curve_missing_or_degenerate(curve, fault):
  sm = Services()
  if fault == 'can_timeout': sm['carState'].canTimeout = True
  if fault == 'can_invalid': sm['carState'].canValid = False
  if fault == 'short_yaw': sm['modelV2'].orientationRate.z = []
  if fault == 'short_velocity': sm['modelV2'].velocity.x.pop()
  if fault == 'straight': sm['modelV2'].orientationRate.z = [0.]*33
  if fault == 'nan': sm['modelV2'].orientationRate.z[10] = float('nan')
  if fault == 'bad_speed': sm['carState'].vEgo = float('inf')
  if fault == 'disabled': curve.params = NS(get_int=lambda _:0)
  assert curve.carrot_curve_speed(sm) == 250


def test_model_observations_geometry_and_horizon():
  model = Services()['modelV2']
  model.velocity.x = list(range(33))
  model.orientationRate.z = [-1.]*33
  lead = NS(t=[0,2,4,6,8,10], x=[31,45,49,55,59,65], y=[1], v=[5], prob=.95, probTime=0)
  model.leadsV3 = [lead]
  p = forward_preview_inputs(model)
  assert p['curve_p97_mps2'] == pytest.approx(np.percentile(np.arange(33),97))
  assert p['lead'] == dict(prob=.95, x0=31, y0=1, v0=5, travel_2s_m=14)
  model.velocity.x[4] = float('nan')
  lead.t[1] = 1.
  assert forward_preview_inputs(model) == {}
  lead.t[1], lead.probTime = 2., 2.
  assert forward_preview_inputs(model) == {}
  lead.probTime, lead.x[1] = 0., 30.
  assert forward_preview_inputs(model) == {}


def test_curve_distinct_phase_edges():
  phase = 'idle'
  for ahead,current,expected in [(1.29,0,'idle'), (1.3,0,'entering'), (1.09,0,'idle'),
                                 (1.3,0,'entering'), (1.3,1.6,'turning'), (1.3,1.3,'leaving'),
                                 (1.2,1.6,'turning'), (1.2,1.3,'leaving'), (1.,1.09,'idle')]:
    phase = curve_phase(phase,ahead,current)
    assert phase == expected


def test_cached_lead_requires_exact_radar_source_and_recent_envelope():
  recent = [(NOW-50_000_000,{'x0':20.}), (NOW,None), (NOW+50_000_000,{'x0':21.})]
  assert radar_source_lead(recent,NOW-50_000_000,NOW) == dict(model_mono_ns=NOW-50_000_000,lead={'x0':20.})
  assert radar_source_lead(recent,NOW,NOW+1) is None
  assert radar_source_lead(recent,NOW-50_000_000,NOW+1) is None
  assert radar_source_lead(recent,NOW+50_000_000,NOW) is None
  assert radar_source_lead(recent,NOW-5,NOW) is None


def route_rows(fault=None):
  from collections import defaultdict
  ss = defaultdict(list)
  ss['reviewIdentity'] = [{'t':0,'fingerprints':[LX3], 'identity_conflict':False}]
  healthy = dict.fromkeys(('canError','radarFault','wrongConfig','radarUnavailableTemporary'), False)
  for i in range(41):
    t, sec = NOW+i*100_000_000, i/10
    base = dict(t=t, valid=True, alive=True, source_stamp=True)
    gap, lead_speed = 52.-4*sec-.5*sec**2, 21.-sec
    radar = dict(status=True, radar=True, radarTrackId=7, dRel=gap, vLead=lead_speed,
                 vRel=lead_speed-25, yRel=-.1, modelProb=.99, aLeadK=-1.)
    vision = dict(prob=.99, x0=gap+1.52, y0=.1, v0=lead_speed, travel_2s_m=2*lead_speed-2.)
    ss['carState'].append(dict(base,vEgo=25.,aEgo=0.,canValid=True,canTimeout=False,brakePressed=False,gasPressed=False))
    ss['carControl'].append(dict(base,longActive=True,latActive=True))
    ss['controlsState'].append(dict(base,curvature=.003))
    ss['longitudinalPlan'].append(dict(base,fcw=False,shouldStop=False,aTarget=.2))
    ss['modelV2'].append(dict(base,forward_preview=dict(lead=vision,curve_p97_mps2=1.7)))
    ss['radarState'].append(dict(base,mdMonoTime=t,radarErrors=dict(healthy),leadOne=radar))
    if fault == 'change_track': radar['radarTrackId'] = i//10
    if fault == 'range_jump' and i//10%2: radar['dRel'] += 8.
    if fault == 'vision_only': radar['radar'] = False
    if fault == 'fcw': ss['longitudinalPlan'][-1]['fcw'] = True
    if fault == 'old_forecast': ss['radarState'][-1]['mdMonoTime'] -= 100_000_000
    if fault in ('sampled_source','mismatched_source'):
      ss['radarState'][-1]['mdMonoTime'] = t-10_000_000
      ref = t if fault == 'mismatched_source' else t-10_000_000
      ss['radarState'][-1]['source_model_lead'] = dict(model_mono_ns=ref,lead=vision)
    if fault == 'wrong_lane': vision['y0'] = 3.
    if fault == 'low_speed': ss['carState'][-1]['vEgo'] = 15.
    if fault == 'drop_brake_field': del ss['carState'][-1]['brakePressed']
    if fault == 'missing_radar_health': del ss['radarState'][-1]['radarErrors']
    if fault == 'missing_forecast': del ss['modelV2'][-1]['forward_preview']['lead']
    if fault == 'gaps' and i%10 in (6,7,8): ss['radarState'].pop()
  return ss


@pytest.mark.parametrize('source',[None,'sampled_source'])
def test_same_radar_track_has_exact_two_second_observed_displacement(source):
  result = evaluate_route('route',route_rows(source),[])['forward_review']
  assert (result['shadow_coast_samples'], result['paired_2s_samples'], result['censored_2s_samples']) == (36,16,20)
  assert result['model_travel_mae_m'] == pytest.approx(0., abs=1e-9)
  assert result['constant_speed_travel_mae_m'] == pytest.approx(2.)


@pytest.mark.parametrize('fault', ['change_track','range_jump','vision_only','fcw','old_forecast','wrong_lane','low_speed','drop_brake_field',
                                   'missing_radar_health','missing_forecast','mismatched_source','gaps'])
def test_incomplete_radar_observations_are_not_scored(fault):
  result = evaluate_route('r',route_rows(fault),[])['forward_review']
  assert result['paired_2s_samples'] == 0 and result['model_travel_mae_m'] is None


def test_spi_changes_are_bounded_by_identity_time_and_saturation():
  header = dict(car_fingerprint=LX3, boot_id='b', trip_id='p',capsule_phase='final',trigger=dict(mono_ns=NOW))
  rows = []
  for ms,value,epoch in [(0,5,1),(200,5,1),(400,9,1),(600,65535,1),(800,0,1),(1000,3,2),(1700,10,2)]:
    rows.append(dict(kind='panda_snapshot',mono_ns=NOW+ms*1_000_000,states=[
      dict(safety_model='hyundai',safety_param=1,spi_checksum_errors=value,lx3_authority_state=dict(epoch=epoch))]))
  result = fault_window(header, reversed(rows))
  assert result['spi_increase_intervals'] == [dict(from_ms=200.,to_ms=400.,increase=4)]
  assert result['spi_interval_quality'] == dict(unchanged=1,increased=1,saturated=1,discontinuity=2,observation_gap=1)
  assert result['spi_trigger_interval'] is None
  header['trigger'] = dict(mono_ns=NOW+1_100_000_000)
  bracket = fault_window(header,rows)['spi_trigger_interval']
  assert bracket == dict(from_ms=-100.,to_ms=600.,quality='observation_gap')
  assert result['panda_snapshots'] == 7
  assert fault_window(dict(header,boot_id=None),rows) is None


def test_capsule_only_partial_fields_survive_standard_report_and_do_not_imply_motion_metrics(tmp_path):
  h = dict(kind='header',route='r',car_fingerprint=LX3, boot_id='b',trip_id='p', priority_capsule=True,trigger=dict(mono_ns=NOW))
  for i,phase in enumerate(('final','onset')):
    row = dict(kind='sample',mono_ns=NOW,services={
      'carControl':dict(mono_ns=NOW,valid=True,alive=True,data=dict(longActive=True)),
      'carState':dict(mono_ns=NOW,valid=True,alive=True,data=dict(canValid=True,vEgo=17.))})
    data = '\n'.join(map(json.dumps,[dict(h,capsule_phase=phase),row])).encode()
    (tmp_path/f'{i}.jsonl.gz').write_bytes(gzip.compress(data))
  streams, _, _, _, _, _, errors = collect([tmp_path], None)
  assert errors == []
  report = evaluate_route('r',streams['r'],[])
  assert len(report['steering_fault_windows']) == 1 and report['steering_fault_windows'][0]['phase'] == 'final'
  assert report['metrics']['jerk_samples'] == 0 and report['forward_review']['paired_2s_samples'] == 0
  streams['r']['reviewIdentity'][0]['identity_conflict'] = True
  report = evaluate_route('r',streams['r'],[])
  assert not report['steering_fault_windows'] and report['forward_review']['status'] == 'unidentified_or_mixed_vehicle'
