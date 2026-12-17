"""Bounded, passive trip evidence. No CAN publishers or control parameter writes."""
from __future__ import annotations

from collections import deque
import copy
import hashlib
import gzip
import zlib
import json
import math
import os
from pathlib import Path
import re
import shutil
import time
import uuid
import binascii
import queue
import threading
from functools import wraps


def clean(value):
  if isinstance(value, float) and not math.isfinite(value):
    return None
  if isinstance(value, dict):
    return {k: clean(v) for k, v in value.items()}
  if isinstance(value, (list, tuple)):
    return [clean(v) for v in value]
  return value


def atomic_json(path, data):
  tmp = path.with_suffix('.tmp')
  with tmp.open('w', encoding='utf-8') as stream:
    json.dump(clean(data), stream, ensure_ascii=False, allow_nan=False)
    stream.flush()
    os.fsync(stream.fileno())
  os.replace(tmp, path)


def isolate_diagnostic_storage(function):
  """A diagnostic disk error is visible, but must not restart the CAN reader."""
  @wraps(function)
  def wrapped(self,*args,**kwargs):
    try:return function(self,*args,**kwargs)
    except OSError as error:
      self.storage_io_errors+=1
      self.storage_disabled=True
      detail={'error':type(error).__name__,'errno':error.errno,'operation':function.__name__,
              'ordinary_writer_disabled_until_recorder_restart':True}
      self.metadata['diagnostic_storage_fault']=detail
      self.store.error='storage_io_error:'+str(error.errno)
      self.state='storage_io_error'
      return False
  return wrapped


class ChunkStore:
  def __init__(self, root, *, quota=512 * 1024**2, reserve=512 * 1024**2, seconds=60, chunk_bytes=2 * 1024**2,
               rolling=False):
    self.root = Path(root)
    self.quota, self.reserve = quota, reserve
    self.seconds, self.chunk_bytes = seconds, chunk_bytes
    self.stream = None
    self.error = None
    self.dropped_no_stream = 0
    self.recovery_quarantined = 0
    self.rolling = rolling
    self.retired_chunks = self.retired_bytes = 0
    self.retention_skipped = 0
    self.last_retention_scan = -math.inf
    self.retention_cursor = None
    self.root.mkdir(parents=True, exist_ok=True)
    self.recover()
    # Preserved bad records still consume space; quarantine is not free quota.
    self.usage = sum(p.stat().st_size for p in self.root.rglob('*') if p.is_file())

  def quarantine(self, path):
    directory = self.root / 'recovery_quarantine'
    directory.mkdir(exist_ok=True)
    target = directory / path.name
    if target.exists():
      target = directory / (path.name + '.' + uuid.uuid4().hex)
    os.replace(path, target)
    self.recovery_quarantined += 1

  @staticmethod
  def valid_header(stream):
    line = stream.readline(65537)
    if not line.endswith(b'\n') or len(line) > 65536:
      return False
    try:
      row = json.loads(line)
      return isinstance(row, dict) and row.get('kind') == 'header' and row.get('schema') == 1
    except (ValueError, UnicodeError):
      return False

  def recover(self):
    # A crash during retention may leave a hidden manifest. Restore it when
    # its data survived; otherwise complete the already-started retirement.
    for path in self.root.glob('*.manifest.retiring'):
      chunk = path.name.split('.')[0]
      if not re.fullmatch(r'[a-f0-9]{32}', chunk) or path.is_symlink():
        continue
      data = self.root / (chunk + '.jsonl.gz')
      if data.is_file():
        os.replace(path, self.root / (chunk + '.manifest.json'))
      else:
        path.unlink()
    # Keep complete JSON lines after abrupt power loss; never claim uninterrupted coverage.
    for path in self.root.glob('*.partial'):
      end = 0
      with path.open('rb') as stream:
        header_ok = self.valid_header(stream)
        stream.seek(0)
        for line in stream if header_ok else ():
          try:
            if not line.endswith(b'\n'):
              break
            json.loads(line)
            end = stream.tell()
          except (ValueError, UnicodeError):
            break
      if not header_ok:
        self.quarantine(path)
        continue
      with path.open('r+b') as stream:
        stream.truncate(end)
      target = path.with_suffix('.jsonl')
      os.replace(path, target)
      self.compress(target, 'power_loss_recovered')
    for path in self.root.glob('*.jsonl'):
      with path.open('rb') as stream:
        header_ok = self.valid_header(stream)
      if not header_ok:
        self.quarantine(path)
        continue
      self.compress(path, 'interrupted_seal_recovered')
    for path in self.root.glob('*.jsonl.gz'):
      if not self.manifest_path(path).exists():
        try:
          with gzip.open(path, 'rb') as stream:
            header_ok = self.valid_header(stream)
        except (gzip.BadGzipFile, EOFError, zlib.error):
          header_ok = False
        if not header_ok:
          self.quarantine(path)
          continue
        self.manifest(path, 'interrupted_seal_recovered')

  @staticmethod
  def manifest_path(path):
    return path.parent / (path.name.split('.')[0] + '.manifest.json')

  def compress(self, path, reason):
    target = path.with_suffix('.jsonl.gz')
    temporary = path.with_suffix('.compressing')
    with temporary.open('wb') as stream:
      stream.write(gzip.compress(path.read_bytes(), compresslevel=1, mtime=0))
      stream.flush()
      os.fsync(stream.fileno())
    os.replace(temporary, target)
    self.manifest(target, reason)
    path.unlink()
    return target

  def manifest(self, path, reason):
    data = path.read_bytes()  # Each chunk is bounded to 2 MiB plus one record.
    result = {'id': path.name.split('.')[0], 'bytes': len(data), 'sha256': hashlib.sha256(data).hexdigest(),
              'reason': reason, 'schema': 1}
    if reason=='interrupted_seal_recovered':
      try:
        with gzip.open(path,'rb') as stream:header=json.loads(stream.readline(65537))
        if isinstance(header,dict) and header.get('priority_capsule') is True:result['priority_capsule']=True
      except (ValueError,UnicodeError,OSError,EOFError):pass
    atomic_json(self.manifest_path(path), result)
    return result

  def list_chunks(self):
    rows = []
    for path in sorted(self.root.glob('*.manifest.json')):
      try:
        rows.append(json.loads(path.read_text(encoding='utf-8')))
      except FileNotFoundError:
        continue  # The collector can retire a completed file during indexing.
    return rows

  def make_room(self, now):
    """Owner's bounded oldest-first policy for the passive recorder only.

    Other callers retain the old preserve-on-full policy. Never touch open,
    quarantined, mismatched or symlinked records. Downloads already opened by
    FileResponse can finish on their original descriptor.
    """
    if not self.rolling:
      return
    needed = self.chunk_bytes + 65536
    try:
      free = shutil.disk_usage(self.root).free
      disk_deficit=free<self.reserve+self.chunk_bytes
      urgent = self.usage+needed>self.quota and not disk_deficit
      if now-self.last_retention_scan < (1.0 if urgent else 30.0):
        return
      self.last_retention_scan = now
      target = max(needed,min(3*needed,self.quota//4))
      self.usage = sum(p.stat().st_size for p in self.root.rglob('*') if p.is_file())
      candidates = sorted(self.root.glob('*.manifest.json'), key=lambda p: (p.stat().st_mtime_ns, p.name))
      # Keep the newest two completed records even when no older file can help.
      candidates = [(p.stat().st_mtime_ns, p.name, p) for p in candidates[:-2]]
      if self.retention_cursor is not None:
        candidates = ([row for row in candidates if row[:2] > self.retention_cursor] +
                      [row for row in candidates if row[:2] <= self.retention_cursor])
      scanned_bytes = 0
      deadline = time.monotonic() + .1
      for stamp, name, manifest in candidates[:64]:
        if scanned_bytes >= 8 * 1024**2 or time.monotonic() >= deadline:
          break
        if self.usage + target <= self.quota and shutil.disk_usage(self.root).free >= self.reserve + self.chunk_bytes:
          break
        self.retention_cursor = (stamp, name)
        chunk = manifest.name.split('.')[0]
        data = self.root / (chunk + '.jsonl.gz')
        if not re.fullmatch(r'[a-f0-9]{32}', chunk) or manifest.is_symlink() or data.is_symlink():
          self.retention_skipped += 1
          continue
        try:
          if manifest.stat().st_size > 4096:
            raise ValueError('oversized manifest')
          row = json.loads(manifest.read_text(encoding='utf-8'))
          if not isinstance(row, dict):
            raise ValueError('invalid manifest')
          if row.get('priority_capsule') is True:
            continue  # Independently bounded first-fault evidence, same export API.
          size = data.stat().st_size
          if (row.get('id') != chunk or type(row.get('bytes')) is not int or row['bytes'] != size
              or not 0 < size <= self.chunk_bytes + 65536
              or not isinstance(row.get('sha256'), str) or not re.fullmatch(r'[a-f0-9]{64}', row['sha256'])):
            raise ValueError('unverified record')
          if hashlib.sha256(data.read_bytes()).hexdigest() != row['sha256']:
            raise ValueError('record checksum mismatch')
          scanned_bytes += size
          with gzip.open(data, 'rb') as stream:
            if not self.valid_header(stream):
              raise ValueError('invalid record header')
            # Reach EOF/CRC without allowing a damaged or oversized compressed
            # record to be retired merely because its first line was valid.
            if len(stream.read(self.chunk_bytes + 65537)) > self.chunk_bytes + 65536:
              raise ValueError('oversized decompressed record')
          manifest_size = manifest.stat().st_size
          retiring = manifest.with_suffix('.retiring')
          os.replace(manifest, retiring)  # Stop advertising before removing data.
          try:
            data.unlink()
          except OSError:
            os.replace(retiring, manifest)
            raise
          retiring.unlink()
          self.usage -= size + manifest_size
          self.retired_chunks += 1
          self.retired_bytes += size + manifest_size
          if disk_deficit:break
        except (OSError, ValueError, gzip.BadGzipFile, EOFError, zlib.error):
          self.retention_skipped += 1
    except OSError:
      self.retention_skipped += 1

  def begin(self, metadata, now):
    if self.stream:
      return True
    target = max(self.chunk_bytes+65536,min(3*(self.chunk_bytes+65536),self.quota//4))
    if self.usage + target > self.quota or shutil.disk_usage(self.root).free < self.reserve + self.chunk_bytes:
      self.make_room(now)
    if self.usage + self.chunk_bytes + 65536 > self.quota or shutil.disk_usage(self.root).free < self.reserve + self.chunk_bytes:
      self.error = 'storage_full_preserving_records'
      return False
    self.error = None
    self.path = self.root / (uuid.uuid4().hex + '.partial')
    self.stream = self.path.open('xb')
    self.started, self.size, self.last_flush = now, 0, now
    self.append({'kind': 'header', 'schema': 1, **metadata}, now)
    # A power cut before the periodic data flush must not leave an empty chunk.
    self.stream.flush()
    os.fsync(self.stream.fileno())
    if os.name == 'posix':
      fd = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY)
      try: os.fsync(fd)
      finally: os.close(fd)
    return True

  def append(self, row, now):
    if not self.stream:
      self.dropped_no_stream += 1
      return False
    data = (json.dumps(clean(row), separators=(',', ':'), ensure_ascii=False, allow_nan=False) + '\n').encode()
    self.stream.write(data)
    self.size += len(data)
    self.usage += len(data)
    if now - self.last_flush >= 1:
      self.stream.flush()
      os.fsync(self.stream.fileno())
      self.last_flush = now
    return True

  def full(self, now):
    return self.stream is not None and (now - self.started >= self.seconds or self.size >= self.chunk_bytes)

  def seal(self, reason):
    if not self.stream:
      return
    self.stream.flush()
    os.fsync(self.stream.fileno())
    self.stream.close()
    self.stream = None
    target = self.path.with_suffix('.jsonl')
    os.replace(self.path, target)
    target = self.compress(target, reason)
    self.usage += target.stat().st_size + self.manifest_path(target).stat().st_size - self.size


def fresh(services, key, now, age=1):
  service = services.get(key, {})
  return service.get('valid') is True and 0 <= now - service.get('mono_ns', 0) / 1e9 <= age


def control_mode(services, now):
  if not all(fresh(services, k, now) for k in ('carState', 'carControl', 'selfdriveState')):
    return 'unknown'
  cs, cc, sd = (services[k]['data'] for k in ('carState', 'carControl', 'selfdriveState'))
  if not cs.get('canValid') or not all(type(cc.get(k)) is bool for k in ('enabled', 'latActive', 'longActive')) or not all(type(sd.get(k)) is bool for k in ('enabled', 'active')):
    return 'unknown'
  if cc.get('latActive') and cc.get('longActive'):
    return 'openpilot_both'
  if cc.get('latActive'):
    return 'openpilot_lateral'
  if cc.get('longActive'):
    return 'openpilot_longitudinal'
  if cc.get('enabled') or sd.get('enabled') or sd.get('active'):
    return 'openpilot_standby'
  return 'stock_cruise' if cs.get('cruiseState', {}).get('enabled') else 'driver'


class PriorityCapsuleWriter:
  """One bounded disk worker; no filesystem work in the CAN ingestion path."""
  RAW_LIMIT = 2 * 1024**2
  QUOTA = 8 * 1024**2
  MAX_FILES = 16
  RESERVE = 128 * 1024**2

  def __init__(self, root):
    self.root = Path(root)
    self.queue = queue.Queue(maxsize=2)
    self.thread = None
    self.stopping = threading.Event()
    self.lifecycle_lock = threading.Lock()
    self.pending_manifests = {}
    self.unverified_records = self.scan_disappeared = self.header_trimmed = 0
    self.errors = self.queue_dropped = self.written = 0

  def submit(self, header, rows, summary):
    with self.lifecycle_lock:
      try:self.queue.put_nowait((header, rows, summary))
      except queue.Full:
        self.queue_dropped += 1
        return False
      self.stopping.clear()
      if self.thread is None:
        self.thread = threading.Thread(target=self._worker, name='lx3-first-fault', daemon=True)
        self.thread.start()
    return True

  def _worker(self):
    while True:
      try:item = self.queue.get(timeout=.2)
      except queue.Empty:
        with self.lifecycle_lock:
          if self.stopping.is_set() and self.queue.empty():
            self.thread=None
            return
        continue
      try:self.write(*item)
      except Exception:self.errors += 1  # Never stop the passive CAN reader.
      finally:self.queue.task_done()

  def close(self):
    with self.lifecycle_lock:
      self.stopping.set()
      thread=self.thread
    if thread is not None:thread.join(timeout=3)

  def write(self, header, rows, summary):
    encode = lambda row: (json.dumps(clean(row), separators=(',', ':'), ensure_ascii=False,
                                     allow_nan=False)+'\n').encode()
    header=dict(header)
    for optional in ('settings','source_hashes'):
      first=encode({'kind':'header','schema':1,'priority_capsule':True,**header})
      if len(first)<=65536:break
      if optional in header:
        header.pop(optional);header.setdefault('header_omitted',[]).append(optional);self.header_trimmed+=1
    first=encode({'kind':'header','schema':1,'priority_capsule':True,**header})
    if len(first)>65536:raise ValueError('oversized essential capsule header')
    body = bytearray(first)
    stored = 0
    for row in rows:
      raw = encode(row)
      if len(body)+len(raw)>self.RAW_LIMIT-8192:break
      body.extend(raw);stored += 1
    tail = {'kind':'event', 'name':'priority_capsule_summary', **summary,
            'stored_rows':stored, 'serialization_dropped':len(rows)-stored}
    body.extend(encode(tail));assert len(body)<=self.RAW_LIMIT
    compressed = gzip.compress(bytes(body), compresslevel=1, mtime=0)
    if shutil.disk_usage(self.root).free < self.RESERVE+len(compressed):raise OSError('capsule disk reserve')
    owned = []
    occupied = 0
    for path,record in list(self.pending_manifests.items()):
      try:
        if hashlib.sha256(path.read_bytes()).hexdigest()!=record['sha256']:raise ValueError('pending data changed')
        atomic_json(ChunkStore.manifest_path(path),record)
        self.pending_manifests.pop(path)
      except Exception:
        self.errors+=1
        occupied+=path.stat().st_size if path.exists() and not path.is_symlink() else 0
    for path in self.root.glob('*.manifest.json'):
      data=None;is_priority=False
      try:
        if path.is_symlink() or path.stat().st_size>4096:continue
        record=json.loads(path.read_text(encoding='utf8'))
        if not isinstance(record,dict) or record.get('priority_capsule') is not True:continue
        is_priority=True
        ident=path.name.split('.')[0];data=self.root/(ident+'.jsonl.gz')
        if (not re.fullmatch('[a-f0-9]{32}',ident) or record.get('id')!=ident or data.is_symlink()
            or not data.is_file() or not 0<data.stat().st_size<=self.RAW_LIMIT+65536):raise ValueError('invalid priority record')
        raw=data.read_bytes()
        if record.get('bytes')!=len(raw) or record.get('sha256')!=hashlib.sha256(raw).hexdigest():raise ValueError('priority checksum mismatch')
        with gzip.open(data,'rb') as stream:
          hdr=json.loads(stream.readline(65537))
          if (hdr.get('priority_capsule') is not True or hdr.get('kind')!='header' or hdr.get('schema')!=1
              or len(stream.read(self.RAW_LIMIT+1))>self.RAW_LIMIT):raise ValueError('invalid priority gzip')
        owned.append((path.stat().st_mtime_ns,path,data,len(raw)+path.stat().st_size,
                      'initial_present' not in str(record.get('reason',''))))
      except FileNotFoundError:self.scan_disappeared+=1
      except (ValueError,UnicodeError,OSError,EOFError):
        if is_priority:
          self.unverified_records+=1
          try:
            occupied+=path.lstat().st_size
            if data is not None:occupied+=data.lstat().st_size
          except FileNotFoundError:self.scan_disappeared+=1
    # Failed writes count against this reserve too; do not unlink unverified
    # leftovers, foreign files, current chunks, videos or the ordinary rlogs.
    leftovers = sum(p.stat().st_size for p in self.root.glob('.priority-*.writing') if not p.is_symlink())
    total = sum(x[3] for x in owned)+leftovers+occupied
    owned.sort(key=lambda row:(row[4],row[0],row[1].name))
    while owned and (total+len(compressed)+4096>self.QUOTA or len(owned)+len(self.pending_manifests)>=self.MAX_FILES):
      _,manifest,data,size,_ = owned.pop(0)
      retiring = manifest.with_suffix('.retiring');os.replace(manifest,retiring)
      try:data.unlink()
      except OSError:
        os.replace(retiring,manifest);raise
      retiring.unlink();total -= size
    if total+len(compressed)+4096>self.QUOTA or len(self.pending_manifests)>=self.MAX_FILES:raise OSError('priority reserve occupied')
    ident = uuid.uuid4().hex;temp = self.root/('.priority-'+ident+'.writing')
    target = self.root/(ident+'.jsonl.gz')
    created = False
    try:
      with temp.open('xb') as stream:
        created = True
        stream.write(compressed);stream.flush();os.fsync(stream.fileno())
      os.replace(temp,target)
    except BaseException:
      # Only the temporary file created by this call is ours to remove.
      # A valid renamed gzip must survive a later manifest failure.
      if created:
        try:temp.unlink(missing_ok=True)
        except OSError:pass  # Still counted against reserve on the next scan.
      raise
    record={'id':ident,'bytes':len(compressed),
      'sha256':hashlib.sha256(compressed).hexdigest(),'schema':1,'reason':'first_fault_'+header['capsule_phase'],
      'priority_capsule':True}
    self.pending_manifests[target]=record
    atomic_json(ChunkStore.manifest_path(target),record)
    self.pending_manifests.pop(target)
    self.written += 1


class FirstFaultCapsule:
  """Rate-limited independent evidence survives ordinary-store quota failures.

  This cannot recover frames lost upstream or during an actual reader stall.
  Stale/evicted/dropped records and timestamp coverage remain explicit.
  """
  ADDRESSES = {0x10B,0xCB,0x12A,0xEA,0x161,0x162,0x1AA,0x175,0x4B9}
  PRE_NS = 2_000_000_000
  POST_NS = 8_000_000_000
  MAX_ROWS = 8192

  def __init__(self, sink):
    self.sink = sink
    self.begin(None, {})

  def begin(self, trip, metadata):
    self.trip,self.metadata = trip,metadata
    self.pre = deque(maxlen=6000)
    # Dedicated, bounded raw evidence. Never displace the primary fault window.
    self.bus1_rx = deque(maxlen=512)
    self.bus1_invalid = self.bus1_late = self.bus1_overflow = 0
    self.rows = []
    self.last = {}
    self.signatures = {}
    self.initial_present = False
    self.previous_fault = None
    self.last_fault_ns = None
    self.trigger = None
    self.complete = False
    self.stale = self.evicted = self.dropped = self.bad_crc = self.out_of_order = 0
    self.last_context = self.last_panda = -math.inf
    self.latest_spi = {}

  def _put(self,row):
    ns = row.get('observed_mono_ns',row['mono_ns'])
    if self.trigger is None:
      if len(self.pre)==self.pre.maxlen:self.evicted += 1
      self.pre.append(row)
      while self.pre and ns-self.pre[0].get('observed_mono_ns',self.pre[0]['mono_ns'])>self.PRE_NS:self.pre.popleft()
    elif len(self.rows)<self.MAX_ROWS:self.rows.append(row)
    else:self.dropped += 1

  def _bus1_sample(self, data, ns, observed, source_ns):
    if self.trigger is not None and observed - self.trigger['observed_mono_ns'] > 1_000_000_000:
      return
    if not 0 <= observed - ns <= 2_000_000_000:
      self.bus1_late += 1
      return
    if len(data) != 32 or int.from_bytes(data[:2], 'little') != (binascii.crc_hqx(data[2:] + b'\x10\x01', 0) ^ 0x9f5b):
      self.bus1_invalid += 1
      return
    anchor = self.trigger['observed_mono_ns'] if self.trigger is not None else observed
    while self.bus1_rx and self.bus1_rx[0][0] < anchor - self.PRE_NS:
      self.bus1_rx.popleft()
    if len(self.bus1_rx) == self.bus1_rx.maxlen:
      self.bus1_overflow += 1
      if self.trigger is not None:
        return
    self.bus1_rx.append((observed, ns, source_ns, bytes(data)))

  def can_frame(self,bus,address,data,mono_ns,now,direction,source_ns=None):
    if address == 0x110:
      if (bus == 1 and direction == 'rx' and not self.complete and self.trip is not None
          and self.metadata.get('car_fingerprint') == 'HYUNDAI_PALISADE_LX3_HEV'):
        self._bus1_sample(data, mono_ns, int(now*1e9), source_ns)
      return
    if (self.complete or self.trip is None or self.metadata.get('car_fingerprint')!='HYUNDAI_PALISADE_LX3_HEV'
        or address not in self.ADDRESSES or not 0<=bus<256 or len(data)>64):return
    if not 0<=now-mono_ns/1e9<=2.0:
      self.stale += 1;return
    key = direction,bus,address
    if len(self.last)>=64 and key not in self.last:
      self.dropped += 1
      if key==('rx',2,0x162):self.last.pop(next(iter(self.last)))
      else:return
    previous = self.last.get(key)
    if previous is not None and mono_ns<previous:
      self.out_of_order += 1;return
    fault = None
    if direction=='rx' and bus==2 and address==0x162 and len(data)==32:
      crc = binascii.crc_hqx(data[2:]+b'\x62\x01',0)^0x9f5b
      if int.from_bytes(data[:2],'little')==crc:
        bits=int.from_bytes(data,'little');fault=tuple((bits>>bit)&7 for bit in (213,216,219,234,237,246))
      else:self.bad_crc += 1
    fault_before,prior_fault_ns = self.previous_fault,self.last_fault_ns
    # The collected vehicle evidence identifies LSS 0->1. Unknown nonzero
    # enums in other systems must not consume this one-per-trip LSS window.
    rising = fault is not None and fault_before is not None and fault_before[2]==0 and fault[2]!=0
    bits=int.from_bytes(data,'little')
    fields={0xEA:((48,1),(54,1),(144,2),(149,1)),0xCB:((28,2),),
      0x162:((52,1),(213,3),(216,3),(219,3),(234,3),(237,3),(246,3)),
      0x175:((66,2),(68,1))}
    if address in fields:signature=tuple((bits>>start)&((1<<size)-1) for start,size in fields[address])
    elif address==0x10B:signature=(data[10]&0x8f) if len(data)==16 else None
    elif address==0x4B9:signature=data
    else:
      specs=AutoRecorder.ADAS_STATE_FIELDS.get(address)
      signature=tuple((bits>>start)&((1<<size)-1) for _,start,size in specs[1]) if specs and len(data)==specs[0] else None
    changed=key not in self.signatures or self.signatures[key]!=signature
    self.signatures[key]=signature
    if fault is not None:self.previous_fault,self.last_fault_ns=fault,mono_ns
    full_rate=self.trigger is None or int(now*1e9)-self.trigger['observed_mono_ns']<=1_000_000_000
    if previous is not None and mono_ns-previous<50_000_000 and not changed and not full_rate:return
    self.last[key]=mono_ns
    row={'kind':'can_sample','mono_ns':mono_ns,'direction':direction,'bus':bus,'address':address,
         'observed_mono_ns':int(now*1e9),
         'producer_age_ns':int(now*1e9)-mono_ns,
         'dlc':len(data),'data':data.hex(), **({'source_log_mono_ns':source_ns} if source_ns is not None else {})}
    self._put(row)
    observation={'mono_ns':mono_ns,'observed_mono_ns':int(now*1e9),'before':fault_before,
        'after':fault,'previous_source_observation_ns':prior_fault_ns,
        'rule':'source_LSS_zero_to_nonzero','initial_fault_present':fault_before is None}
    if fault_before is None and fault is not None and fault[2]==1 and not self.initial_present:
      self.initial_present=True
      self.emit('initial_present',now,trigger_override=observation,rows_override=list(self.pre))
    if rising and self.trigger is None:
      self.trigger=observation
      self.rows=list(self.pre);self.pre.clear();self.emit('onset',now)

  def context(self,services,now):
    if self.complete or self.trip is None or self.metadata.get('car_fingerprint')!='HYUNDAI_PALISADE_LX3_HEV':return
    if self.trigger is not None and int(now*1e9)>=self.trigger['observed_mono_ns']+self.POST_NS:
      self.finish(now,'window_elapsed');return
    if now-self.last_context<.2:return
    self.last_context=now
    fields={'carControl':('enabled','latActive','longActive','hudControl'),
      'carState':('vEgo','canValid','gearShifter','steeringAngleDeg','steeringTorque','leftBlinker','rightBlinker'),
      'selfdriveState':('enabled','active','alertType')}
    snapshots={}
    for name,keys in fields.items():
      service=services.get(name,{})
      snapshots[name]={key:service.get(key) for key in ('mono_ns','valid','alive')}
      snapshots[name]['data']={key:service.get('data',{}).get(key) for key in keys}
    self._put({'kind':'sample','mono_ns':int(now*1e9),'services':snapshots})

  def panda(self,states,mono_ns,now):
    if (self.complete or self.trip is None or now-self.last_panda<.2
        or self.metadata.get('car_fingerprint')!='HYUNDAI_PALISADE_LX3_HEV'):return
    if not 0<=now-mono_ns/1e9<=.5:
      self.stale+=1;return
    self.last_panda=now
    keys=('safety_model','safety_param','controls_allowed','rx_checks_invalid','rx_overflow','tx_overflow',
          'tx_blocked','spi_checksum_errors','faults','lx3_authority_state','buses')
    self._put({'kind':'panda_snapshot','mono_ns':mono_ns,'states':[
      {k:state.get(k) for k in keys} for state in states[:1]],'observed_mono_ns':int(now*1e9)})

  def emit(self,phase,now,reason=None,trigger_override=None,rows_override=None):
    trigger=self.trigger if trigger_override is None else trigger_override
    rows=self.rows if rows_override is None else rows_override
    if self.sink is None or trigger is None:return
    metadata={key:self.metadata.get(key) for key in ('boot_id','route','car_fingerprint','dbc_sha256','source_hashes','settings','diagnostic_storage_fault')}
    header={**metadata,'trip_id':self.trip,'mono_ns':int(now*1e9),'utc_ns':time.time_ns(),
      'capture':'bounded_first_fault_not_full_can','capsule_phase':phase,'trigger':dict(trigger),
      'latest_spi_host_stats':self.latest_spi,
      'ordinary_post_per_key_max_hz':20,'pre_requested_ns':self.PRE_NS,'post_requested_ns':self.POST_NS,
      'full_rate_pre_requested_ns':self.PRE_NS,'full_rate_post_requested_ns':1_000_000_000}
    header['window_clock']='host_arrival; each frame retains normalized producer and original source clocks'
    summary={'mono_ns':int(now*1e9),'reason':reason,'stale':self.stale,'evicted':self.evicted,
      'dropped':self.dropped,'bad_crc':self.bad_crc,'out_of_order':self.out_of_order,
      'first_record_ns':min((r['mono_ns'] for r in rows),default=None),
      'last_record_ns':max((r['mono_ns'] for r in rows),default=None),
      'queue_dropped':self.sink.queue_dropped,'writer_errors':self.sink.errors,
      'scope':'host_observation_not_ecu_fault_cause_or_full_rate_timing_proof'}
    # Preserve original order and budget priority for all primary rows. Sort
    # by mono_ns on the PC. Host arrival time defines the buffer window only.
    anchor = trigger['observed_mono_ns']
    extras = [{'kind':'can_sample', 'mono_ns':ns, 'observed_mono_ns':obs, 'producer_age_ns':obs-ns,
               'direction':'rx', 'bus':1, 'address':0x110, 'dlc':32, 'data':data.hex(),
               **({'source_log_mono_ns':src} if src is not None else {})}
              for obs,ns,src,data in self.bus1_rx if anchor-self.PRE_NS <= obs <= anchor+1_000_000_000]
    room = max(0, self.MAX_ROWS - len(rows))
    summary['bus1_110'] = dict(window_rows=len(extras), row_limit_dropped=max(0, len(extras)-room),
                               invalid_total=self.bus1_invalid, age_rejected_total=self.bus1_late,
                               overflow_total=self.bus1_overflow, primary_rows=len(rows))
    if not self.sink.submit(clean(header),clean(rows) + extras[:room],summary):self.dropped+=1

  def finish(self,now,reason):
    if not self.complete and self.trigger is not None:self.emit('final',now,reason)
    self.complete=True


class DriverPositionReview:
  """Passive review markers, never a driver preference label or control input."""
  MAX_EPISODES = 128

  def __init__(self):
    self.reset()

  def reset(self):
    self.pre = deque(maxlen=12)
    self.active = None
    self.pending_since = self.clear_since = None
    self.pending_peak = 0.
    self.followups = deque(maxlen=2)
    self.last_source = None
    self.count = 0

  def finish(self, now, reason):
    if self.active is None:
      return []
    result = {'phase':'end', 'episode':self.active['episode'], 'reason':reason,
              'duration_s':max(0.,now-self.active['started']), 'peak_torque_raw':self.active['peak']}
    self.followups.append((now+2.,self.active['episode']))
    self.active = None
    self.pending_since = self.clear_since = None
    return [result]

  def observe(self, services, now, margin=None):
    cs = services.get('carState', {}).get('data', {})
    cc = services.get('carControl', {}).get('data', {})
    out = services.get('carOutput', {}).get('data', {}).get('actuatorsOutput') or {}
    controls = services.get('controlsState', {}).get('data', {})
    model = services.get('modelV2', {}).get('data', {})
    radar = services.get('radarState', {}).get('data', {})
    fresh_service = lambda key: (fresh(services,key,now,.3) and services[key].get('alive',True) is True)
    eligible = (all(fresh_service(key) for key in ('carState','carControl'))
      and cc.get('latActive') is True and cs.get('canValid') is True and not cs.get('canTimeout')
      and str(cs.get('gearShifter')) in ('drive','sport','manumatic','eco'))
    torque, angle = cs.get('steeringTorque'), cs.get('steeringAngleDeg')
    requested = (cc.get('actuators') or {}).get('steeringAngleDeg')
    finite = lambda value: isinstance(value,(int,float)) and not isinstance(value,bool) and math.isfinite(value)
    error = angle-requested if finite(angle) and finite(requested) else None
    # These are diagnostic thresholds only. They never feed steeringPressed,
    # Panda, the planner or actuator limits. Resting hands alone are not labels.
    effort = (eligible and finite(torque) and finite(cs.get('vEgo')) and cs['vEgo']>.5
      and not (cs.get('leftBlinker') or cs.get('rightBlinker'))
      and abs(torque)>=150 and (cs.get('steeringPressed') is True or (error is not None and abs(error)>=.5)))
    source = services.get('carState',{}).get('mono_ns')
    if eligible and self.last_source is not None and source is not None and source <= self.last_source:
      return []  # Cached observations do not confirm an episode.
    self.last_source = source
    snapshot = copy.deepcopy({'mono_ns':int(now*1e9), 'source_mono_ns':source, 'eligible':bool(eligible),
      'speed_mps':cs.get('vEgo'), 'torque_raw':torque, 'steering_pressed':cs.get('steeringPressed'),
      'actual_angle_deg':angle, 'requested_angle_deg':requested, 'angle_error_deg':error,
      'output':out if fresh_service('carOutput') else None,
      'curvature':controls.get('curvature') if fresh_service('controlsState') else None,
      'desired_curvature':controls.get('desiredCurvature') if fresh_service('controlsState') else None,
      'manual_scale':cc.get('manualSteeringScale'), 'blinkers':[cs.get('leftBlinker'),cs.get('rightBlinker')],
      'model_frame':model.get('frameId') if fresh_service('modelV2') else None,
      'geometry':model.get('lateral_geometry') if fresh_service('modelV2') else None,
      'lane_probabilities':model.get('laneLineProbs') if fresh_service('modelV2') else None,
      'lane_stds':model.get('laneLineStds') if fresh_service('modelV2') else None,
      'nearby':{k:radar.get(k) for k in ('leadsLeft','leadsRight','leadsCutIn')} if fresh_service('radarState') else None,
      'blindspots':[cs.get('leftBlindspot'),cs.get('rightBlindspot')],
      'margin':margin if margin and 0<=now-margin.get('mono_ns',0)/1e9<=1. else None})
    rows=[]
    while self.followups and now>=self.followups[0][0]:
      _,episode=self.followups.popleft()
      rows.append({'phase':'after_2s','episode':episode,'context':snapshot,
                   'overlapping_episode':self.active is not None})
    self.pre.append(snapshot)
    while self.pre and now-self.pre[0]['mono_ns']/1e9>2.5:
      self.pre.popleft()
    if not eligible:
      rows.extend(self.finish(now,'inactive_or_stale'))
      self.pending_since = None
      return rows
    if effort:
      self.clear_since = None
      if self.pending_since is None:
        self.pending_since=now
        self.pending_peak=0.
      self.pending_peak=max(self.pending_peak,abs(torque))
      if self.active is None and now-self.pending_since>=.2 and self.count<self.MAX_EPISODES:
        self.count+=1
        self.active={'episode':self.count,'started':self.pending_since,'peak':self.pending_peak,'last_emit':now}
        rows.append({'phase':'start','episode':self.count,'pre_context':list(self.pre),
          'classification':'possible_in_lane_position_correction_not_confirmed_intent_or_training_target'})
      elif self.active is not None:
        self.active['peak']=max(self.active['peak'],abs(torque))
        if now-self.active['last_emit']>=1.:
          rows.append({'phase':'ongoing','episode':self.active['episode'],
                       'peak_torque_raw':self.active['peak'],'context':snapshot})
          self.active['last_emit']=now
    else:
      self.pending_since=None
      if self.active is not None:
        if self.clear_since is None:self.clear_since=now
        if now-self.clear_since>=.2:
          rows.extend(self.finish(now,'effort_ended_or_signal'))
          rows[-1]['context']=snapshot
    return rows


class LX3FaultHistory:
  """Passive recording only. A first nonzero observation is not a new incident."""
  # 11-bit, normal addressing. No diagnostic requests, acknowledgments or flow control.
  RESPONSES = frozenset((0x738, 0x75D, 0x799, 0x7BB, 0x7BF, 0x7CB, 0x7CC, 0x7D8, 0x7DA, 0x7DC, 0x7F9))
  IDS = RESPONSES | frozenset(a - 8 for a in RESPONSES)
  MAX_NS = 1_000_000_000

  def __init__(self):
    self.pending = deque(maxlen=64)
    self.fragments = {}
    self.state = None
    self.counts = dict(rx_status=0, queries=0, replies=0, incomplete=0, rejected=0, dropped=0)
    self.last_flush = -math.inf
    self.last_counts = self.counts.copy()

  def _add(self, kind, ns, **values):
    if len(self.pending) == self.pending.maxlen:
      self.counts['dropped'] += 1
      return
    self.pending.append(dict(event=kind, mono_ns=ns, **values))

  def lane(self, ns, counter, raw):
    flags = [(raw >> bit) & 7 for bit in (216, 219, 234, 246)]
    self.counts['rx_status'] += 1
    last = self.state
    self.state = ns, counter, flags
    if last is None:
      label = 'first_present' if flags[1] else 'first_clear'
    elif flags == last[2]:
      return
    elif flags[1] == last[2][1]:
      label = 'other_flags'
    elif ns <= last[0] or ns-last[0] > 200_000_000 or (counter-last[1]) % 256 != 1:
      label = 'transition_gap'
    elif not last[2][1] and flags[1]:
      label = 'observed_rise'
    elif not flags[1]:
      label = 'observed_clear'
    else:
      label = 'nonzero_change'
    self._add('lane', ns, label=label, flags=flags, counter=counter,
              previous_ns=last[0] if last else None, previous=last[2] if last else None)

  def read(self, bus, addr, data, ns, now):
    if bus not in (0, 1, 2) or not data or len(data) > 64:
      return
    key = bus, addr
    if not 0 <= int(now*1e9)-ns <= 2_000_000_000:
      self.fragments.pop(key, None)
      self.counts['rejected'] += 1
      return
    kind = data[0] >> 4
    first = ns
    pending = self.fragments.pop(key, None)
    if pending is not None:
      first, last, seq, size, part = pending
      if kind != 2 or not last <= ns <= first+self.MAX_NS or len(data)<2 or (data[0]&15)!=seq:
        self.counts['incomplete'] += 1
        if kind == 2:
          return
        first = ns
    if kind == 2:
      if pending is None:
        return
      part.extend(data[1:1+size-len(part)])
      if len(part)<size:
        self.fragments[key] = first, ns, (seq+1)%16, size, part
        return
      payload = bytes(part)
    elif kind == 1:
      if addr not in self.RESPONSES or len(data)<5 or data[2:4]!=b'\x59\x02':
        return
      size = ((data[0]&15)<<8) | data[1]
      if not len(data)-2 < size <= 255 or (size-3)%4:
        self.counts['rejected'] += 1
        return
      self.fragments[key] = ns, ns, 1, size, bytearray(data[2:])
      return
    elif kind == 0:
      if len(data)>8:
        if data[0]!=0 or data[1]<=7:
          return
        offset, size = 2, data[1]
      else:
        offset, size = 1, data[0]
      if size < 3 or offset+size > len(data):
        return
      payload = data[offset:offset+size]
    else:
      return
    # Never retain unrelated UDS payloads, padding, identifiers or arbitrary responses.
    if addr not in self.RESPONSES:
      if len(payload)==3 and payload[:2]==b'\x19\x02':
        self.counts['queries'] += 1
        self._add('query_seen', ns, bus=bus, address=addr, mask=payload[2])
    elif payload[:2]==b'\x59\x02' and (len(payload)-3)%4==0:
      self.counts['replies'] += 1
      self._add('dtc_seen', ns, first_ns=first, bus=bus, address=addr, available=payload[2],
                codes=[[payload[i:i+3].hex(),payload[i+3]] for i in range(3,len(payload),4)])

  def flush(self, store, now, final):
    for key, part in list(self.fragments.items()):
      if final or int(now*1e9) - part[0] > 3*self.MAX_NS:
        self.counts['incomplete'] += 1
        del self.fragments[key]
    if not self.pending and self.counts == self.last_counts:
      return
    if not final and now-self.last_flush < (1 if self.pending else 10):
      return
    # Flush up to four small blocks on shutdown. Do not strand a short burst
    # behind the ordinary one-second rate limit once the route has ended.
    for _block in range(4 if final else 1):
      n = min(len(self.pending), 16 if final else 8)
      if not store.append(dict(kind='event', name='lx3_fault_history', version=1, mono_ns=int(now*1e9),
                               records=[self.pending[i] for i in range(n)], totals=self.counts.copy(),
                               remaining=len(self.pending)-n, last_status=self.state,
                               scope='passive_rx_only_no_dtc_query'), now):
        break
      self.last_flush = now
      self.last_counts = self.counts.copy()
      for _ in range(n):
        self.pending.popleft()
      if not self.pending:
        break


class LX3LaneFeedback:
  """Record field edges, never interpret a bus echo as acceptance by a vehicle ECU."""
  EXTRA = {0x114, 0xCF, 0x110, 0x380} | LX3FaultHistory.IDS
  LENGTH = {0xCB: 24, 0xEA: 24, 0x114: 32, 0xCF: 8, 0x110: 32, 0x380: 24, 0x10B: 16, 0x1AA: 16,
            0x12A: 16, 0x161: 32, 0x162: 32, 0x1E0: 16}
  XOR = {8: 0x5f29, 16: 0x041d, 24: 0x819d, 32: 0x9f5b}
  MODEL = 'HYUNDAI_PALISADE_LX3_HEV'
  # Raw field names. Their meaning is based on correlation during two menu changes.
  # Only the diagnostic copy accepts delayed steering observations for up to
  # two seconds, as the first-fault recorder does. Never feed these to control.
  # Keep the original physical LFA button timestamp for alignment with bus 1.
  # This is delayed observation only, never input to a button or control handler.
  EXTENDED = {0xCB, 0xEA, 0x10B, 0x110, 0x380, 0x12A, 0x161, 0x162, 0x1AA, 0x1E0}
  FIELDS = {
    0xCB: (('angle_state', 28, 2),),
    0xEA: (('mdps_state', 144, 2), ('mdps_fault', 149, 1), ('lka_fault', 54, 1)),
    0x114: (('b26_low2', 208, 2),), 0xCF: (('b4_1_2', 33, 2),),
    # Passive bus 1 only. These are candidate LKAS_ALT fields, not an ECU permission.
    0x110: (('bit40', 40, 1), ('b9_low4', 72, 4), ('b9_bits45', 76, 2),
            ('b3_bits34', 27, 2), ('bit32', 32, 1), ('bit80', 80, 1)),
    0x380: (('bit32', 32, 1),),
    0x10B: (('lfa87', 87, 1),), 0x1AA: (('lfa39', 39, 1),),
    0x12A: (('icon', 38, 2), ('bit40', 40, 1), ('b7_hi', 60, 4), ('b9_low4', 72, 4),
            ('bit79', 79, 1), ('bit80', 80, 1), ('angle', 76, 2)),
    0x161: (('icon', 30, 3), ('lfa', 224, 3)), 0x162: (('fca_fault', 216, 3), ('lss', 219, 3),
                                                  ('lfa_fault', 234, 3), ('das_fault', 246, 3)),
    0x1E0: (('hda_opt', 24, 3), ('lfa_opt', 27, 3), ('mode', 30, 2), ('symbol', 47, 2)),
  }

  # Avoid allocating and decoding a field tuple for each unchanged frame.
  MASKS = {addr: sum(((1 << width) - 1) << pos for _, pos, width in spec)
           for addr, spec in FIELDS.items()}

  def __init__(self):
    self.pending = deque(maxlen=160)
    self.history = LX3FaultHistory()
    self.channels = {}
    self.loss = {}
    self.last_flush = -math.inf
    self.seq = 0
    self.known = False

  def lost(self, reason):
    self.loss[reason] = self.loss.get(reason, 0) + 1

  def observe(self, bus, addr, data, ns, now, direction, source, fingerprint):
    if addr in LX3FaultHistory.IDS:
      if direction == 'rx' and fingerprint in (None, self.MODEL):
        self.history.read(bus, addr, data, ns, now)
      return
    if addr not in self.LENGTH or fingerprint not in (None, self.MODEL):
      return
    if addr in (0x110, 0x380):
      if (bus, direction) != (1, 'rx'):
        return
    elif addr in (0x114, 0xCF, 0x10B):
      if direction != 'rx' or bus not in (0, 2):
        return
    elif addr in (0x1AA, 0xEA):
      if (bus, direction) not in ((0, 'rx'), (2, 'tx_requested'), (130, 'tx_echo')):
        return
    elif addr == 0xCB:
      if (bus, direction) not in ((2, 'rx'), (0, 'tx_requested'), (128, 'tx_echo')):
        return
    elif (bus, direction) not in ((2, 'rx'), (0, 'rx'), (0, 'tx_requested'), (128, 'tx_echo')):
      return
    if len(data) != self.LENGTH[addr]:
      self.lost('length')
      return
    age_ns = int(now * 1e9) - ns
    if not 0 <= age_ns <= (2_000_000_000 if addr in self.EXTENDED else 500_000_000):
      self.lost('stale')
      return
    crc = binascii.crc_hqx(data[2:] + addr.to_bytes(2, 'little'), 0) ^ self.XOR[len(data)]
    if crc != int.from_bytes(data[:2], 'little'):
      self.lost('crc')
      return
    key = (addr, bus, direction)
    last, old, sent, count, gap, ctr, jumps, late, max_age = self.channels.get(key, (ns, None, 0, 0, 0, None, 0, 0, 0))
    if ns < last:
      self.lost('out_of_order')
      return
    raw = int.from_bytes(data, 'little')
    if addr == 0x162 and bus == 2 and direction == 'rx':
      self.history.lane(ns, data[2], raw)
    state = raw & self.MASKS[addr]
    late += int(age_ns > 500_000_000)
    max_age = max(max_age, age_ns)
    # Counter irregularities are observations, not proof of dropped frames.
    if ctr is not None and addr in (0xCB, 0xEA, 0x110, 0x162) and direction != 'tx_requested':
      jumps += int((data[2] - ctr) % 256 != 1)
    count += 1
    gap = max(gap, ns - last)
    # Preserve simultaneous events in receiver order. Menu bursts can repeat counters.
    burst = addr in (0x114, 0xCF) and ns - last > 200_000_000
    if state != old or ns - sent >= 2_000_000_000 or burst:
      if len(self.pending) == self.pending.maxlen:
        self.lost('overflow')
      self.seq += 1
      values = {name: (raw >> pos) & ((1 << width) - 1) for name, pos, width in self.FIELDS[addr]}
      extra = {}
      if addr in self.EXTENDED:
        extra = dict(prev_ns=last if old is not None else None, prev_counter=ctr,
                     age_ns=age_ns, late_samples=late, max_age_ns=max_age)
      if addr in (0xCB, 0xEA, 0x110, 0x162) and direction != 'tx_requested':
        extra['counter_nonsteps'] = jumps
      if addr == 0xCB:
        extra['limit_raw'] = data[6]
      self.pending.append(dict(seq=self.seq, mono_ns=ns, source_ns=source, address=addr, bus=bus, direction=direction,
                               pre_id=fingerprint is None, counter=data[2], samples=count, gap_ns=gap,
                               reason='first' if old is None else 'edge' if state != old else 'burst' if burst else 'sample',
                               fields=values, **extra))
      sent, count, gap, jumps, late, max_age = ns, 0, 0, 0, 0, 0
    self.channels[key] = ns, state, sent, count, gap, data[2], jumps, late, max_age

  def flush(self, store, now, fingerprint, final=False):
    if fingerprint != self.MODEL:
      if self.known or fingerprint is not None:
        self.__init__()
      return
    self.known = True
    if not final and now - self.last_flush < .2:
      return
    self.last_flush = now
    self.history.flush(store, now, final)
    while self.pending and self.pending[0]['mono_ns'] < int((now - 30) * 1e9):
      self.pending.popleft()
      self.lost('expired')
    if not self.pending and not self.loss:
      return
    # Cap disk traffic even in the presence of a noisy input. Report all losses.
    n = min(len(self.pending), 32)
    batch = [self.pending[i] for i in range(n)]
    loss = self.loss.copy()
    if final and len(self.pending) > n:
      loss['end_overflow'] = len(self.pending) - n
    if store.append(dict(kind='event', name='lx3_lane_feedback', version=1, mono_ns=int(now * 1e9),
                         records=batch, loss=loss, scope='observations_only_no_ecu_ack'), now):
      for _ in range(n):
        self.pending.popleft()
      self.loss.clear()


class AutoRecorder:
  # Keep 10 Hz samples throughout the drive and an unthrottled, bounded
  # selection around physical LX3 button presses. The ordinary rlog remains
  # the independent full CAN source when its route segments are retained.
  ADDRESSES = {0x0A0, 0x0CB, 0x0EA, 0x105, 0x10B, 0x12A, 0x161, 0x162, 0x175,
               0x160, 0x1A0, 0x1AA, 0x1BA, 0x1CF, 0x1E0, 0x1EA, 0x2A4, 0x2AF, 0x362} | LX3LaneFeedback.EXTRA
  LX3_ONLY_ADDRESSES = {0x0A0, 0x105, 0x160, 0x175, 0x1AA, 0x1BA, 0x1CF, 0x1E0, 0x2AF}
  TRACE_ADDRESSES = {0x0CB, 0x0EA, 0x10B, 0x12A, 0x161, 0x162, 0x1A0,
                     0x1AA, 0x1BA, 0x1E0, 0x1EA, 0x2A4, 0x2AF, 0x362}
  # LSB bit positions of contiguous raw fields in the installed LX3 DBC.
  # These are candidates, not AVN setting acknowledgements or ECU identities.
  # Do not include counters/geometry: neither is a settings transition.
  ADAS_STATE_FIELDS = {
    0x160: (16, (('AEB_SETTING', 24, 2),)),
    0x1E0: (16, (('HDA_OptUsmSta', 24, 3), ('LFA_OptUsmSta', 27, 3),
                 ('HDA_CntrlModSta', 30, 2), ('HDA_InfoPUDis', 32, 3), ('HDA_LFA_SymSta', 47, 2),
                 ('HDA_LFA_WrnSnd', 49, 2), ('HDA_InfoPUDis1', 51, 3), ('HDA_TDMRMDclReq', 54, 2))),
    0x1AA: (16, (('ADAPTIVE_CRUISE_MAIN_BTN', 34, 1), ('CRUISE_BUTTONS', 36, 3),
                 ('LFA_BTN', 39, 1), ('NORMAL_CRUISE_MAIN_BTN', 41, 1))),
    0x12A: (16, (('LKA_MODE', 24, 3), ('LKA_ACTIVE', 27, 2), ('LKA_WARNING', 32, 1),
                 ('LKA_ICON', 38, 2), ('FCA_SYSWARN', 40, 1), ('STEER_REQ', 52, 1),
                 ('LKAS_ANGLE_ACTIVE', 76, 2), ('HAS_LANE_SAFETY', 80, 1))),
    0x161: (32, (('FCA_ICON', 24, 3), ('FCA_ALT_ICON', 27, 3), ('LKA_ICON', 30, 3),
                 ('ALERTS_1', 128, 6), ('ALERTS_2', 134, 5), ('ALERTS_3', 139, 5),
                 ('ALERTS_4', 144, 8), ('ALERTS_5', 152, 5), ('HDA_ICON', 212, 3), ('LFA_ICON', 224, 3))),
    0x162: (32, (('VIBRATE', 52, 1), ('FAULT_FSS', 213, 3), ('FAULT_FCA', 216, 3),
                 ('FAULT_LSS', 219, 3), ('FAULT_LFA', 234, 3), ('FAULT_HDA', 237, 3), ('FAULT_DAS', 246, 3))),
  }
  ADAS_RX_OBSERVATIONS_PER_SECOND = 20
  ADAS_HOST_OBSERVATIONS_PER_SECOND = 20
  ADAS_OBSERVATIONS_PER_SECOND = ADAS_RX_OBSERVATIONS_PER_SECOND + ADAS_HOST_OBSERVATIONS_PER_SECOND
  SETTINGS_TRACE_MAX_PER_TRIP = 6
  SETTINGS_TRACE_INTERVAL = 30.0
  # Raw samples are kept at 10 Hz outside a button trace. The full-rate trace
  # is bounded in time, memory, and frames, and never transmits a CAN packet.
  BUTTON_TRACE_PRE_NS = 2_000_000_000
  BUTTON_TRACE_POST_NS = 8_000_000_000
  BUTTON_TRACE_MAX_NS = 30_000_000_000
  BUTTON_TRACE_MAX_FRAMES = 20_000
  BUTTON_TRACE_MAX_PER_TRIP = 24
  DIAGNOSTIC_TRACE_MAX_PER_TRIP = 8
  STEERING_TRACE_MAX_PER_TRIP = 8
  STEERING_TRACE_INTERVAL = 10.0
  DIAGNOSTIC_TRACE_INTERVAL = 30.0
  BLINDSPOT_TRACE_MAX_PER_TRIP = 4
  BLINDSPOT_TRACE_INTERVAL = 30.0

  def __init__(self, store, metadata, priority_writer=None):
    self.store, self.metadata = store, metadata
    self.lane_feedback = LX3LaneFeedback()
    self.priority = FirstFaultCapsule(priority_writer or (PriorityCapsuleWriter(store.root) if hasattr(store,'root') else None))
    self.spi_error_counts={}
    self.spi_error_dirty=False
    self.spi_error_last_emit=-math.inf
    self.spi_error_source_ns=None
    self.storage_io_errors=0
    self.storage_disabled=False
    self.trip = None
    self.recording_route = None
    self.stale_route = None
    self.route_observed_ns = 0
    self.last_sample = -math.inf
    self.previous = {}
    self.lead_changes = deque(maxlen=20)
    self.last_event = {}
    self.can_last, self.faults = {}, {}
    self.last_panda_sample = -math.inf
    self.sampled_out = self.stale_packets = 0
    self.stale_can_frames = self.stale_panda_snapshots = 0
    self.storage_dropped = 0
    self.chunk_rotations = 0
    self.max_chunk_rotation_ms = 0.0
    self.state = 'waiting_for_ignition'
    self.trace_pre = deque(maxlen=3000)
    self.trace = None
    self.trace_count = 0
    self.trace_pre_evicted = 0
    self.last_button = None
    self.last_button_edge = {}
    self.last_host_state = None
    self.last_panda_state = None
    self.diagnostic_trace_count = 0
    self.steering_trace_count = 0
    self.last_steering_trace = -math.inf
    self.last_lane_departure = None
    self.last_haptic_request = None
    self.last_blindspot_candidate = None
    self.blindspot_trace_count = 0
    self.last_blindspot_trace = -math.inf
    self.last_diagnostic_trace = -math.inf
    self.adas_state = {}
    self.adas_seen_chunk = {}
    self.adas_chunk_generation = 0
    self.adas_observation_times = {'rx': deque(maxlen=self.ADAS_RX_OBSERVATIONS_PER_SECOND),
                                   'host': deque(maxlen=self.ADAS_HOST_OBSERVATIONS_PER_SECOND)}
    self.adas_observation_count = self.adas_observation_dropped = self.adas_out_of_order = 0
    self.adas_dropped_by_direction = {'rx': 0, 'host': 0}
    self.adas_unknown_fingerprint_frames = self.adas_length_mismatch = 0
    self.adas_dropped_since_previous = 0
    self.settings_trace_count = 0
    self.last_settings_trace = -math.inf
    self.transport_baseline = None
    self.transport_identity = None
    self.transport_report_time = -math.inf
    self.transport_previous = {}
    self.transport_discontinuous = False
    self.transport_seen = set()
    self.transport_gaps = set()
    self.last_observer_tick = None
    self.longitudinal_frames = self.longitudinal_rejected = 0
    self.video_index_stale = self.video_index_dropped = self.video_index_route_mismatch = 0
    self.position_review = DriverPositionReview()
    self.last_position_margin = None

  def trace_active(self, now):
    return self.trace is not None and int(now * 1e9) <= self.trace['until_ns']

  @staticmethod
  def can_row(mono_ns, direction, bus, address, data, source_mono_ns=None, identity=None):
    return {'mono_ns': mono_ns, 'direction': direction, 'bus': bus,
            'address': address, 'dlc': len(data), 'data': data.hex(),
            **({'source_log_mono_ns': source_mono_ns} if source_mono_ns is not None else {}),
            **({'host_tx_identity': identity} if identity else {})}

  def close_trace(self, now, reason):
    if self.trace is not None:
      self.store.append({'kind': 'event', 'name': 'button_trace_end', 'mono_ns': int(now * 1e9),
                         'trace_id': self.trace['id'], 'reason': reason,
                         'frames': self.trace['frames'], 'truncated': self.trace['truncated'],
                         'dropped_full': self.trace['dropped_full'],
                         'stale_packets_delta': self.stale_packets - self.trace['stale_start'],
                         'stale_can_frames_delta': self.stale_can_frames - self.trace['stale_can_start'],
                         'stale_panda_snapshots_delta': self.stale_panda_snapshots - self.trace['stale_panda_start']}, now)
      self.trace = None

  def begin_trace(self, mono_ns, now, label, **details):
    self.trace_count += 1
    self.trace = {'id': uuid.uuid4().hex, 'start_ns': mono_ns,
                  'until_ns': mono_ns + self.BUTTON_TRACE_POST_NS,
                  'frames': 0, 'truncated': False, 'dropped_full': 0,
                  'stale_start': self.stale_packets, 'stale_can_start': self.stale_can_frames,
                  'stale_panda_start': self.stale_panda_snapshots}
    # Retain the existing chunk/reader contract for all bounded trace windows.
    self.store.append({'kind': 'event', 'name': 'button_trace_start', 'mono_ns': mono_ns,
                       'pre_window_before_route_observation': any(
                         mono_ns - self.BUTTON_TRACE_PRE_NS <= row[0] < mono_ns and row[0] < self.route_observed_ns
                         for row in self.trace_pre),
                       'trace_id': self.trace['id'], 'button': label,
                       'pre_ns': self.BUTTON_TRACE_PRE_NS, 'post_ns': self.BUTTON_TRACE_POST_NS,
                       **details}, now)
    for pre_ns, direction, bus, address, data, source_mono_ns, identity in self.trace_pre:
      if mono_ns - self.BUTTON_TRACE_PRE_NS <= pre_ns < mono_ns:
        self.append_trace_frame(self.can_row(pre_ns, direction, bus, address, data, source_mono_ns, identity), now)

  @isolate_diagnostic_storage
  def diagnostic_trigger(self, reason, mono_ns, now, **details):
    if self.metadata.get('car_fingerprint') != 'HYUNDAI_PALISADE_LX3_HEV' or self.state != 'recording':
      return
    if not self.rotate_full_chunk(now):
      self.storage_dropped += 1
      return
    if self.trace is not None and not self.trace_active(now):
      self.close_trace(now, 'window_elapsed')
    if now - self.last_event.get('diagnostic:' + reason, -math.inf) < 5.0:
      return
    self.last_event['diagnostic:' + reason] = now
    steering = reason in ('lane_departure', 'haptic_request', 'oem_fault_edge')
    blindspot = reason == 'blindspot_warning_candidate'
    settings = reason == 'adas_setting_candidate_edge'
    if settings:
      quota_available = self.settings_trace_count < self.SETTINGS_TRACE_MAX_PER_TRIP
      last_trace, interval = self.last_settings_trace, self.SETTINGS_TRACE_INTERVAL
    elif blindspot:
      quota_available = self.blindspot_trace_count < self.BLINDSPOT_TRACE_MAX_PER_TRIP
      last_trace, interval = self.last_blindspot_trace, self.BLINDSPOT_TRACE_INTERVAL
    elif steering:
      quota_available = self.steering_trace_count < self.STEERING_TRACE_MAX_PER_TRIP
      last_trace, interval = self.last_steering_trace, self.STEERING_TRACE_INTERVAL
    else:
      quota_available = (self.diagnostic_trace_count - self.steering_trace_count - self.blindspot_trace_count - self.settings_trace_count
                         < self.DIAGNOSTIC_TRACE_MAX_PER_TRIP)
      last_trace, interval = self.last_diagnostic_trace, self.DIAGNOSTIC_TRACE_INTERVAL
    if self.trace is None and quota_available and now - last_trace >= interval:
      self.begin_trace(mono_ns, now, 'diagnostic:' + reason, trigger=reason, trigger_details=details)
      self.diagnostic_trace_count += 1
      if settings:
        self.settings_trace_count += 1
        self.last_settings_trace = now
      elif blindspot:
        self.blindspot_trace_count += 1
        self.last_blindspot_trace = now
      elif steering:
        self.steering_trace_count += 1
        self.last_steering_trace = now
      else:
        self.last_diagnostic_trace = now
    # Sustained SPI errors cannot continually extend a window or consume the
    # reserved physical-button window quota. Ordinary bounded samples continue.
    self.store.append({'kind': 'event', 'name': 'diagnostic_trace_trigger', 'mono_ns': mono_ns,
                       'observed_mono_ns': int(now * 1e9), 'reason': reason,
                       'trace_id': self.trace['id'] if self.trace_active(now) else None,
                       'classification': 'observation_not_causal_diagnosis', **details}, now)

  @isolate_diagnostic_storage
  def observer_tick(self, now):
    before = self.last_observer_tick
    self.last_observer_tick = now
    if before is not None and now - before > .3:
      self.diagnostic_trigger('observer_gap', int(now * 1e9), now,
                              elapsed_s=now-before, meaning='collector_gap_not_producer_outage_proof',
                              pre_window_may_be_sparse_due_to_collector_gap=True)

  def button_edges(self, bus, address, data, mono_ns, now, direction):
    if (self.metadata.get('car_fingerprint') != 'HYUNDAI_PALISADE_LX3_HEV' or
        direction != 'rx' or bus != 0 or address != 0x10B or len(data) != 16):
      return
    # LX3 DBC CRUISE_BUTTONS_ALT2: CRUISE_BUTTONS 83|4@0, LFA_BTN 87|1@0.
    # This is the physical input, never sendcan or a Panda TX echo.
    raw = data[10] & 0x0F
    lfa = bool(data[10] & 0x80)
    previous = self.last_button
    self.last_button = (raw, lfa)
    if previous is None:
      return
    candidates = []
    if lfa and not previous[1]:
      candidates.append('lfa')
    if raw != previous[0] and raw in (1, 2, 3, 4, 8):
      candidates.append({1: 'res_accel', 2: 'set_decel', 3: 'gap',
                         4: 'cancel', 8: 'cruise_main'}[raw])
    for button in candidates:
      # The main value can flicker 8/0 within one held press. Keep every raw
      # frame in the trace while grouping its repeated edges for 300 ms.
      if mono_ns - self.last_button_edge.get(button, -10**18) < 300_000_000:
        continue
      self.last_button_edge[button] = mono_ns
      if self.trace is not None and mono_ns > self.trace['until_ns']:
        self.close_trace(now, 'window_elapsed')
      if self.trace is not None and mono_ns > self.trace['start_ns'] + self.BUTTON_TRACE_MAX_NS:
        self.close_trace(now, 'maximum_window')
      if self.trace is None and self.trace_count - self.diagnostic_trace_count < self.BUTTON_TRACE_MAX_PER_TRIP:
        self.begin_trace(mono_ns, now, button)
      if self.trace is not None:
        self.trace['until_ns'] = min(self.trace['start_ns'] + self.BUTTON_TRACE_MAX_NS,
                                     mono_ns + self.BUTTON_TRACE_POST_NS)
      self.store.append({'kind': 'event', 'name': 'physical_button_edge',
                         'mono_ns': mono_ns, 'button': button, 'raw_cruise': raw,
                         'lfa_btn': lfa, 'trace_id': self.trace['id'] if self.trace else None,
                         'source': 'rx_bus0_0x10B'}, now)

  def append_trace_frame(self, row, now):
    if self.trace is None or self.trace['truncated']:
      return
    if not self.rotate_full_chunk(now):
      self.trace['dropped_full'] += 1
      self.storage_dropped += 1
      return
    if self.trace['frames'] >= self.BUTTON_TRACE_MAX_FRAMES:
      self.trace['truncated'] = True
      self.store.append({'kind': 'event', 'name': 'button_trace_truncated',
                         'mono_ns': int(now * 1e9), 'trace_id': self.trace['id'],
                         'reason': 'frame_limit'}, now)
      return
    if self.store.append({'kind': 'button_trace_can', 'trace_id': self.trace['id'], **row}, now) is False:
      self.trace['dropped_full'] += 1
      self.storage_dropped += 1
    else:
      self.trace['frames'] += 1

  def chunk_metadata(self, now):
    return {**self.metadata, 'route': self.recording_route, 'trip_id': self.trip, 'mono_ns': int(now * 1e9),
            'route_observed_mono_ns': self.route_observed_ns,
            'utc_ns': time.time_ns(), 'capture': 'sampled_evidence',
            'full_can_source': 'rlog_not_copied_by_this_recorder'}

  def rotate_full_chunk(self, now):
    if not self.store.full(now):
      return True
    started = time.monotonic()
    self.store.seal('rotation')
    ready = self.store.begin(self.chunk_metadata(now), now)
    if ready:
      self.adas_chunk_generation += 1
    self.chunk_rotations += 1
    self.max_chunk_rotation_ms = max(self.max_chunk_rotation_ms, (time.monotonic() - started) * 1000)
    if not ready:
      self.state = self.store.error
    return ready

  def event(self, name, now, **details):
    if now - self.last_event.get(name, -math.inf) < 1:
      return
    self.last_event[name] = now
    self.store.append({'kind': 'event', 'name': name, 'mono_ns': int(now * 1e9), **details}, now)

  @isolate_diagnostic_storage
  def update(self, services, now):
    ignition_fresh = fresh(services, 'deviceState', now, 3)
    started = ignition_fresh and services['deviceState']['data'].get('started') is True
    if not started:
      reason = 'ignition_off' if ignition_fresh else 'ignition_unknown'
      if ignition_fresh and self.recording_route is not None:
        # CurrentRoute is not cleared offroad. Only a confirmed off marks the
        # completed route stale; a missing deviceState must still recover it.
        self.stale_route, self.recording_route = self.recording_route, None
      if not self.storage_disabled and self.state == 'recording':
        for row in self.position_review.finish(now,reason):
          self.store.append({'kind':'event','name':'driver_position_review','mono_ns':int(now*1e9),**row},now)
        self.lane_feedback.flush(self.store, now, self.metadata.get('car_fingerprint'), final=True)
      self.lane_feedback = LX3LaneFeedback()
      self.priority.finish(now,reason)
      if not self.storage_disabled:self.close_trace(now, reason)
      else:self.trace = None
      if not self.storage_disabled:self.store.seal(reason)
      self.trip = None
      self.state = reason
      return
    if self.trip is None:
      self.trip = uuid.uuid4().hex
      self.priority.begin(self.trip,self.metadata)
      self.spi_error_counts={}
      self.spi_error_dirty=False
      self.spi_error_last_emit=-math.inf
      self.route_observed_ns = int(now * 1e9)
      self.previous, self.can_last, self.faults, self.last_event = {}, {}, {}, {}
      self.last_panda_sample = -math.inf
      self.lead_changes.clear()
      self.last_sample = -math.inf
      self.trace_pre.clear()
      self.trace = None
      self.trace_count = self.trace_pre_evicted = 0
      self.last_button = self.last_host_state = self.last_panda_state = None
      self.last_button_edge.clear()
      self.diagnostic_trace_count = 0
      self.steering_trace_count = 0
      self.last_steering_trace = -math.inf
      self.last_lane_departure = self.last_haptic_request = None
      self.last_blindspot_candidate = None
      self.blindspot_trace_count = 0
      self.last_blindspot_trace = -math.inf
      self.last_diagnostic_trace = -math.inf
      self.adas_state.clear()
      self.adas_seen_chunk.clear()
      self.adas_chunk_generation = 0
      for bucket in self.adas_observation_times.values(): bucket.clear()
      self.adas_observation_count = self.adas_observation_dropped = self.adas_out_of_order = 0
      self.adas_dropped_by_direction = {'rx': 0, 'host': 0}
      self.adas_unknown_fingerprint_frames = self.adas_length_mismatch = 0
      self.adas_dropped_since_previous = 0
      self.settings_trace_count = 0
      self.last_settings_trace = -math.inf
      self.transport_baseline = self.transport_identity = None
      self.transport_report_time = -math.inf
      self.transport_previous = {}
      self.transport_discontinuous = False
      self.transport_seen = set()
      self.transport_gaps = set()
      self.last_observer_tick = None
      self.chunk_rotations = 0
      self.max_chunk_rotation_ms = 0.0
      self.position_review.reset()
      self.last_position_margin = None
    self.priority.context(services,now)
    self.spi_error_flush(now)
    if self.storage_disabled:
      self.state='storage_io_error'
      return
    route = self.metadata.get('route')
    route = None if route == self.stale_route else route
    route_rotation_started = None
    if route != self.recording_route:
      # loggerd can change route without an ignition-off sample. A chunk has
      # one immutable route header; never append the next route below it.
      if self.store.stream is not None:
        route_rotation_started = time.monotonic()
      if self.priority.trigger is not None:self.priority.finish(now,'route_changed')
      for row in self.position_review.finish(now,'route_changed'):
        self.store.append({'kind':'event','name':'driver_position_review','mono_ns':int(now*1e9),**row},now)
      self.position_review.reset()
      self.last_position_margin = None
      self.lane_feedback.flush(self.store, now, self.metadata.get('car_fingerprint'), final=True)
      self.lane_feedback = LX3LaneFeedback()
      self.close_trace(now, 'route_changed')
      self.store.seal('route_changed')
      # Same-boot native pre-event evidence remains useful. Its source clock
      # and the trace-start annotation expose pre-observation coverage.
      self.last_sample = -math.inf
      self.recording_route = route
      self.route_observed_ns = int(now * 1e9)
      self.adas_state.clear()
      self.adas_seen_chunk.clear()
    if self.trace is not None and not self.trace_active(now):
      self.close_trace(now, 'window_elapsed')
    ready = self.rotate_full_chunk(now)
    if ready:
      opening = self.store.stream is None
      ready = self.store.begin(self.chunk_metadata(now), now)
      if ready and opening:
        self.adas_chunk_generation += 1
    if route_rotation_started is not None:
      self.chunk_rotations += 1
      self.max_chunk_rotation_ms = max(self.max_chunk_rotation_ms, (time.monotonic() - route_rotation_started) * 1000)
    if not ready:
      self.state = self.store.error
      return
    self.state = 'recording'
    self.lane_feedback.flush(self.store, now, self.metadata.get('car_fingerprint'))
    if now - self.last_sample < (.05 if self.trace_active(now) else .2):
      return
    mode = control_mode(services, now)
    sample = {'kind': 'sample', 'mono_ns': int(now * 1e9), 'mode': mode, 'services': services,
              'trace_id': self.trace['id'] if self.trace_active(now) else None,
              'sampled_out': self.sampled_out, 'stale_can_packets': self.stale_packets,
              'stale_can_frames': self.stale_can_frames, 'stale_panda_snapshots': self.stale_panda_snapshots,
              'storage_dropped': self.storage_dropped, 'dropped_no_stream': self.store.dropped_no_stream,
              'adas_state_evidence': {'observations': self.adas_observation_count,
                                      'dropped': self.adas_observation_dropped,
                                      'dropped_by_direction': self.adas_dropped_by_direction.copy(),
                                      'out_of_order': self.adas_out_of_order,
                                      'unknown_fingerprint_frames': self.adas_unknown_fingerprint_frames,
                                      'length_mismatch': self.adas_length_mismatch},
              'route': self.recording_route}
    self.store.append(sample, now)
    cs = services.get('carState', {}).get('data', {})
    cc = services.get('carControl', {}).get('data', {})
    sd = services.get('selfdriveState', {}).get('data', {})
    if self.metadata.get('car_fingerprint') == 'HYUNDAI_PALISADE_LX3_HEV':
      for row in self.position_review.observe(services,now,self.last_position_margin):
        self.store.append({'kind':'event','name':'driver_position_review','mono_ns':int(now*1e9),
                           'route':self.recording_route,'trip_id':self.trip,**row},now)
    # A side-object flag plus a same-side blinker is only a search candidate.
    # It does not identify rear closing speed, an audible warning, or vibration.
    keys = ('leftBlinker', 'rightBlinker', 'leftBlindspot', 'rightBlindspot')
    if (fresh(services, 'carState', now, .3) and services['carState'].get('alive', True) is True
        and all(type(cs.get(key)) is bool for key in keys)):
      candidate = (cs['leftBlinker'] and cs['leftBlindspot'], cs['rightBlinker'] and cs['rightBlindspot'])
      before = self.last_blindspot_candidate
      if any(candidate) and (before is None or any(value and not old for value, old in zip(candidate, before))):
        self.diagnostic_trigger('blindspot_warning_candidate', services['carState']['mono_ns'], now,
                                left=candidate[0], right=candidate[1], initial_observation=before is None,
                                v_ego=cs.get('vEgo'), lat_active=cc.get('latActive'), long_active=cc.get('longActive'),
                                warning_confirmed=False, haptic_confirmed=False,
                                meaning='same_side_blinker_and_object_not_rear_approach_or_actuation_proof',
                                unknown_address_search='match_full_rlog_on_PC')
      self.last_blindspot_candidate = candidate
    else:
      self.last_blindspot_candidate = None
    if fresh(services, 'carControl', now):
      hud = cc.get('hudControl') or {}
      left, right = hud.get('leftLaneDepart'), hud.get('rightLaneDepart')
      if type(left) is bool and type(right) is bool:
        departure = (left, right)
        if departure != self.last_lane_departure and any(departure):
          self.diagnostic_trigger('lane_departure', services['carControl']['mono_ns'], now,
                                  left=left, right=right, lat_active=cc.get('latActive'),
                                  audible_alert=hud.get('audibleAlert'),
                                  meaning='host_departure_detection_not_oem_fault_proof')
        self.last_lane_departure = departure
    if (self.metadata.get('car_fingerprint') == 'HYUNDAI_PALISADE_LX3_HEV' and
        all(fresh(services, key, now) for key in ('carState', 'carControl', 'selfdriveState'))):
      host = {'cruise_available': cs.get('cruiseState', {}).get('available'),
              'cruise_enabled': cs.get('cruiseState', {}).get('enabled'),
              'lat_enabled': cs.get('latEnabled'), 'steer_fault_temporary': cs.get('steerFaultTemporary'),
              'steer_fault_permanent': cs.get('steerFaultPermanent'),
              'can_valid': cs.get('canValid'), 'control_enabled': cc.get('enabled'),
              'lat_active': cc.get('latActive'), 'long_active': cc.get('longActive'),
              'alert_type': sd.get('alertType')}
      if self.last_host_state is not None:
        sources = {'cruise_available': 'carState', 'cruise_enabled': 'carState',
                   'lat_enabled': 'carState', 'steer_fault_temporary': 'carState',
                   'steer_fault_permanent': 'carState', 'can_valid': 'carState',
                   'control_enabled': 'carControl', 'lat_active': 'carControl',
                   'long_active': 'carControl', 'alert_type': 'selfdriveState'}
        for field, value in host.items():
          before = self.last_host_state.get(field)
          if value != before:
            source = sources[field]
            self.store.append({'kind': 'event', 'name': 'host_state_edge',
                               'mono_ns': services[source]['mono_ns'], 'observed_mono_ns': int(now * 1e9),
                               'source': source, 'field': field, 'before': before, 'after': value,
                               'trace_id': self.trace['id'] if self.trace_active(now) else None}, now)
      self.last_host_state = host
    radar = services.get('radarState', {}).get('data', {})
    current = {'mode': mode}
    if mode != 'unknown' and isinstance(cs.get('vEgo'), (int, float)) and cs['vEgo'] > 2:
      current.update(brake=bool(cs.get('brakePressed')), override=bool(cs.get('steeringPressed') and cc.get('latActive')),
                     hard_deceleration=cs.get('aEgo', 0) is not None and cs.get('aEgo', 0) < -2.5)
    if fresh(services, 'radarState', now):
      current['lead'] = bool(radar.get('leadOne', {}).get('status'))
    if self.previous.get('mode') != mode:
      self.event('control_mode', now, before=self.previous.get('mode'), after=mode)
    for field in ('brake', 'override', 'hard_deceleration'):
      if current.get(field) and not self.previous.get(field):
        self.event(field, now, mode=mode, classification='review_candidate_not_preference')
    if 'lead' in current and 'lead' in self.previous and current['lead'] != self.previous['lead']:
      self.lead_changes.append(now)
      if sum(now - t <= 10 for t in self.lead_changes) >= 4:
        self.event('lead_flicker_candidate', now, classification='target_change_or_dropout_unconfirmed')
    self.previous, self.last_sample = current, now

  def adas_observation(self, bus, address, data, mono_ns, now, direction, source_mono_ns, identity):
    spec = self.ADAS_STATE_FIELDS.get(address)
    if self.metadata.get('car_fingerprint') != 'HYUNDAI_PALISADE_LX3_HEV' or spec is None:
      return
    if len(data) != spec[0]:
      self.adas_length_mismatch += 1
      return
    key = direction, bus, address
    previous = self.adas_state.get(key)
    if previous is None and len(self.adas_state) >= 128:
      self.adas_observation_dropped += 1
      self.adas_dropped_by_direction['rx' if direction == 'rx' else 'host'] += 1
      self.adas_dropped_since_previous += 1
      return
    if previous is not None and mono_ns < previous[0]:
      self.adas_out_of_order += 1
      return
    bits = int.from_bytes(data, 'little')
    fields = {name: (bits >> start) & ((1 << size)-1) for name, start, size in spec[1]}
    self.adas_state[key] = mono_ns, fields
    gap = previous is not None and mono_ns-previous[0] > 1_000_000_000
    new_chunk = self.adas_seen_chunk.get(key) != self.adas_chunk_generation
    if previous is not None and fields == previous[1] and not gap and not new_chunk:
      return
    before = previous[1] if previous is not None and not gap and not new_chunk else None
    # Preserve short button pulses even between the 10 Hz raw samples. A
    # noisy stream must not turn this into unbounded full CAN recording.
    bucket = self.adas_observation_times['rx' if direction == 'rx' else 'host']
    while bucket and now-bucket[0] >= 1.0:
      bucket.popleft()
    if len(bucket) >= bucket.maxlen:
      self.adas_observation_dropped += 1
      self.adas_dropped_by_direction['rx' if direction == 'rx' else 'host'] += 1
      self.adas_dropped_since_previous += 1
      return
    bucket.append(now)
    generation = self.adas_chunk_generation
    changed = [name for name in fields if before is not None and fields[name] != before[name]]
    setting_fields = {0x160: {'AEB_SETTING'}, 0x1E0: {'HDA_OptUsmSta', 'LFA_OptUsmSta'}}
    # Only an observed settings-candidate edge opens its own bounded window.
    # Automatic host button pulses never open or prolong a window themselves.
    if direction == 'rx' and set(changed) & setting_fields.get(address, set()):
      self.diagnostic_trigger('adas_setting_candidate_edge', mono_ns, now, bus=bus,
                              address=address, changed_fields=changed,
                              meaning='raw_candidate_not_user_action_or_setting_ack')
    # Copying the bounded pre-window can rotate a chunk. Its first state must
    # be self-contained even if rolling retention removes the previous chunk.
    if generation != self.adas_chunk_generation:
      new_chunk, before = True, None
    row = {'kind': 'event', 'name': 'adas_state_observation',
           **self.can_row(mono_ns, direction, bus, address, data, source_mono_ns, identity),
           'observed_mono_ns': int(now*1e9), 'fields': fields, 'before': before,
           'phase': ('baseline_after_gap' if gap else 'baseline' if previous is None
                     else 'baseline_chunk_boundary' if new_chunk else 'edge'),
           'previous_mono_ns': previous[0] if previous is not None else None,
           'same_timestamp_as_previous': previous is not None and mono_ns == previous[0],
           'classification': 'dbc_candidate_not_setting_ack_or_cause',
           'integrity': 'not_validated_by_recorder',
           'dropped_since_previous': self.adas_dropped_since_previous,
           'coverage_counters': {'stale_can_frames': self.stale_can_frames,
                                 'observation_dropped': self.adas_observation_dropped,
                                 'dropped_by_direction': self.adas_dropped_by_direction.copy(),
                                 'out_of_order': self.adas_out_of_order,
                                 'unknown_fingerprint_frames': self.adas_unknown_fingerprint_frames,
                                 'length_mismatch': self.adas_length_mismatch},
           'observation_index': self.adas_observation_count+1,
           'trace_id': self.trace['id'] if self.trace_active(now) else None}
    if self.store.append(row, now) is False:
      self.adas_observation_dropped += 1
      self.adas_dropped_by_direction['rx' if direction == 'rx' else 'host'] += 1
      self.adas_dropped_since_previous += 1
    else:
      self.adas_observation_count += 1
      self.adas_seen_chunk[key] = self.adas_chunk_generation
      self.adas_dropped_since_previous = 0

  @isolate_diagnostic_storage
  def can_frame(self, bus, address, data, mono_ns, now, direction='rx', source_mono_ns=None, identity=None):
    priority_direction = ('tx_rejected' if bus>=192 else 'tx_echo' if bus>=128 else direction) if direction=='rx' else direction
    self.priority.can_frame(bus,address,data,mono_ns,now,priority_direction,source_mono_ns)
    if self.state == 'recording':
      self.lane_feedback.observe(bus, address, data, mono_ns, now, priority_direction,
                                 source_mono_ns, self.metadata.get('car_fingerprint'))
    if address in LX3LaneFeedback.EXTRA:
      return
    if (self.state == 'recording' and self.metadata.get('car_fingerprint') is None
        and address in self.ADAS_STATE_FIELDS):
      self.adas_unknown_fingerprint_frames += 1
    if (address not in self.ADDRESSES or not 0 <= bus < 256 or len(data) > 64 or
        (address in self.LX3_ONLY_ADDRESSES and self.metadata.get('car_fingerprint') != 'HYUNDAI_PALISADE_LX3_HEV')):
      return
    if self.state != 'recording':
      if self.state == 'storage_full_preserving_records' and 0 <= now - mono_ns / 1e9 <= .5:
        self.storage_dropped += 1
        if self.trace_active(now) and address in self.TRACE_ADDRESSES:
          self.trace['dropped_full'] += 1
      return
    if not 0 <= now - mono_ns / 1e9 <= .5:
      self.stale_packets += 1
      self.stale_can_frames += 1
      return
    # Continue a bounded trace across chunks instead of dropping the rest of
    # this receive burst until the next context tick. Quota/free-space checks
    # still apply, and their failures remain explicit loss, not success.
    if not self.rotate_full_chunk(now):
      if self.trace_active(now) and address in self.TRACE_ADDRESSES:
        self.trace['dropped_full'] += 1
      self.storage_dropped += 1
      return
    if direction == 'rx':
      if bus >= 192:
        direction = 'tx_rejected'
      elif bus >= 128:
        direction = 'tx_echo'
    self.adas_observation(bus, address, data, mono_ns, now, direction, source_mono_ns, identity)
    self.button_edges(bus, address, data, mono_ns, now, direction)
    if address == 0x162 and len(data) == 32 and direction == 'tx_requested':
      vibrate = bool(data[6] & 0x10)  # DBC 52|1@0, meaning still needs LX3 qualification.
      if vibrate and self.last_haptic_request is not True:
        self.diagnostic_trigger('haptic_request', mono_ns, now,
                                bus=bus,
                                meaning='host_bit_request_not_ecu_ack_or_motor_response')
      self.last_haptic_request = vibrate
    key = (direction, bus, address, len(data))
    fault_changed = False
    if address == 0x162 and len(data) == 32 and self.metadata.get('car_fingerprint') == 'HYUNDAI_PALISADE_LX3_HEV':
      bits = int.from_bytes(data, 'little')
      value = ((bits >> 219) & 7, (bits >> 246) & 7)
      before = self.faults.get(key)
      fault_changed = value != before
      if fault_changed:
        # TX echo/request observations are not evidence that the OEM ECU
        # originated a fault. Only a physical RX observation opens this window.
        if direction == 'rx' and ((before is not None and value != before) or any(value)):
          self.diagnostic_trigger('oem_fault_edge', mono_ns, now, bus=bus, before=before, after=value)
        self.store.append({'kind': 'event', 'name': 'oem_fault_observation', 'mono_ns': mono_ns,
                           'direction': direction, 'bus': bus, 'before': before, 'after': value,
                           'trace_id': self.trace['id'] if self.trace_active(now) else None,
                           'semantic_status': 'dbc_definition_not_causal_diagnosis'}, now)
      self.faults[key] = value
    if address in self.TRACE_ADDRESSES:
      if self.trace_active(now):
        self.append_trace_frame(self.can_row(mono_ns, direction, bus, address, data, source_mono_ns, identity), now)
      if len(self.trace_pre) == self.trace_pre.maxlen:
        self.trace_pre_evicted += 1
      self.trace_pre.append((mono_ns, direction, bus, address, data, source_mono_ns, identity))
      while self.trace_pre and mono_ns - self.trace_pre[0][0] > self.BUTTON_TRACE_PRE_NS:
        self.trace_pre.popleft()
    if key not in self.can_last and len(self.can_last) >= 128:
      self.sampled_out += 1
      return
    if now - self.can_last.get(key, -math.inf) < .1 and not fault_changed:
      self.sampled_out += 1
      return
    self.can_last[key] = now
    self.store.append({'kind': 'can_sample', **self.can_row(mono_ns, direction, bus, address, data, source_mono_ns, identity)}, now)

  @isolate_diagnostic_storage
  def panda_snapshot(self, states, mono_ns, now, source_mono_ns=None):
    self.priority.panda(states,mono_ns,now)
    if not states:
      return
    if self.state != 'recording':
      if self.state == 'storage_full_preserving_records' and 0 <= now - mono_ns / 1e9 <= .5:
        self.storage_dropped += 1
      return
    if not 0 <= now - mono_ns / 1e9 <= .5:
      self.stale_packets += 1
      self.stale_panda_snapshots += 1
      return
    if not self.rotate_full_chunk(now):
      self.storage_dropped += 1
      return
    current = states[0]
    fields = ('controls_allowed', 'rx_checks_invalid', 'rx_overflow', 'tx_overflow',
              'tx_blocked', 'safety_model', 'safety_param', 'lx3_authority_state')
    # Cumulative counters remain visible in periodic samples. Their sustained
    # growth must not turn ordinary recording into full-rate health logging.
    edge_fields = ('controls_allowed', 'rx_checks_invalid', 'safety_model', 'safety_param', 'lx3_authority_state')
    changed = self.last_panda_state is not None and any(
      self.last_panda_state.get(field) != current.get(field) for field in edge_fields)
    # Keep ordinary sampling bounded, but preserve received LX3 authority or
    # configuration changes even when a short pulse falls between periodic samples.
    lx3_edge = self.metadata.get('car_fingerprint') == 'HYUNDAI_PALISADE_LX3_HEV' and changed
    if now - self.last_panda_sample < (.1 if self.trace_active(now) else .5) and not lx3_edge:
      if self.metadata.get('car_fingerprint') == 'HYUNDAI_PALISADE_LX3_HEV':
        self.transport_observation(current, mono_ns, now)
      return
    self.last_panda_sample = now
    self.store.append({'kind': 'panda_snapshot', 'mono_ns': mono_ns, 'states': states[:4],
                       **({'source_log_mono_ns': source_mono_ns} if source_mono_ns is not None else {}),
                       'trace_id': self.trace['id'] if self.trace_active(now) else None}, now)
    edge_details = {}
    if self.last_panda_state is not None:
      for field in fields:
        before, after = self.last_panda_state.get(field), current.get(field)
        if before != after:
          edge_details[field] = {'before': before, 'after': after}
          self.store.append({'kind': 'event', 'name': 'panda_state_edge', 'mono_ns': mono_ns,
                             'field': field, 'before': before, 'after': after,
                             'trace_id': self.trace['id'] if self.trace_active(now) else None}, now)
    self.last_panda_state = current.copy()
    # Preserve the first state/cause before copying the pre-window, which may
    # exhaust a small chunk. Full-rate evidence must not displace its trigger.
    if lx3_edge:
      self.diagnostic_trigger('panda_authority_edge', mono_ns, now, changes=edge_details)
    if self.metadata.get('car_fingerprint') == 'HYUNDAI_PALISADE_LX3_HEV':
      self.transport_observation(current, mono_ns, now)

  @isolate_diagnostic_storage
  def spi_host_stats(self, fields, source_mono_ns, now):
    if self.trip is None or self.metadata.get('car_fingerprint')!='HYUNDAI_PALISADE_LX3_HEV':return
    name='spi_profile_stats' if 'profile' in fields else 'spi_host_stats'
    row={'kind':'event','name':name,'mono_ns':int(now*1e9),
      'source_log_mono_ns':source_mono_ns,'counters':dict(fields),
      'timestamp_scope':'observed_host_time_and_unmodified_native_mono_ms'}
    self.priority.latest_spi[name]=row
    if not self.priority.complete:self.priority._put(row)
    if self.state=='recording' and self.rotate_full_chunk(now):self.store.append(row,now)

  @isolate_diagnostic_storage
  def spi_error_observation(self,category,source_mono_ns,now):
    if self.trip is None or self.metadata.get('car_fingerprint')!='HYUNDAI_PALISADE_LX3_HEV':return
    self.spi_error_counts[category]=self.spi_error_counts.get(category,0)+1
    self.spi_error_dirty=True
    self.spi_error_source_ns=source_mono_ns
    self.spi_error_flush(now)

  def spi_error_flush(self,now):
    if self.trip is None or not self.spi_error_dirty or now-self.spi_error_last_emit<1:return
    self.spi_error_last_emit=now
    self.spi_error_dirty=False
    row={'kind':'event','name':'spi_log_observations','mono_ns':int(now*1e9),
      'source_log_mono_ns':self.spi_error_source_ns,'counts':dict(self.spi_error_counts),
      'scope':'sampled_received_log_messages_not_complete_native_error_counter'}
    self.priority.latest_spi['legacy_log_observations']=row
    if not self.priority.complete:self.priority._put(row)
    if self.state=='recording' and self.rotate_full_chunk(now):self.store.append(row,now)

  def transport_observation(self, current, mono_ns, now):
    identity = (current.get('safety_model'), current.get('safety_param'),
                (current.get('lx3_authority_state') or {}).get('epoch'))
    counters = {key: current[key] for key in ('spi_checksum_errors', 'rx_overflow', 'tx_overflow', 'tx_blocked')
                if isinstance(current.get(key), int) and current[key] >= 0}
    if self.transport_baseline is None or identity != self.transport_identity:
      self.transport_identity, self.transport_baseline = identity, counters
      self.transport_previous = counters
      self.transport_discontinuous = False
      self.transport_seen = set(counters)
      self.transport_gaps = set()
      self.transport_report_time = now
      self.store.append({'kind': 'event', 'name': 'transport_counter_baseline', 'mono_ns': mono_ns,
                         'boot_id': self.metadata.get('boot_id'), 'identity': identity, 'counters': counters,
                         'spi_saturated': counters.get('spi_checksum_errors') == 65535}, now)
      return
    if any(after < self.transport_previous.get(key, after) for key, after in counters.items()):
      self.transport_discontinuous = True
    self.transport_previous = counters
    self.transport_gaps.update(self.transport_seen - set(counters))
    if counters == self.transport_baseline and not self.transport_gaps:
      return
    # An initial increase opens a bounded window immediately. Subsequent
    # summaries aggregate five seconds instead of creating per-packet records.
    elapsed = now - self.transport_report_time
    if elapsed < 5.0 and now - self.last_event.get('diagnostic:transport_counter_change', -math.inf) < 5.0:
      return
    changes = {}
    for key in self.transport_baseline.keys() | counters.keys():
      after = counters.get(key)
      before = self.transport_baseline.get(key)
      if before == after and key not in self.transport_gaps:
        continue
      if after is None or before is None or key in self.transport_gaps:
        status = 'counter_missing' if after is None else ('counter_returned' if key in self.transport_seen else 'counter_first_observed')
        changes[key] = {'before': before, 'after': after, 'status': status, 'delta': None, 'rate_per_s': None}
        continue
      saturated = key == 'spi_checksum_errors' and (before == 65535 or after == 65535)
      discontinuous = self.transport_discontinuous or after < before
      status = 'decreased_reset_or_wrap' if discontinuous else ('saturated_lower_bound' if saturated else 'increased')
      changes[key] = {'before': before, 'after': after, 'status': status,
                      'delta': after-before if after >= before and not discontinuous else None,
                      'rate_per_s': (after-before)/elapsed if after > before and not saturated and not discontinuous and elapsed >= 1.0 else None}
    if changes:
      self.diagnostic_trigger('transport_counter_change', mono_ns, now, elapsed_s=elapsed, changes=changes,
                              spi_meaning='aggregate_counter_not_proof_of_can_corruption_or_queue_lag')
    self.transport_baseline, self.transport_report_time = counters, now
    self.transport_discontinuous = False
    self.transport_seen.update(counters)
    self.transport_gaps.clear()

  @isolate_diagnostic_storage
  def longitudinal_evidence(self, row, source_ns, now):
    """Forward bounded producer evidence through the existing phone export."""
    if (self.metadata.get('car_fingerprint') != 'HYUNDAI_PALISADE_LX3_HEV'
        or self.state != 'recording'):
      return
    if (not isinstance(row, dict) or row.get('schema') != 1
        or type(row.get('mono_ns')) is not int or not 0 <= now - row['mono_ns']/1e9 <= 1.
        or row['mono_ns'] < self.route_observed_ns
        or not isinstance(row.get('producer'), str) or len(row['producer']) != 32
        or type(row.get('sequence')) is not int or row['sequence'] <= 0):
      self.longitudinal_rejected += 1
      return
    try:
      if len(json.dumps(row, separators=(',', ':'), allow_nan=False).encode()) > 32768:
        raise ValueError('oversized evidence')
    except (TypeError, ValueError):
      self.longitudinal_rejected += 1
      return
    if not self.rotate_full_chunk(now):
      self.storage_dropped += 1
      return
    self.store.append({**row, 'kind': 'longitudinal_evidence', 'source_log_mono_ns': source_ns,
                       'route': self.recording_route,
                       'trip_id': self.trip, 'boot_id': self.metadata.get('boot_id')}, now)
    self.longitudinal_frames += 1

  @isolate_diagnostic_storage
  def lateral_evidence(self, row, source_ns, now):
    # Existing event envelope keeps older HUD/PC receivers compatible. This is
    # evidence of a planner request, never a physical displacement or ECU ACK.
    if self.metadata.get('car_fingerprint') != 'HYUNDAI_PALISADE_LX3_HEV' or self.state != 'recording':
      return
    if (not isinstance(row, dict) or row.get('schema') != 1
        or type(row.get('mono_ns')) is not int or row['mono_ns'] < self.route_observed_ns
        or not 0 <= now - row['mono_ns']/1e9 <= 1.):
      return
    try:
      if len(json.dumps(row, separators=(',', ':'), allow_nan=False).encode()) > 16384:
        return
    except (TypeError, ValueError):
      return
    if now - self.last_event.get('lateral_margin_evidence', -math.inf) < .5:
      return
    if not self.rotate_full_chunk(now):
      self.storage_dropped += 1
      return
    self.last_event['lateral_margin_evidence'] = now
    self.last_position_margin = {key:row.get(key) for key in
      ('mono_ns','applied','reason','lane_mode','lane_mode_gate','input_valid','effective_lane_speed')}
    self.store.append({'kind': 'event', 'name': 'lateral_margin_evidence', 'mono_ns': row['mono_ns'],
                       'source_log_mono_ns': source_ns, 'route': self.recording_route,
                       'trip_id': self.trip, 'boot_id': self.metadata.get('boot_id'), 'evidence': row}, now)

  @isolate_diagnostic_storage
  def video_index(self, index, source_ns, now, observed_route, observed_ns, native_offset_ns):
    """Preserve native clock evidence only with a qualified current route."""
    if self.state != 'recording':
      return
    if not 0. <= now - (source_ns - native_offset_ns) / 1e9 <= .5:
      self.video_index_stale += 1
      return
    if (self.recording_route is None or observed_route != self.recording_route
        or int(index['timestampSof']) - native_offset_ns < self.route_observed_ns):
      self.video_index_route_mismatch += 1
      return
    if self.rotate_full_chunk(now):
      self.store.append({'kind': 'video_index', 'index': index, 'route': self.recording_route,
                         'route_observed_mono_ns': observed_ns, 'source_log_mono_ns': source_ns,
                         'native_clock_offset_ns': native_offset_ns}, now)
    else:
      self.video_index_dropped += 1

  @isolate_diagnostic_storage
  def _finish_fault_history(self):
    if self.state == 'recording' and self.metadata.get('car_fingerprint') == LX3LaneFeedback.MODEL:
      self.lane_feedback.history.flush(self.store, time.monotonic(), True)

  def close(self):
    self.priority.finish(time.monotonic(),'recorder_closed')
    if self.priority.sink is not None:self.priority.sink.close()
    if not self.storage_disabled:
      self._finish_fault_history()
    if not self.storage_disabled:
      self.close_trace(time.monotonic(), 'server_shutdown')
      self.store.seal('server_shutdown')
    self.state = 'stopped'

  def status(self):
    return {'state': self.state, 'trip_id': self.trip, 'recording_route': self.recording_route,
            'bytes': self.store.usage, 'quota': self.store.quota,
            'error': self.store.error, 'sampled_out': self.sampled_out, 'stale_can_packets': self.stale_packets,
            'stale_can_frames': self.stale_can_frames, 'stale_panda_snapshots': self.stale_panda_snapshots,
            'storage_dropped': self.storage_dropped, 'dropped_no_stream': self.store.dropped_no_stream,
            'storage_io_errors':self.storage_io_errors,'ordinary_writer_disabled':self.storage_disabled,
            'recovery_quarantined': self.store.recovery_quarantined,
            'diagnostic_retention': {'policy': 'oldest_completed_first' if self.store.rolling else 'preserve_on_full',
                                     'retired_chunks': self.store.retired_chunks, 'retired_bytes': self.store.retired_bytes,
                                     'skipped_unverified': self.store.retention_skipped},
            'priority_capsule': {'triggered':self.priority.trigger is not None, 'complete':self.priority.complete,
              'writer_errors':self.priority.sink.errors if self.priority.sink is not None else 0,
              'queue_dropped':self.priority.sink.queue_dropped if self.priority.sink is not None else 0,
              'written':self.priority.sink.written if self.priority.sink is not None else 0,
              'unverified_preserved':self.priority.sink.unverified_records if self.priority.sink is not None else 0,
              'pending_manifests':len(self.priority.sink.pending_manifests) if self.priority.sink is not None else 0,
              'stale':self.priority.stale,'evicted':self.priority.evicted,'dropped':self.priority.dropped},
            'video_index_source': 'completed_qlog_on_pc_not_live_published',
            'chunk_rotations': self.chunk_rotations, 'max_chunk_rotation_ms': self.max_chunk_rotation_ms,
            'button_traces': self.trace_count, 'button_trace_active': self.trace is not None,
            'button_trace_pre_evicted': self.trace_pre_evicted,
            'diagnostic_traces': self.diagnostic_trace_count,
            'steering_diagnostic_traces': self.steering_trace_count,
            'blindspot_diagnostic_traces': self.blindspot_trace_count,
            'settings_diagnostic_traces': self.settings_trace_count,
            'adas_state_observations': self.adas_observation_count,
            'adas_observation_dropped': self.adas_observation_dropped,
            'adas_dropped_by_direction': self.adas_dropped_by_direction.copy(),
            'adas_out_of_order': self.adas_out_of_order,
            'adas_unknown_fingerprint_frames': self.adas_unknown_fingerprint_frames,
            'adas_length_mismatch': self.adas_length_mismatch,
            'longitudinal_evidence_frames': self.longitudinal_frames,
            'longitudinal_evidence_rejected': self.longitudinal_rejected,
            'lateral_evidence_transport': 'bounded_event_lateral_margin_evidence',
            'video_index_stale': self.video_index_stale, 'video_index_dropped': self.video_index_dropped,
            'video_index_route_mismatch': self.video_index_route_mismatch,
            'control_changes': False, 'phone_backup': False}
