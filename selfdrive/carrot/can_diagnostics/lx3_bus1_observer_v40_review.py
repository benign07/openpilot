"""Read-only LX3 capture of raw CAN around the first rise of each driver-assist warning."""
import argparse
import binascii
from collections import deque
import gzip
import hashlib
import json
import os
from pathlib import Path
import queue
import shutil
import signal
import struct
import sys
import threading
import time

ROOT = Path('/data/lx3_bus1_capture')
ROW = struct.Struct('<QIBB')  # Bus-message monotonic ns, arbitration ID, Cereal source, payload size.
SECOND = 1_000_000_000
PRE_NS, POST_NS = 8 * SECOND, 6 * SECOND
MAX_BUFFER = 4 * 1024**2
SIDE = {
    0: {0x0EA, 0x10B},
    2: {0x0CB, 0x12A, 0x161, 0x162},
    128: {0x0CB, 0x12A, 0x161, 0x162, 0x1A0},
    130: {0x0EA},
    192: {0x0CB, 0x12A, 0x1A0},
}
DIAG_REPLIES = frozenset({0x738, 0x7CC})
STOP = False

def warning_mask(address, source, data):
    if address != 0x162 or source != 2 or len(data) != 32:
        return None
    if (binascii.crc_hqx(data[2:] + b'\x62\x01', 0) ^ 0x9f5b) != int.from_bytes(data[:2], 'little'):
        return None
    return int(bool(data[27] & 7)) | (int(bool((data[27] >> 3) & 7)) << 1) | (int(bool((data[29] >> 2) & 7)) << 2)


class History:
    def __init__(self, pre_ns=PRE_NS, post_ns=POST_NS, max_bytes=MAX_BUFFER):
        self.pre_ns, self.post_ns, self.max_bytes = pre_ns, post_ns, max_bytes
        self.rows = deque()
        self.bytes = 0
        self.previous = None
        self.recorded = 0
        self.first_truncated = None
        self.last = None
        self.invalid = 0
        self.capture = None

    def feed(self, mono_ns, messages, valid=True):
        if self.last is not None and mono_ns < self.last:
            self.invalid += 1
            return []
        self.last = mono_ns
        self.invalid += not valid
        if not valid:
            return []

        batch = bytearray()
        rising = 0
        for address, source, data in messages:
            if not (source == 1 or address in DIAG_REPLIES or address in SIDE.get(source,())) or len(data) > 64:
                continue
            batch.extend(ROW.pack(mono_ns, address, source, len(data)))
            batch.extend(data)
            mask = warning_mask(address, source, data)
            if mask is not None:
                if self.previous is not None:
                    rising |= mask & ~self.previous & ~self.recorded
                self.previous = mask

        out = []
        if self.capture and mono_ns > self.capture['deadline']:
            out.extend(self.finish('window_complete'))

        packed = bytes(batch)
        if packed:
            self.rows.append((mono_ns, packed))
            self.bytes += len(packed)
        while self.rows and self.rows[0][0] < mono_ns - self.pre_ns:
            self.bytes -= len(self.rows.popleft()[1])
        while self.rows and self.bytes > self.max_bytes:
            self.first_truncated, old = self.rows.popleft()
            self.bytes -= len(old)

        if self.capture:
            cap = self.capture
            if rising:
                self.recorded |= rising
                cap['edges'].append([mono_ns, rising])
                cap['deadline'] = mono_ns + self.post_ns
            if cap['bytes'] + len(packed) <= self.max_bytes:
                if packed:
                    cap['rows'].append(packed)
                    cap['bytes'] += len(packed)
            else:
                cap['capped'] = True
            cap['end'] = mono_ns
            if mono_ns >= cap['deadline']:
                out.extend(self.finish('window_complete'))
        elif rising:
            self.recorded |= rising
            edges = [[mono_ns, rising]]
            self.capture = {'anchor': mono_ns, 'deadline': mono_ns + self.post_ns, 'end': mono_ns,
                            'rows': [], 'bytes': 0, 'capped': False, 'edges': edges}
            out.append(('pre', [data for _,data in self.rows], {
                'anchor_ns': mono_ns, 'begin_ns': self.rows[0][0] if self.rows else mono_ns, 'end_ns': mono_ns,
                'capped': self.first_truncated is not None and self.first_truncated >= mono_ns-self.pre_ns,
                'warning_edges': edges.copy(), 'invalid_or_backwards_can_events': self.invalid,
            }))
        return out

    def finish(self, reason):
        cap, self.capture = self.capture, None
        if cap is None:
            return []
        return [('post', cap['rows'], {
            'anchor_ns': cap['anchor'], 'begin_ns': cap['anchor'], 'end_ns': cap['end'],
            'capped': cap['capped'], 'reason': reason, 'warning_edges': cap['edges'],
            'invalid_or_backwards_can_events': self.invalid,
        })]



def verify_device():
    raise RuntimeError("Source review copy. Device verification is omitted.")

def store_chunk(folder, boot, kind, rows, details):
    folder.mkdir(mode=0o700, exist_ok=True)
    if shutil.disk_usage(folder).free < 5 * 1024**3 + 16 * 1024**2:
        raise OSError('Capture skipped because of remaining disk space')
    if sum(f.stat().st_size for f in folder.glob('*.gz')) > 48 * 1024**2:
        raise OSError('Capture directory reached its size limit')
    name=f'{boot}-{details["anchor_ns"]}-{kind}'
    compressed=gzip.compress(b''.join(rows),compresslevel=1,mtime=0)
    manifest={'version':1,'boot_id':boot,'kind':kind,'bytes':len(compressed),
              'sha256':hashlib.sha256(compressed).hexdigest(),
              'wall_offset_ns':time.time_ns()-time.monotonic_ns(),**details}
    for end,blob in (('.can.gz',compressed),('.json',json.dumps(manifest).encode('utf-8'))):
        dst=folder/(name+end)
        stage=folder/(name+end+'.part')
        with stage.open('xb') as f:
            f.write(blob)
            f.flush()
            os.fsync(f.fileno())
        stage.replace(dst)
    fd=os.open(folder,os.O_RDONLY|os.O_DIRECTORY) if hasattr(os,'O_DIRECTORY') else None
    if fd is not None:
        try: os.fsync(fd)
        finally: os.close(fd)
    print('saved',name,len(compressed),flush=True)

def writer(work, boot):
    while True:
        job=work.get()
        try:
            if job is None:return
            store_chunk(ROOT,boot,*job)
        except OSError as exc:
            print('capture storage error',str(exc),file=sys.stderr,flush=True)
        finally:
            work.task_done()

def stop(*_):
    global STOP
    STOP=True

def main():
    ap=argparse.ArgumentParser()
    ap.add_argument('--check',action='store_true')
    args=ap.parse_args()
    verify_device()
    from cereal import messaging
    from openpilot.common.params import Params
    if args.check:
        sock=messaging.sub_sock('can',conflate=False,timeout=50)
        print('PASS identity, source, params, receive-only subscription')
        return
    import fcntl
    boot=Path('/proc/sys/kernel/random/boot_id').read_text().strip()
    flag=ROOT/'armed'
    if not flag.is_file():return
    lock=(ROOT/'running.lock').open('a')
    fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    signal.signal(signal.SIGTERM,stop)
    signal.signal(signal.SIGINT,stop)
    tasks=queue.Queue(maxsize=8)
    thread=threading.Thread(target=writer,args=(tasks,boot),daemon=True)
    thread.start()
    params=Params()
    reader=None
    armed=None
    current=None
    recheck=0.
    print('waiting for LX3 onroad CAN, receive only',flush=True)
    try:
        while not STOP and flag.exists():
            now=time.monotonic()
            if now>=recheck:
                recheck=now+0.4
                present=params.get_bool('IsOnroad')
                if present!=armed:
                    armed=present
                    if armed:
                        reader=messaging.sub_sock('can',conflate=False,timeout=200)
                        current=History()
                        print('LX3 onroad raw bus 1 recording armed',flush=True)
                    else:
                        if current:
                            for row in current.finish('offroad'):tasks.put_nowait(row)
                        reader=current=None
            if reader is None:
                time.sleep(.2)
                continue
            event=messaging.recv_one(reader)
            if event is None:continue
            for row in current.feed(event.logMonoTime,((m.address,m.src,m.dat) for m in event.can),event.valid):
                tasks.put_nowait(row)
            if current.recorded == 7 and current.capture is None:
                reader = None
    finally:
        if current:
            for row in current.finish('stopped'):tasks.put_nowait(row)
        tasks.put(None)
        thread.join(timeout=8)

if __name__=='__main__':
    main()

