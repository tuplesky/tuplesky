"""Run the two native clients on a separate, authenticated Actions host.

The client provisions disposable cluster fixtures. Only the per-voter bundle
(or the etcd member certificate) crosses the private link. No secrets in out.
"""
import base64
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace

import etcd_parity as parity

env = os.environ
server, client = env['SERVER'], env['CLIENT']
port = 33497
temp = Path(env['RUNNER_TEMP'])
out = temp / 'native-results'
out.mkdir(exist_ok=True)
os.umask(0o077)
args = SimpleNamespace(bin=temp/'native', etcd_bin=temp/'etcd',
                      server_cpus='0-2', client_cpus='0-3', seconds=int(env['NATIVE_SECONDS']),
                      profile='replay', runtime='single', warmup_ops=1500)
shape = ','.join(f'n{n}={server}:{14100+n}:{14200+n}' for n in range(1,6))
names = ('coordd.toml','node.key','node.pem','collector.key','collector.pem',
         'endpoints.bin','genesis-admin.pem','genesis.json','roots.pem','sts-jwks.json')
files = {'etcd': ['node.pem','node.key','ca.pem'],
         'tuplesky': [f'n{n}/{file}' for n in range(1,6) for file in names]}
count = int(env['COUNT'])
counts = [count]
# A single reachable pair takes both counts, in two balanced blocks.
if len(json.loads((temp/'duet/selection.json').read_text())['match'])==1:
    counts = [30,120]
    args.seconds = min(args.seconds, 40)
    env['NATIVE_PAIRS']='2'
plan = list(parity.schedule(['mixed','writes'], counts, int(env['NATIVE_PAIRS'])))
def save(name, obj):
    (out/name).write_text(json.dumps(obj)+'\n')

def transmit(f, msg):
    f.write(json.dumps(msg).encode()+b'\n')
    f.flush()

def receive(f):
    data = f.readline(2**21)
    if not data: raise EOFError('other host disconnected')
    return json.loads(data)

class Members(parity.Etcd):
    def certificates(self):
        # The client created this run's short-lived certificate and sent
        # its public root and the member identity through WireGuard.
        pass

class Voters(parity.TupleSky):
    def up(self):
        cmd = ['taskset','-c',args.server_cpus,args.bin/'coordd','--config','coordd.toml']
        for i in range(1,6):
            d = self.state / f'n{i}'
            with (d/'coordd.log').open('wb') as logs:
                subprocess.run([*cmd,'init'], cwd=d, check=True, stdout=logs, stderr=logs)
                self.processes.append(subprocess.Popen(cmd, cwd=d, stdout=logs, stderr=logs))
        self.pids = [p.pid for p in self.processes]
        parity.wait_for('voters to start', lambda:all(
            'phase=live' in (self.state/f'n{i}'/'coordd.log').read_text() for i in range(1,6)))
    def down(self):
        parity.stop(self.processes, self.pids)

def provision(system, side):
    if side == 'etcd':
        system.certificates()
    else:
        subprocess.run([args.bin/'coord-harness','provision','--dir',system.state,
                        '--voters','5','--hosts',shape,'--edge-port','0','--single-thread',
                        '--journal-profile','replay','--max-admitted-per-second','100000'],
                        stdout=subprocess.DEVNULL,check=True)
    return [base64.b64encode((system.state/p).read_bytes()).decode() for p in files[side]]

def connect():
    for i in range(100):
        try:
            s = socket.create_connection((server,port), timeout=5, source_address=(client,0))
            return s
        except (ConnectionError,TimeoutError):
            time.sleep(2)
    raise RuntimeError('server unavailable')

def serve_leg(f, idx, side):
    with tempfile.TemporaryDirectory(dir=temp) as folder:
        d = Path(folder)
        data = receive(f)
        assert data['idx']==idx and data['side']==side
        for name, blob in zip(files[side], data['files'], strict=True):
            path=d/name
            path.parent.mkdir(exist_ok=True)
            path.write_bytes(base64.b64decode(blob,validate=True))
        system=(Voters if side=='tuplesky' else Members)(args,d,d)
        try:
            system.up()
            time.sleep(2)
            assert len(system.pids)==5
            masks=[]
            for pid in system.pids:
                for t in (Path('/proc')/str(pid)/'task').iterdir():
                    try: masks.append(sorted(os.sched_getaffinity(int(t.name))))
                    except ProcessLookupError: pass
            assert all(m and set(m)<={0,1,2} for m in masks)
            transmit(f,{'idx':idx})
            for _ in range(9):
                assert receive(f)=={'time':idx}
                transmit(f,time.time_ns())
            sampler=parity.Sampler(system.pids)
            sampler.start()
            assert receive(f)=={'done':idx}
            samples=sampler.finish()
            measured=dict(samples=samples,idx=idx,masks=masks,
                          lost=sum(not parity.alive(pid) for pid in system.pids))
            save(f'server-{idx}.json',measured)
            transmit(f,measured)
        except Exception:
            for path in d.glob('n*/coordd.log'):
                print(path.name, [line[:100] for line in path.read_text().splitlines() if 'error' in line or 'refused' in line][-3:])
            raise
        finally:
            system.down()

def run_leg(f, idx, pair, load, callers, side):
    label=f'{pair}-{load}-{callers}-{side}'
    with tempfile.TemporaryDirectory(dir=temp) as folder:
        d=Path(folder)
        system=parity.SYSTEMS[side](args,d,d)
        transmit(f,dict(idx=idx,side=side,files=provision(system,side)))
        assert receive(f)=={'idx':idx}
        timestamps=[]
        for _ in range(9):
            a=time.time_ns()
            transmit(f,{'time':idx})
            now=receive(f)
            b=time.time_ns()
            timestamps.append((b-a,now-(a+b)//2))
        rtt,skew=min(timestamps)
        sampler=parity.Sampler([])
        sampler.start()
        report=out/(label+'.json')
        os.environ['NATIVE_BENCH_BIND']=f'{client}:0'
        proc=subprocess.run(['taskset','-c',args.client_cpus,*system.client(load,callers,args.seconds,report)],
                            stdout=subprocess.DEVNULL,timeout=args.seconds+150)
        local=sampler.finish()
        transmit(f,dict(done=idx))
        data=receive(f)
        assert data['idx']==idx
        if proc.returncode:
            raise RuntimeError(f'{label} failed with {proc.returncode}')
        item=parity.read_bench(json.loads(report.read_text()),json.loads(parity.window_file(report).read_text()))
        cs=parity.read_cpu(local,item['opened'],item['closed'],[],[0,1,2,3])
        ss=parity.read_cpu(data['samples'],item['opened']+skew/1e9,item['closed']+skew/1e9,[0,1,2],[])
        item.update(name=label,side=side,load=load,pair=pair,servers_lost=data['lost'],
                    client_busy=cs['client_busy'],server_cores=ss['server_cores'],server_busy=ss['server_busy'],
                    clock_rtt_ms=rtt/1e6,offset_ns=skew)
        item['problems']=parity.problems(item,args.seconds)
        save(f'client-{idx}.json',dict(samples=local,timestamps=timestamps))
        save(f'run-{idx}.json',item)
        print(label,round(item['ops_per_s'],1),item['problems'],flush=True)
        return item

def work(sock):
    sock.settimeout(args.seconds+240)
    sock.setsockopt(socket.IPPROTO_TCP,socket.TCP_NODELAY,1)
    observed=[]
    with sock.makefile('rwb') as f:
        for idx,(pair,load,callers,side) in enumerate(plan,1):
            print('Leg',idx,load,callers,side,flush=True)
            if env['ROLE']=='server':
                serve_leg(f,idx,side)
            else:
                observed.append(run_leg(f,idx,pair,load,callers,side))
    if observed:
        print(json.dumps(parity.cells(observed)))
        if any(m['problems'] for m in observed):
            raise SystemExit('some workloads did not qualify')

if __name__=='__main__':
    save('facts.json',dict(role=env['ROLE'],model=next(l.split(':')[-1].strip() for l in Path('/proc/cpuinfo').read_text().splitlines() if l.startswith('model name')),
        boot=Path('/proc/sys/kernel/random/boot_id').read_text().strip(),commit=env['GITHUB_SHA'],
        selection=json.loads((temp/'duet/selection.json').read_text()),plan=plan,seconds=args.seconds))
    if env['ROLE']=='server':
        with socket.socket() as listener:
            listener.settimeout(360)
            listener.bind((server,port))
            listener.listen()
            conn,(ip,_)=listener.accept()
            with conn:
                assert ip==client
                work(conn)
    else:
        with connect() as conn:
            work(conn)
