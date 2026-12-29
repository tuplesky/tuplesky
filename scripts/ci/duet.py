"""Private job coordinator. Both peers belong to this single Actions run."""
from pathlib import Path
import json, os, re, socket, subprocess, sys, time, ipaddress, threading
import isolated_cpu as masks

env=os.environ
temp=Path(env['RUNNER_TEMP'])
here=Path(__file__).resolve().parent
home=temp/'duet'
cluster=temp/'cluster'
role=env['ROLE']
client=env['CLIENT']
server=env['SERVER']
delay=env['CELL'] in ('long','stall')
port=31416
limit=int(env['TIME_LIMIT'])
mclock=time.monotonic_ns
def send(sock,message):
    sock.sendall(json.dumps(message).encode()+b'\n')
def recv(sock):
    return json.loads(sock.makefile('rb').readline(102400))
def call(method, **kw):
    with socket.create_connection((server,port),timeout=30) as sock:
        sock.setsockopt(socket.IPPROTO_TCP,socket.TCP_NODELAY,1)
        send(sock,dict(method=method,**kw))
        response=recv(sock)
        assert 'error' not in response, response
        return response

def execute(*cmd):
    subprocess.run(cmd,check=True)

def save(name,data):
    (home/name).write_text(json.dumps(data)+'\n')

def hosts():
    lines={}
    assert (cluster/'nodes').read_text().split()==[f'n{i}' for i in range(1,6)]
    for n in (cluster/'nodes').read_text().split():
        ip=socket.gethostbyname(n)
        assert ipaddress.IPv4Address(ip).is_private and ip.startswith('172.')
        lines[n]=ip
    return lines

def enable(pub):
    assert re.fullmatch(r'ssh-ed25519 [a-zA-Z0-9+/=]+ duet',pub)
    ns=hosts()
    (home/'client.pub').write_text(pub+'\n')
    for n,ip in ns.items():
        execute('docker','cp',str(home/'client.pub'),n+':/root/.ssh/authorized_keys')
        execute('docker','exec',n,'chown','root:root','/root/.ssh/authorized_keys')
        execute('docker','exec',n,'chmod','600','/root/.ssh/authorized_keys')
        execute('sudo','iptables','-I','DOCKER-USER','-i','bench0','-s',client,'-d',ip,'-j','ACCEPT')
        execute('sudo','iptables','-I','DOCKER-USER','-o','bench0','-d',client,'-s',ip,'-j','ACCEPT')
        execute('sudo','iptables','-t','nat','-I','POSTROUTING','-s',ip,'-d',client,'-j','ACCEPT')
    return ns

def boot():
    cluster.mkdir(mode=0o700,exist_ok=True)
    key=cluster/'id_ed25519'
    execute('ssh-keygen','-q','-t','ed25519','-f',str(key),'-N','','-C','duet')
    for _ in range(110):
        try:
            reply=call('boot',key=key.with_suffix('.pub').read_text().strip())
            break
        except (ConnectionError,TimeoutError):
            time.sleep(4)
    else: raise TimeoutError('cluster boot timeout')
    lines=reply['nodes']
    assert list(lines)==[f'n{i}' for i in range(1,6)]
    assert all(ipaddress.IPv4Address(ip).is_private and ip.startswith('172.') for ip in lines.values())
    allow=','.join(ip+'/32' for ip in [server,*lines.values()])
    execute('sudo','wg','set','bench0','peer',(home/'peer.pub').read_text(),'allowed-ips',allow)
    for ip in lines.values():
        execute('sudo','ip','route','add',ip+'/32','dev','bench0')
    subprocess.run(['sudo','tee','-a','/etc/hosts'],input=''.join(f'{ip} {n}\n' for n,ip in lines.items()),text=True,check=True)
    (cluster/'nodes').write_text('\n'.join(lines)+'\n')
    for n in lines:
        assert socket.gethostbyname(n)==lines[n]
        execute('ssh','-i',str(key),'-o','BatchMode=yes','-o','ConnectTimeout=10','-o','StrictHostKeyChecking=accept-new',
                'root@'+n,'true')
    execute('ping','-q','-c','10','-i','0.2','n1')

def observe(leg,side,begin):
    cpus=set(map(int,env['SERVER_CPUS'].split(','))) if role=='server' else os.sched_getaffinity(0)
    targets={'coordd':cpus,'etcd':cpus,'coord-jepsen':cpus,'java':cpus}
    names=['java','coord-jepsen'] if role=='client' else ['coordd','etcd']
    def tick():
        totals=dict.fromkeys(targets,0)
        for root in Path('/proc').glob('[0-9]*'):
            try:
                stat=(root/'stat').read_text().rsplit(')',1)
                name=stat[0].split('(',1)[-1]
                if name in totals:
                    a=stat[1].split()
                    totals[name]+=int(a[11])+int(a[12])
            except (FileNotFoundError,ProcessLookupError,PermissionError): pass
        return [round((mclock()-begin)/1e9,5),totals,masks.ticks()]
    cpu=[]; seen=[]; reports=[]; workers=[]
    expected='etcd' if side=='etcd' else 'coordd'
    for i in range(limit+1):
        when=min(max(i,.2),limit-.2)
        time.sleep(max(0,when-(mclock()-begin)/1e9))
        cpu.append(tick())
        if i>0 and i<limit and i%2==0:
            ps,th,wrong=masks.sample(targets)
            good=not wrong and (ps['etcd']+ps['coordd']==(5 if role=='server' else 0))
            if role=='server':
                if side!='etcd':
                    pool=0
                    for root in Path('/proc').glob('[0-9]*'):
                        try:
                            if (root/'comm').read_text().strip()=='coordd':
                                pool+=sum(f.read_text().strip()=='tokio-rt-worker' for f in (root/'task').glob('*/comm'))
                        except (FileNotFoundError,ProcessLookupError,PermissionError): pass
                    workers.append(pool)
                good=good and ps[expected]==5 and ps['coord-jepsen']==0 and ps['java']==0
            else:
                good=good and ps['java']>0 and ((ps['coord-jepsen']>0)==(side!='etcd'))
            seen.append([cpu[-1][0],ps,th,wrong])
            reports.append(bool(good))
    first,last=cpu[0],cpu[-1]
    dur=last[0]-first[0]
    def util(c):
        t=[b-a for a,b in zip(first[2][c],last[2][c])]
        return (sum(t[:3])+sum(t[5:7]))/sum(t)
    hz=os.sysconf('SC_CLK_TCK')
    costs={n:(last[1][n]-first[1][n])/hz for n in names}
    data=dict(role=role,leg=leg,side=side,cpus=sorted(cpus),hz=hz,process_seconds=costs,elapsed=dur,
              cores=sum(costs.values())/dur,active=[util(c) for c in sorted(cpus)],checked=len(reports),
              good=sum(reports),network_workers=workers,start_late_ms=round((first[0]-.2)*1000,2))
    save(f'{leg}-usage.json',dict(summary=data,observations=seen,samples=cpu))
    print('OBSERVED',json.dumps(data),flush=True)
    assert all(reports) and dur>=limit-1

def service():
    ready=False
    leg=None
    incidents=0
    with socket.socket() as listen:
        listen.bind((server,port))
        listen.listen()
        listen.settimeout(540)
        while True:
            conn,(ip,_)=listen.accept()
            with conn:
                if ip!=client:continue
                conn.settimeout(10)
                q=recv(conn)
                op=q['method']
                if op=='time':
                    send(conn,dict(t=mclock()))
                elif op=='boot' and not ready:
                    send(conn,dict(nodes=enable(q['key'])))
                    ready=True
                elif op=='prepare' and ready and leg is None:
                    leg=q['leg']; side=q['side']
                    assert re.fullmatch('run-[1-9][0-9]?',leg) and side in ('base','head','etcd','tag')
                    folder=home/leg
                    folder.mkdir()
                    marker=folder/'clock'
                    trace=None
                    if delay:
                        trace=subprocess.Popen(['sudo','python3','-Es',here/'stall_trace.py',marker,env['GITHUB_RUN_ID'],
                            str(limit),temp/'pause.so',env['CELL']],stdout=(folder/'trace.txt').open('w'))
                    watch=None
                    print('Prepared',leg,side,flush=True)
                    send(conn,{})
                elif op=='start' and leg and q['leg']==leg and watch is None:
                    stamp=int(q['stamp'])
                    lag=(mclock()-stamp)/1e6
                    assert -50<lag<300,lag
                    marker.write_text(str(stamp))
                    watch=threading.Thread(target=observe,args=(leg,side,stamp))
                    watch.start()
                    send(conn,dict(lag=lag))
                elif op=='end' and leg and q['leg']==leg:
                    if watch is not None: watch.join()
                    usage=home/f'{leg}-usage.json'
                    ok=usage.exists()
                    if ok:
                        summary=json.loads(usage.read_text())['summary']
                        ok=summary['good']==summary['checked'] and summary['elapsed']>=limit-1
                    if trace is not None:
                        if trace.wait()!=0:
                            print('::warning::storage timing missed for '+leg,flush=True)
                            incidents+=1
                    send(conn,dict(ok=ok))
                    leg=None
                elif op=='stop':
                    send(conn,{})
                    print('Replay failures',incidents,flush=True)
                    if incidents: sys.exit(1)
                    return
                else:
                    send(conn,dict(error=str(op)))

def agent(path,side):
    leg=path.parent.name
    call('prepare',leg=leg,side=side)
    deadline=time.monotonic()+175
    samples=[]
    while time.monotonic()<deadline:
        if not samples or mclock()-samples[-1][0]>5e9:
            for _ in range(5):
                t=mclock()
                now=call('time')['t']
                samples.append((t,mclock(),now))
        try:
            stamp=int(path.read_text())
            break
        except (ValueError,FileNotFoundError): time.sleep(.001)
    else: raise TimeoutError('no workload marker')
    a,b,t=min(samples[-20:],key=lambda z:z[1]-z[0])
    shift=t-(a+b)//2
    remote=call('start',leg=leg,stamp=stamp+shift)
    save(leg+'-clock.json',dict(offset=shift,samples=samples,delay_ms=remote['lag'],min_rtt_ms=(b-a)/1e6))
    observe(leg,side,stamp)
    assert call('end',leg=leg)['ok']

action=sys.argv[1]
if action=='serve':service()
elif action=='boot':boot()
elif action=='stop':call('stop')
elif action=='agent':agent(Path(sys.argv[2]),sys.argv[3])
else: raise ValueError(action)
