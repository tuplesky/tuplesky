"""Exchange only a public WireGuard endpoint with the other job in this run."""
import ipaddress, json, os, pathlib, re, socket, struct, subprocess, sys, time

env=os.environ
slot=int(env['SLOT'])
slots=json.loads(env['SLOTS'])
plans=env['PLANS'].split(',')
assert 1<=slot<=len(slots)<=19 and len(plans)*2<=len(slots)
assert all(re.fullmatch(r'(normal|cpu|net|long|stall|slow25|smooth):(30|60|120)',s) for s in plans)
def addr(i):
    return f'10.32.81.{i}'
work=pathlib.Path(env['RUNNER_TEMP'])/'duet'
work.mkdir(exist_ok=True,mode=0o700)
port=51820
def out(*cmd,data=None):
    return subprocess.check_output(cmd,input=data,text=True).strip()
def run(*cmd):
    subprocess.run(cmd,check=True)

def address():
    # Ask a public STUN service for this job's own public UDP mapping.
    cookie=0x2112A442
    with socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as s:
        s.bind(('0.0.0.0',port))
        s.settimeout(2)
        nonce=os.urandom(12)
        try:
            s.connect(('stun.l.google.com',19302))
            s.send(struct.pack('!HHI',1,0,cookie)+nonce)
            pkt=s.recv(1200)
            assert pkt[8:20]==nonce and pkt[:2]==b'\x01\x01'
            i=20
            while i+12<=len(pkt):
                kind,length=struct.unpack_from('!HH',pkt,i)
                if kind in (1,32) and pkt[i+5]==1:
                    po,ip=struct.unpack_from('!HI',pkt,i+6)
                    m=cookie if kind==32 else 0
                    return str(ipaddress.IPv4Address(ip ^ m)),po ^ (m>>16)
                i+=4+((length+3)//4)*4
        except OSError:
            pass
    return out('curl','-4fsS','--retry','2','https://api.ipify.org'),port

if sys.argv[1]=='prepare':
    os.umask(0o077)
    private=out('wg','genkey')
    (work/'private').write_text(private+'\n')
    public=out('wg','pubkey',data=private+'\n')
    ip,po=address()
    assert ipaddress.IPv4Address(ip).is_global
    print('Public mapping preserves UDP port',po==port,flush=True)
    (work/'endpoint.json').write_text(json.dumps(dict(ip=ip,port=po,public=public,slot=slot,run=env['GITHUB_RUN_ID'])))

from concurrent.futures import ThreadPoolExecutor
import statistics

def collect(kind):
    dest=work/kind
    for _ in range(120):
        try:
            rows=json.loads(out('gh','api',f"/repos/{env['GITHUB_REPOSITORY']}/actions/runs/{env['GITHUB_RUN_ID']}/artifacts?per_page=100"))['artifacts']
            if all(any(a['name']==f'{kind}-{i}' for a in rows) for i in slots):
                run('gh','run','download',env['GITHUB_RUN_ID'],'--repo',env['GITHUB_REPOSITORY'],
                    '-p',kind+'-*','-D',str(dest))
                return {i:json.loads((dest/f'{kind}-{i}'/(kind+'.json')).read_text()) for i in slots}
        except subprocess.CalledProcessError:
            pass
        time.sleep(8)
    raise RuntimeError('incomplete runner set')

def public(i):
    obj=json.loads((work/'endpoint'/f'endpoint-{i}'/'endpoint.json').read_text())
    assert obj['run']==env['GITHUB_RUN_ID'] and obj['slot']==i
    assert ipaddress.IPv4Address(obj['ip']).is_global and 1024<=obj['port']<=65535
    assert re.fullmatch(r'[A-Za-z0-9+/]{43}=',obj['public'])
    return obj['public']

def ping(i):
    for _ in range(24):
        r=subprocess.run(['ping','-n','-c','1','-W','1',addr(i)],capture_output=True)
        if r.returncode==0:
            p=subprocess.run(['ping','-n','-c','12','-i','0.2','-W','1',addr(i)],capture_output=True,text=True)
            t=[float(x) for x in re.findall(r'time[=<]([\d.]+) ms',p.stdout)]
            if len(t)>=10: return statistics.median(t)
        time.sleep(.5)
    return 1e6

if sys.argv[1]=='join':
    endpoints=collect('endpoint')
    run('sudo','ip','link','add','bench0','type','wireguard')
    run('sudo','ip','addr','add',addr(slot)+'/24','dev','bench0')
    run('sudo','wg','set','bench0','listen-port',str(port),'private-key',str(work/'private'))
    peers=[i for i in slots if i!=slot]
    for i in peers:
        run('sudo','wg','set','bench0','peer',public(i),'allowed-ips',addr(i)+'/32',
            'endpoint',f"{endpoints[i]['ip']}:{endpoints[i]['port']}",'persistent-keepalive','5')
    run('sudo','ip','link','set','bench0','mtu','1400','up')
    with ThreadPoolExecutor(max_workers=len(peers)) as pool:
        times=dict(zip(peers,pool.map(ping,peers)))
    print('Edge RTT ms',times)
    (work/'rates.json').write_text(json.dumps(times))
if sys.argv[1]=='select':
    table=collect('rates')
    edges=sorted((max(table[i][str(j)],table[j][str(i)]),i,j) for i in slots for j in slots if i<j)
    match=[]
    used=set()
    for d,i,j in edges:
        if i not in used and j not in used and d<100 and len(match)<len(plans):
            used.update((i,j))
            match.append((plans[len(match)],i,j,d))
    print('Plan, server, client, RTT ms',match)
    assert match, "no bidirectional path found"
    if len(match)!=len(plans):
        print("::warning::No bidirectional path available for",plans[len(match):])
    val={'ROLE':'unused'}
    keep=None
    for plan,i,j,d in match:
        if slot not in (i,j): continue
        cell,count=plan.split(':')
        keep=j if slot==i else i
        val=dict(ROLE='server' if slot==i else 'client',CELL=cell,COUNT=count,SERVER=addr(i),
                 CLIENT=addr(j),PEER_SLOT=keep,RTT=d,PAIR=plan.replace(':','-'),IN_WAN='5@local' if cell=='net' else 'none')
    for i in slots:
        if i not in (slot,keep):
            run('sudo','wg','set','bench0','peer',public(i),'remove')
    if keep:
        (work/'peer.pub').write_text(public(keep))
        (work/'selection.json').write_text(json.dumps(dict(match=match,rates=table,slot=slot,env=val)))
    with open(env['GITHUB_ENV'],'a') as f:
        for k,v in val.items(): print(k,'=',v,sep='',file=f)
