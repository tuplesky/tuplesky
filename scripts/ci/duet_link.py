"""Exchange only a public WireGuard endpoint with the other job in this run."""
import ipaddress, json, os, pathlib, re, socket, struct, subprocess, sys, time

env=os.environ
role=env['ROLE']
other={'server':'client','client':'server'}[role]
here=1 if role=='server' else 2
peer=3-here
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
    (work/'endpoint.json').write_text(json.dumps(dict(ip=ip,port=po,public=public,role=role,run=env['GITHUB_RUN_ID'])))
elif sys.argv[1]=='join':
    folder=work/'peer'
    name='endpoint-'+env['PAIR']+'-'+other
    for _ in range(48):
        p=subprocess.run(['gh','run','download',env['GITHUB_RUN_ID'],'--repo',env['GITHUB_REPOSITORY'],
            '-n',name,'-D',str(folder)],stderr=subprocess.DEVNULL)
        if not p.returncode: break
        time.sleep(5)
    else: raise RuntimeError('peer endpoint unavailable')
    obj=json.loads((folder/'endpoint.json').read_text())
    assert obj['run']==env['GITHUB_RUN_ID'] and obj['role']==other
    assert ipaddress.IPv4Address(obj['ip']).is_global and 1024<=obj['port']<=65535
    assert re.fullmatch(r'[A-Za-z0-9+/]{43}=',obj['public'])
    run('sudo','ip','link','add','bench0','type','wireguard')
    run('sudo','ip','addr','add',f'10.32.81.{here}/30','dev','bench0')
    run('sudo','wg','set','bench0','listen-port',str(port),'private-key',str(work/'private'),
        'peer',obj['public'],'allowed-ips',f'10.32.81.{peer}/32','endpoint',f"{obj['ip']}:{obj['port']}",
        'persistent-keepalive','5')
    run('sudo','ip','link','set','bench0','mtu','1400','up')
    for _ in range(18):
        if subprocess.run(['ping','-q','-c','1','-W','1',f'10.32.81.{peer}'],stdout=subprocess.DEVNULL).returncode==0: break
        time.sleep(1)
    else: raise RuntimeError('no handshakes between runners')
    run('ping','-q','-c','20','-i','0.15',f'10.32.81.{peer}')
