import sys,os,re,csv,html,numpy as np,shapely
from shapely.geometry import box
import model as m
R=os.environ['UNDERFOOT'].rstrip('/')+'/';sys.path.insert(0,R+'data/sources')
try:
    from util.rocks import lithology_from_text as LT
except Exception as e: print('fallback',e);LT=lambda t:next((w for w in('conglomerate','sandstone','shale','serpentinite','basalt','gabbro','rhyolite') if w in t.lower()),'')
U={}
for r in csv.DictReader(open(R+'data/sources/mf2342c/units.csv')):
    U.setdefault(r['code'],(r['title'],r['lithology'] or LT(r['title']) or LT(r['description'])))
ts=open(R+'web/src/Map/mapStyles.ts').read().split("['get', 'lithology'],")[1][:30000]
col={}
for a,b in re.findall(r"\[([^\]]+)\], '(rgb\([^)]+\))'",ts):
    for q in re.findall(r"'([^']+)'",a): col[q]=b
def C(u): return '#9ec9e6' if u=='H2O' else col.get(U.get(u,('',''))[1],'#e6e6e0')
def phone(a,b,title,tap,ytop,note):
    W,MH,SH=412,470,452;L=b-a;sm=0.80*W/L*1.0
    pa,pb=(np.array(m.line.interpolate(x).coords[0]) for x in(a,b));c=(pa+pb)/2;k=300/np.hypot(*(pb-pa))
    X=lambda p:((p[...,0]-c[0])*k+W/2,MH/2-6-(p[...,1]-c[1])*k)
    w=box(c[0]-W/2/k-5,c[1]-MH/2/k-60,c[0]+W/2/k+5,c[1]+MH/2/k+60);o=[]
    path=lambda q,z=False:'M'+'L'.join(f'{x:.1f} {y:.1f}' for x,y in zip(*X(q)))+('Z' if z else '')
    for g,u in zip(m.G.geometry,m.G.PTYPE):
        for p in shapely.get_parts(shapely.intersection(g,w)):
            if p.geom_type=='Polygon':
                d=''.join(path(np.array(r.coords),1) for r in[p.exterior,*p.interiors]);o.append(f'<path d="{d}" fill="{C(u)}" fill-rule="evenodd" stroke="#555" stroke-opacity=".45" stroke-width=".6"/>')
                if p.area*k*k>900: q=p.representative_point();x,y=X(np.array([q.x,q.y]));o.append(f'<text x="{x:.0f}" y="{y:.0f}" class="u">{u}</text>')
    for g in m.FA:
        for p in shapely.get_parts(shapely.intersection(g,w)):
            if p.geom_type=='LineString':o.append(f'<path d="{path(np.array(p.coords))}" fill="none" stroke="#222" stroke-width="1.6"/>')
    (x1,y1),(x2,y2)=X(pa),X(pb);o.append(f'<path d="M{x1} {y1}L{x2} {y2}" stroke="#fff" stroke-width="7" stroke-linecap="round"/><path d="M{x1} {y1}L{x2} {y2}" stroke="#c2185b" stroke-width="3.5" stroke-linecap="round"/>')
    for x,y,t in((x1,y1,'A'),(x2,y2,'A′')):o.append(f'<circle cx="{x}" cy="{y}" r="13" fill="#c2185b" stroke="#fff" stroke-width="2.5"/><text x="{x}" y="{y+5}" class="h">{t}</text>')
    # profile, same scale both ways
    s=m.S[(m.S>=a)&(m.S<=b)];e=m.topo(s);K=360/L;px=lambda v:26+(v-a)*K;y0=ytop+e.max()*K;py=lambda v:y0-v*K;f=[]
    u=m.u[(m.S>=a)&(m.S<=b)];gid=f'g{int(a)}'
    pts=lambda ss,off=0:' '.join(f'{px(v):.1f},{py(m.topo(v)-off/K):.1f}' for v in ss)
    f.append(f'<defs><linearGradient id="{gid}" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="#8a8a80" stop-opacity=".13"/><stop offset="1" stop-color="#8a8a80" stop-opacity="0"/></linearGradient></defs>')
    i=0;lab=[];con=[]
    while i<len(s):
        j=i
        while j+1<len(s) and u[j+1]==u[i]:j+=1
        ss=s[i:min(j+2,len(s))];f.append(f'<polygon points="{pts(ss)} {pts(ss[::-1],11)}" fill="{C(u[i])}" stroke="#555" stroke-width=".5" stroke-opacity=".5"/>')
        if (ss[-1]-ss[0])*K>15:lab.append((px((ss[0]+ss[-1])/2),py(m.topo((ss[0]+ss[-1])/2))-7,u[i]))
        if j+1<len(s):con.append(s[j]+5)
        i=j+1
    F=[v for v in m.FS if a<v<b]
    def fade(v,t,dep,w0,co,dash=''):
        cx,sy=np.cos(t),np.sin(t)
        if sy>0:cx,sy=-cx,-sy
        n=14;r=dep/n;out='';B=m.block(v);x=v;y=float(m.topo(v))-11/K
        for q in range(n):
            nx,ny=x+cx*r,y+sy*r
            if not a<nx<b or m.block(nx)!=B or ny>m.topo(nx)-8/K:break
            out+=f'<path d="M{px(x):.1f} {py(y):.1f}L{px(nx):.1f} {py(ny):.1f}" stroke="{co}" stroke-width="{w0}" stroke-opacity="{(1-q/n)*.95:.2f}"/>';x,y=nx,ny
        return out
    nd=0
    for v,t,of in zip(m.ms,m.th,m.off):
        if a<v<b and of<500:f.append(fade(v,t,110,1.1,'#777'));nd+=1
    ncon=0
    for v in con:
        if min([abs(v-q) for q in F] or[999])<25 or m.sur(m.u[int(v//10)]) or m.sur(m.u[min(int(v//10)+1,len(m.u)-1)]):continue
        t=m.direction(np.array([v]),np.array([150.]),m.block(np.array([v])))[0]
        if not np.isnan(t):f.append(fade(v,t,200,2.4,'#222'));ncon+=1
    for v in F:
        y=py(m.topo(v));f.append(f'<path d="M{px(v)} {y-14}V{y+13}" stroke="#d32f2f" stroke-width="2.2"/><text x="{px(v)}" y="{y+27}" class="f">?</text>')
    for x,y,t in lab:f.append(f'<text x="{x:.0f}" y="{y:.0f}" class="u">{t}</text>')
    f.append(f'<polyline points="{pts(s)}" fill="none" stroke="#222" stroke-width="1.6"/>')
    for v,t in((a,'A'),(b,'A′')):f.append(f'<text x="{px(v)}" y="{py(m.topo(v))-26 if 1 else 0}" class="e">{t}</text>')
    yb=py(e.min()-230);f.append(f'<path d="M26 {yb}h{500*K}m0 -4v8M26 {yb-4}v8" stroke="#666" fill="none"/><text x="{32+500*K}" y="{yb+4}" class="s">500 m, same scale up and down</text>')
    print(title,'dips',nd,'contacts w/ dip',ncon,'of',len(con),'faults',len(F),'units',[(q,U.get(q,('?','?'))[1]) for q in dict.fromkeys(u)],'elev',e.min().round(),e.max().round())
    return f'''<div class="wrap"><div class="cap">{note}</div><div class="ph"><div class="bar"><span class="mi">≡</span><b>Rocks</b></div><svg width="{W}" height="{MH}">{''.join(o)}</svg>
<div class="sheet"><div class="grab"></div><h3>{title}</h3><div class="sub">{L/1000:.1f} km long · elevation {e.min():.0f}–{e.max():.0f} m</div><svg width="{W}" height="{int(yb+16)}">{''.join(f)}</svg>
<div class="leg"><span><i style="border-color:#222;border-width:3px"></i>contact, inferred dip</span><span><i style="border-color:#777;border-width:1.5px"></i>measured dip nearby</span><span><i class="ft"></i>fault, angle unknown</span></div>
<p>Lines fade out at 200 m or less. Blank means there is no data, not that nothing is there.</p></div></div></div>'''
A=phone(10050,12350,'Las Trampas Ridge','elevation 240–550 m',34,'Where there are plenty of measurements');B=phone(600,2900,'Hills above the Hayward Fault','elevation 100–290 m',44,'Where there are almost none')
open('mock.html','w').write('''<meta charset=utf8><style>body{margin:0;background:#ececec;font-family:Roboto,"DejaVu Sans",Arial,sans-serif;color:#213547;width:960px}h1{font-size:20px;margin:24px 40px 4px}.d{margin:0 40px 10px;font-size:13px;color:#555}.row{display:flex;gap:44px;padding:8px 40px 34px}.cap{font-weight:600;font-size:15px;margin:6px 0 10px}.ph{width:412px;height:800px;border-radius:30px;overflow:hidden;background:#fff;box-shadow:0 0 0 8px #222,0 10px 30px #0005;position:relative}.bar{height:46px;background:#1976d2;color:#fff;display:flex;align-items:center;gap:16px;padding:0 18px;font-size:18px}.mi{font-size:24px}.ph>svg{display:block}.sheet{position:absolute;left:0;right:0;bottom:0;top:500px;background:#fffffff7;border-radius:16px 16px 0 0;box-shadow:0 -3px 12px #0003}.grab{width:38px;height:4px;border-radius:2px;background:#bbb;margin:9px auto 4px}h3{margin:4px 22px 0;font-size:18px}.sub{margin:0 22px;font-size:12.5px;color:#666}.leg{display:flex;flex-wrap:wrap;gap:3px 16px;margin:4px 24px;font-size:11.5px;color:#444}.leg i{display:inline-block;width:18px;border-top:2px solid;vertical-align:middle;margin-right:6px}.leg .ft{width:0;height:13px;border:0;border-left:3px solid #d32f2f;margin:0 8px}p{margin:6px 24px;font-size:11.5px;color:#666}text{font-family:inherit}.u{font-size:10px;text-anchor:middle;fill:#222;paint-order:stroke;stroke:#fff;stroke-width:2.5px}.h{font-size:13px;font-weight:700;text-anchor:middle;fill:#fff}.e{font-size:14px;font-weight:700;text-anchor:middle;fill:#c2185b}.f{font-size:12px;font-weight:700;text-anchor:middle;fill:#d32f2f}.s{font-size:11px;fill:#666}</style><h1>Mockup: modest cross section in Underfoot</h1><div class=d>Not a working feature. Rock units, faults, terrain and dips are real data along USGS line B–B″; roads and place names are left out.</div><div class=row>'''+A+B+'</div>')
