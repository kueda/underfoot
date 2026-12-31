import numpy as np,re,model as m
from shapely.geometry import Polygon,LineString
from shapely.ops import unary_union
import shapely
src=open('mock.py').read().split('def phone')[0];exec(src)
MAXD,WEDGE=200.,0.0
def prof(a,b,title,cap):
    W=940;K=880/(b-a);X0=30;s=m.S[(m.S>=a)&(m.S<=b)];e=m.topo(s);px=lambda v:X0+(np.asarray(v)-a)*K;y0=62+e.max()*K;py=lambda v:y0-np.asarray(v)*K;f=[]
    bed=m.bed[(m.S>=a)&(m.S<=b)];F=[v for v in m.FS if a+5<v<b-5]
    cuts=sorted(set([float(s[i])+5 for i in range(len(s)-1) if bed[i]!=bed[i+1] and min([abs(s[i]+5-q) for q in F] or[999])>25]+[float(q) for q in F]))
    ang={}
    for c in cuts:
        t=np.nan if c in F else m.direction(np.array([c]),np.array([150.]),m.block(np.array([c])))[0]
        i=int((c-a)//10)
        if c not in F and '' in(bed[max(i-1,0)],bed[min(i+1,len(bed)-1)]):t=np.nan
        ang[c]=t
    def edge(c,side):
        """Boundary going down from c. side -1: edge of the unit to its left, +1: to its right. Unknown angle leaves a blank wedge."""
        y=float(m.topo(c));t=ang[c]
        if np.isnan(t):dx,dy=side*WEDGE,-1.
        else:
            dx,dy=np.cos(t),np.sin(t)
            if dy>0:dx,dy=-dx,-dy
        return (c,y),(dx,dy)
    def half(c,side):
        (x,y),(dx,dy)=edge(c,side);far=6000;p=(x+dx*far,y+dy*far);q=(x,y+3000)
        o=side*1e4;return Polygon([q,(x,y),p,(p[0]+o,p[1]-1),(x+o,y),(x+o,y+3000)]).buffer(0)
    def band(d0,d1):return Polygon(list(zip(s,e-d0))+list(zip(s[::-1],e[::-1]-d1))).buffer(0)
    full=band(0,MAXD);ed=[a]+cuts+[b];reg=[]
    for l,r in zip(ed[:-1],ed[1:]):
        mid=(l+r)/2;u=bed[min(int((mid-a)//10),len(bed)-1)]
        if u=='':continue
        g=full
        if l in ang:g=g&half(l,1)
        if r in ang:g=g&half(r,-1)
        for q in F: # never past another fault
            if q>mid and q!=r:g=g&half(q,-1)
            if q<mid and q!=l:g=g&half(q,1)
        top=LineString([(v,m.topo(v)-1) for v in np.linspace(l+1,r-1,12)]) if r-l>3 else None
        g=unary_union([p for p in shapely.get_parts(g) if top is not None and p.distance(top)<2]);reg.append([u,g,l,r])
    for i in range(len(reg)): # contradictory projections are blank
        for j in range(len(reg)):
            if i!=j:
                ov=reg[i][1]&reg[j][1]
                if ov.area>50:reg[i].append(ov)
    out=[(r[0],r[1]-unary_union(r[4:]) if len(r)>4 else r[1],r[2],r[3]) for r in reg]
    # raster fill: opacity = fade with depth x fade sideways toward any boundary of unknown angle
    import io,base64
    from PIL import Image
    H=int(py(e.min()-MAXD))+4;gx,gy=np.meshgrid(np.arange(0,W,.5),np.arange(0,H,.5));V=a+(gx-X0)/K;Y=(y0-gy)/K;dep=m.topo(V)-Y
    near=np.array([not np.isnan(m.direction(np.array([v]),np.array([150.]),m.block(np.array([v])))[0]) for v in s])
    md=np.where(near,200.,100.);k=np.exp(-.5*(np.arange(-15,16)/5.)**2);md=np.convolve(np.pad(md,15,'edge'),k/k.sum(),'valid')
    al=np.clip(1-dep/np.interp(V,s,md),0,1)*(dep>=0)*(V>=a)*(V<=b)
    for c in cuts:
        if np.isnan(ang[c]):
            q=np.clip(np.degrees(np.arctan2(np.abs(V-c),np.maximum(dep,.01)))/50,0,1);al=al*q*q*(3-2*q)
    im=np.zeros(V.shape+(4,),np.uint8)
    for u,g,_,_ in out:
        k=shapely.contains_xy(g.buffer(.3),V,Y);im[k,:3]=[int(z) for z in re.findall(r'\d+',C(u))] if C(u).startswith('rgb') else [int(C(u)[z:z+2],16) for z in(1,3,5)];im[k,3]=(al[k]*255).astype(np.uint8)
    bio=io.BytesIO();Image.fromarray(im,'RGBA').save(bio,'PNG');f.append(f'<image width="{W}" height="{H}" href="data:image/png;base64,{base64.b64encode(bio.getvalue()).decode()}"/>')
    def fade(v,t,dep,w0,co):
        dx,dy=np.cos(t),np.sin(t)
        if dy>0:dx,dy=-dx,-dy
        o='';n=16;x=v;y=float(m.topo(v))
        for q in range(n):
            nx,ny=x+dx*dep/n,y+dy*dep/n
            if not a<nx<b or m.block(nx)!=m.block(v) or m.topo(nx)-ny>MAXD or ny>m.topo(nx):break
            o+=f'<path d="M{px(x):.1f} {py(y):.1f}L{px(nx):.1f} {py(ny):.1f}" stroke="{co}" stroke-width="{w0}" stroke-opacity="{(1-q/n)*.9:.2f}"/>';x,y=nx,ny
        return o
    for v,t,of in zip(m.ms,m.th,m.off):
        if a<v<b and of<500:f.append(fade(v,t,60,1.2,'#666'))
    for c in cuts:
        if not np.isnan(ang[c]):f.append(fade(c,ang[c],240,2.4,'#222'))
    f.append('<polyline points="'+' '.join(f'{x:.1f},{y:.1f}' for x,y in zip(px(s),py(e)))+'" fill="none" stroke="#222" stroke-width="2"/>')
    for c in cuts:
        if np.isnan(ang[c]):
            y=py(m.topo(c));f.append((f'<path d="M{px(c):.1f} {y-1:.1f}l-6 -12h12z" fill="#d32f2f"/>' if c in F else '')+f'<text x="{px(c):.1f}" y="{y+34:.1f}" class="q" fill="{"#d32f2f" if c in F else "#666"}">?</text>')
    for u,g,l,r in out:
        if (r-l)*K>24:f.append(f'<text x="{px((l+r)/2):.0f}" y="{py(m.topo((l+r)/2))-9:.0f}" class="u">{u}</text>')
    yb=py(e.min()-MAXD)+14;f.append(f'<path d="M30 {yb}h{500*K}m0 -4v8M30 {yb-4}v8" stroke="#666" fill="none"/><text x="{38+500*K}" y="{yb+4}" class="s">500 m, same scale up and down</text>')
    print(title,[(round(c),None if np.isnan(ang[c]) else round(float(np.degrees(ang[c]))),c in F) for c in cuts],[(u,round(g.area)) for u,g,_,_ in out])
    return f'<h2>{title}</h2><div class=c>{cap}</div><svg width="{W}" height="{int(yb+14)}">{"".join(f)}</svg>'
A=prof(10050,12350,'Las Trampas Ridge','Plenty of measurements: colors follow the inferred angle of each contact')
B=prof(600,2900,'Hills above the Hayward Fault','Almost no measurements: color fades by 100 m, and sideways toward each fault')
open('mock3.html','w').write('''<meta charset=utf8><style>body{margin:0;background:#fff;font-family:Roboto,"DejaVu Sans",Arial,sans-serif;color:#213547;width:1000px}h1{font-size:21px;margin:24px 30px 4px}h2{font-size:17px;margin:20px 30px 0}.c,.d{margin:2px 30px 0;font-size:13px;color:#555}svg{margin:0 30px 0 30px;margin-left:15px}text{font-family:inherit}.u{font-size:12px;text-anchor:middle;fill:#222}.q{font-size:15px;font-weight:700;text-anchor:middle}.s{font-size:12px;fill:#666}.l{margin:12px 30px 26px;font-size:13px;color:#444;display:flex;gap:26px}</style><h1>Revised profile mockup</h1><div class=d>Real map, terrain and dip data. Color fades out by 200 m below the surface, or 100 m where there are no dips nearby.</div>'''+A+B+'<div class=l><span><b>━</b> contact, inferred angle</span><span style="color:#666">─ measured dip nearby</span><span><span style="color:#d32f2f">▼ ?</span> fault, angle unknown</span></div>')

c=10285.;i=np.where((np.abs(m.ms-c)<300)&(m.mb==m.block(c)))[0]
M=m.M[m.ok].reset_index(drop=True);wt=m.w0[i]*np.exp(-.5*((c-m.ms[i])/150)**2-.5*(m.off[i]/400)**2);az=np.degrees(np.arctan2(*m.E2))
print('line azimuth',az.round(1),'contact 10285: n',len(i),'result',np.degrees(m.direction(np.array([c]),np.array([150.]),m.block(np.array([c])))).round(1))
for q,w in sorted(zip(i,wt/wt.sum()),key=lambda z:-z[1]):print(M.PTTYPE[q].strip(),'strike',M.STRIKE[q],'dip',M.DIP[q],'apparent',np.degrees(m.th[q]).round(1),'along',(m.ms[q]-c).round(),'off',m.off[q].round(),'weight %.3f'%w)
