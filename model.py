"""Slice B-B'-B'' from map data only, then score it against the USGS section."""
import numpy as np,pandas as pd,geopandas as gpd,shapely,pickle,json,math,sys
from shapely.geometry import LineString
C={q:pickle.load(open(f'c_{q}.pkl','rb')) for q in('oe','lt','sl')}
G=pd.concat([c['PAL'][['PTYPE','geometry']] for c in C.values()]);G['PTYPE']=G.PTYPE.fillna('').str.strip().str.rstrip('?');G=G[G.PTYPE!=''].reset_index(drop=True)
A=pd.concat([c['ARC'][['LTYPE','geometry']] for c in C.values()]);FA=A[A.LTYPE.str.contains('fault',na=False)].geometry.values
M=pd.concat([c['LAB'][['PTTYPE','DIP','STRIKE','geometry']] for c in C.values() if 'LAB' in c])
M=M[M.PTTYPE.str.contains('bedding')&~M.PTTYPE.str.contains('foliation|crumpled')].drop_duplicates(['DIP','STRIKE','geometry']).reset_index(drop=True)
L=np.array(json.load(open('line.json')));line=LineString(L);s1=math.dist(L[0],L[1]);LEN=line.length
pr=np.load('prof.npz');S,el,P=pr['S'],pr['el'],pr['P'];topo=lambda s:np.interp(s,S,el)
E1=(L[1]-L[0])/s1;E2=(L[2]-L[1])/(LEN-s1)
# faults crossing the line; dips unknown, so vertical
FS=[]
for g in FA:
    x=g.intersection(line)
    for p in shapely.get_parts(x):
        if p.geom_type=='Point': FS.append(line.project(p))
import os;MODE=os.environ.get('MODE','');FS=np.array(sorted(FS));FS=FS[np.r_[True,np.diff(FS)>15]];FS=FS[:0] if MODE=='nofault' else FS;block=lambda s:np.searchsorted(FS,s)
# surface bedrock
t=shapely.STRtree(G.geometry.values);u=np.full(len(S),'',object);i,j=t.query(shapely.points(P),predicate='within');u[i]=G.PTYPE.values[j]
sur=lambda c:(c=='' or c[0]=='Q' or c in('H2O','af','alf'))
bed=u.copy();k=0
while k<len(u):
    if sur(u[k]):
        e=k
        while e<len(u) and sur(u[e]): e+=1
        a=u[k-1] if k else '';b=u[e] if e<len(u) else ''
        bed[k:e]=a if a==b and block(S[max(k-1,0)])==block(S[min(e,len(u)-1)]) else ''
        k=e
    else:k+=1
# measurements -> bedding trace in the section plane
MAXOFF=1000.
geom=M.geometry.values;ms=shapely.line_locate_point(line,geom);foot=shapely.line_interpolate_point(line,ms);off=shapely.distance(geom,foot)
ft=shapely.STRtree(FA);links=shapely.linestrings(np.stack([shapely.get_coordinates(geom),shapely.get_coordinates(foot)],1))
cross=np.zeros(len(M),bool);cross[ft.query(links,predicate='intersects')[0]]=True
ok=(off<MAXOFF)&~cross&(ms>1)&(ms<LEN-1)
st=np.radians(M.STRIKE.values.astype(float));d=np.radians(M.DIP.values.astype(float));e=np.where((ms<s1)[:,None],E1,E2)
app=np.cos(st)*e[:,0]-np.sin(st)*e[:,1];a,b=np.cos(d),-np.sin(d)*app*(-1 if MODE=='flip' else 1)
th=np.arctan2(b,a);w0=np.hypot(a,b)
N_NEAR=int((off<MAXOFF).sum());ms,off,th,w0=ms[ok],off[ok],th[ok],w0[ok];mb=block(ms)
def direction(s,h,B,soff=400.):
    """Axial mean bedding trace angle at s, using data in the same fault block. nan if none within 2h."""
    w=w0*np.exp(-.5*((s[:,None]-ms)/h[:,None])**2-.5*(off/soff)**2)*(B[:,None]==mb)*(np.abs(s[:,None]-ms)<2*h[:,None])
    x=(w*np.cos(2*th)).sum(1);y=(w*np.sin(2*th)).sum(1);n=w.sum(1)
    r=.5*np.arctan2(y,x);r[n<1e-3]=np.nan;return r
def run(h0=150.,grow=.5,DZ=25,ZM=1500):
    s=np.arange(12.5,LEN,25.);z=np.arange(DZ,ZM+1,DZ);SS,ZZ=np.meshgrid(s,z)
    # 1. straight rays down dip from the surface; a cell takes the shortest ray
    best=np.full(SS.shape,np.inf);U1=np.full(SS.shape,'',object);T1=np.full(SS.shape,np.nan)
    B=block(S);a0=direction(S,np.full(len(S),h0),B)
    r=np.arange(0,4000,8.)
    for q in range(len(S)):
        if np.isnan(a0[q]) or bed[q]=='': continue
        c,sn=np.cos(a0[q]),np.sin(a0[q])
        if sn>0:c,sn=-c,-sn
        x=S[q]+r*c;y=el[q]+r*sn;m=(x>0)&(x<LEN);m&=block(x)==B[q]
        bad=np.where(~m)[0];n=bad[0] if len(bad) else len(r)
        x,y,rr=x[:n],y[:n],r[:n];dep=topo(x)-y;ii=np.round((x-12.5)/25).astype(int);jj=np.round(dep/DZ).astype(int)-1
        g=(ii>=0)&(ii<len(s))&(jj>=0)&(jj<len(z));ii,jj,rr=ii[g],jj[g],rr[g];up=rr<best[jj,ii]
        best[jj[up],ii[up]]=rr[up];U1[jj[up],ii[up]]=bed[q];T1[jj[up],ii[up]]=a0[q]
    # 2. smoothed: dips averaged over a wider window with depth, traced up to the surface
    x,y=SS.ravel().copy(),(topo(SS)-ZZ).ravel();b0=block(x);U2=np.full(len(x),'',object);live=np.ones(len(x),bool)
    T2=direction(x,h0+grow*ZZ.ravel(),b0);prev=None
    for step in range(400):
        k=np.where(live)[0]
        if not len(k):break
        dep=topo(x[k])-y[k];dn=dep<=0
        U2[k[dn]]=bed[np.clip(np.round(x[k[dn]]/10).astype(int),0,len(S)-1)];live[k[dn]]=False;k=k[~dn];dep=dep[~dn]
        an=direction(x[k],h0+grow*dep,b0[k]);nx,ny=np.cos(an),np.sin(an)
        if prev is None: f=np.where(ny<0,-1,1)
        else: f=np.where(nx*prev[0][k]+ny*prev[1][k]<0,-1,1)
        nx,ny=nx*f,ny*f;x[k]+=20*nx;y[k]+=20*ny
        px,py=np.zeros(len(x)),np.zeros(len(x));px[k],py[k]=nx,ny;prev=(px,py)
        live[k[np.isnan(nx)|(block(np.nan_to_num(x[k],nan=-1))!=b0[k])|(np.nan_to_num(x[k],nan=-1)<0)|(x[k]>LEN)]]=False
    U0=np.broadcast_to(bed[np.clip(np.round(s/10).astype(int),0,len(S)-1)],SS.shape).copy()
    return dict(s=s,z=z,S=SS,Z=ZZ,drape=U0,straight=U1,smooth=U2.reshape(SS.shape),T1=T1,T2=T2.reshape(SS.shape))
# USGS section
X=pickle.load(open('c_x.pkl','rb'));x0,xb,x1=-20924.8,-16004.,-1989.7
F=(-2.26773004e-02,6.16102028e+03)
s2x=lambda s:np.where(s<s1,x0+s/s1*(xb-x0),xb+(s-s1)/(LEN-s1)*(x1-xb));x2s=lambda x:np.where(x<xb,(x-x0)/(xb-x0)*s1,s1+(x-xb)/(x1-xb)*(LEN-s1))
def truth(SS,ZZ):
    Z=X['PAL'];n=Z.PTYPE.fillna('').str.strip().str.rstrip('?').replace({'gb':'Jgb','Kjk':'KJk'}).values
    yy=topo(SS)-ZZ+np.polyval(F,SS);o=np.full(SS.size,'',object);i,j=shapely.STRtree(Z.geometry.values).query(shapely.points(s2x(SS).ravel(),yy.ravel()),predicate='within');o[i]=n[j];o=o.reshape(SS.shape)
    o[np.vectorize(sur)(o)]='';return o
def formlines():
    a=X['ARC'];a=a[a.LTYPE.str.contains('form|contact',na=False)];R=[]
    for g in a.geometry:
        c=shapely.get_coordinates(shapely.segmentize(g,25));p,q=c[:-1],c[1:];m=(p+q)/2;s=x2s(m[:,0]);dy=(q-p);dy[:,1]-=F[0]*dy[:,0]
        R.append(np.c_[s,topo(s)-(m[:,1]-np.polyval(F,s)),np.arctan2(dy[:,1],dy[:,0]),np.hypot(*dy.T)])
    return np.vstack(R)
if __name__=='__main__':
    print('faults crossing',len(FS),'median block m',np.median(np.diff(FS)).round(),'measurements used',len(ms),'of',N_NEAR,'within 1 km')
    bands=[(0,100),(100,200),(200,300),(300,500),(500,750),(750,1000),(1000,1500)]
    FL=formlines();out={}
    for h0,gr in((150,.5),(75,.5),(300,.5),(150,.25),(150,1.)):
        R=run(h0,gr);T=truth(R['S'],R['Z']);ax=lambda x:np.abs((np.degrees(x)+90)%180-90)
        print(f'\n== window {h0} m, growth {gr}'+('  <- fixed in advance' if (h0,gr)==(150,.5) else '  (sensitivity)'))
        tb=[]
        for lo,hi in bands:
            m=(R['Z']>lo)&(R['Z']<=hi)&(T!='');r=dict(band=f'{lo}-{hi}',cells=m.sum(),drape_all=(R['drape'][m]==T[m]).mean())
            for k in('straight','smooth'):
                p=m&(R[k]!='');r[k+'_cov']=p.sum()/m.sum();r[k+'_acc']=(R[k][p]==T[p]).mean();r[k+'_drape_same']=(R['drape'][p]==T[p]).mean()
            f=FL[(FL[:,1]>lo)&(FL[:,1]<=hi)];ii=np.clip(np.round((f[:,0]-12.5)/25).astype(int),0,len(R['s'])-1);jj=np.clip(np.round(f[:,1]/25).astype(int)-1,0,len(R['z'])-1)
            for k in('T1','T2'):
                e_=ax(R[k][jj,ii]-f[:,2]);e_=e_[~np.isnan(e_)];r['dip_'+k]=np.median(e_)
            r['dip_flat']=np.median(ax(f[:,2]));tb.append(r)
        tb=pd.DataFrame(tb).round(2);print(tb.to_string(index=False))
        if (h0,gr)==(150,.5): pickle.dump((R,T,tb),open('res.pkl','wb'))
