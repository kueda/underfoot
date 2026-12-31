import geopandas as gpd,pandas as pd,numpy as np,warnings
from scipy.spatial import cKDTree
warnings.filterwarnings('ignore')
P='mf2342/x/oakdb/';S=[];F=[]
for q in 'ri bv oe lt ha'.split():
    S.append(gpd.read_file(P+q+'-strc.e00',layer='LAB')[['PTTYPE','DIP','STRIKE','geometry']]);F.append(gpd.read_file(P+q+'-strc.e00',layer='ARC')[['LTYPE','geometry']])
S=pd.concat(S).reset_index(drop=True);F=pd.concat(F).reset_index(drop=True)
S=S[S.PTTYPE.str.contains('bedding')&~S.PTTYPE.str.contains('foliation')].drop_duplicates(['DIP','STRIKE','geometry']).reset_index(drop=True)
ot=S.PTTYPE.str.startswith('ot').values;print('bedding',len(S),'overturned',ot.sum(),'dip>=60 %.2f'%(S.DIP>=60).mean(),'median',S.DIP.median())
xy=np.c_[S.geometry.x,S.geometry.y];st=np.radians(S.STRIKE.values.astype(float));d=np.radians(S.DIP.values.astype(float))
dd=np.c_[np.cos(st),-np.sin(st)] # right-hand rule dip direction
for kind in('syncline','anticline'):
    f=F[F.LTYPE.str.contains(kind)&~F.LTYPE.str.contains('overturned')]
    tw=[]
    for g in f.geometry:
        for i in np.where(~ot)[0]:
            p=S.geometry[i];r=g.distance(p)
            if 20<r<400:
                m=g.project(p)
                if 1<m<g.length-1:
                    c=g.interpolate(m);v=np.array([c.x-p.x,c.y-p.y])/r;tw.append(v@dd[i]>0)
    print(kind,'beds dipping toward axis under right-hand rule',np.mean(tw).round(2),len(tw))
n=np.c_[np.sin(d)[:,None]*dd,np.cos(d)];n[ot]*=-1
t=cKDTree(xy);r=t.query_pairs(1000,output_type='ndarray');D=np.hypot(*(xy[r[:,0]]-xy[r[:,1]]).T)
c=(n[r[:,0]]*n[r[:,1]]).sum(1);A=np.degrees(np.arccos(np.clip(c,-1,1)));P0=np.degrees(np.arccos(np.clip(abs(c),0,1)))
for lo,hi in((1,100),(100,250),(250,500),(500,1000)):
    m=(D>=lo)&(D<hi);print(lo,hi,m.sum(),'median facing-aware',np.median(A[m]).round(),'plane-only',np.median(P0[m]).round())
k,_=t.query(xy,k=2);print('nearest neighbour median m',np.median(k[:,1]).round())
z=gpd.read_file(P+'oak-xsb.e00',layer='PAL');b=z.total_bounds;print('xsb size',b[2]-b[0],b[3]-b[1])
