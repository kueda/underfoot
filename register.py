import numpy as np,json,math,io,urllib.request,geopandas as gpd,pandas as pd,shapely,pyproj,warnings
from shapely.geometry import LineString,Point
from concurrent.futures import ThreadPoolExecutor
from PIL import Image
warnings.filterwarnings('ignore')
SP='+proj=lcc +lat_1=38.43333333333333 +lat_2=37.06666666666667 +lat_0=36.5 +lon_0=-120.5 +x_0=609601.2192024384 +y_0=0 +datum=NAD27 +units=m +no_defs'
pdf=np.array([[61.2,94.6],[1305.8,117.9],[1915.4,914.7],[29.8,1667.3],[639.3,2465.8]])
sp=np.array([[444932.4,168118.6],[466885.8,167708.0],[477640.6,153653.3],[444376.5,140378.1],[455130.8,126294.7]])
X=np.c_[pdf,np.ones(5)];M=np.linalg.lstsq(X,sp,rcond=None)[0]
print('corner residuals m',np.hypot(*(X@M-sp).T).round(1))
L=(np.c_[[[1066.6,1590.7],[1283.3,1412.7],[1915.4,914.7]],np.ones(3)]@M);print(L)
line=LineString(L);s1=math.dist(L[0],L[1]);print('lengths',s1,line.length-s1)
json.dump(L.tolist(),open('line.json','w'))
# DEM
to=pyproj.Transformer.from_crs(SP,'EPSG:3857',always_xy=True)
S=np.arange(0,line.length,10.);P=shapely.get_coordinates(shapely.line_interpolate_point(line,S))
z=14;mx,my=to.transform(P[:,0],P[:,1]);W=20037508.342789244;n=2**z*256
px=(mx+W)/(2*W)*n;py=(W-my)/(2*W)*n
def get(t):
    u=f'https://s3.amazonaws.com/elevation-tiles-prod/terrarium/{z}/{t[0]}/{t[1]}.png'
    a=np.asarray(Image.open(io.BytesIO(urllib.request.urlopen(u,timeout=40).read())).convert('RGB')).astype(float);return t,a[...,0]*256+a[...,1]+a[...,2]/256-32768
tiles=set(zip((px//256).astype(int),(py//256).astype(int)))
with ThreadPoolExecutor(12) as e: TT=dict(e.map(get,tiles))
el=np.array([TT[(int(a//256),int(b//256))][int(b%256),int(a%256)] for a,b in zip(px,py)])
np.savez('prof.npz',S=S,el=el,P=P)
# section surface
D='mf2342/x/oakdb/';a=gpd.read_file(D+'oak-xsb.e00',layer='ARC');su=a[a.LTYPE.str.startswith('surface')]
c=np.vstack([shapely.get_coordinates(g) for g in su.geometry]);c=c[np.argsort(c[:,0])]
x0,xb,x1=-20924.8,-16003.,-1989.7
bb=[g for g in a.geometry if g.length>2000 and abs(g.coords[0][0]-g.coords[-1][0])<5];print('vertical lines',[(g.coords[0],g.coords[-1]) for g in bb])
def x2s(x): return np.where(x<xb,(x-x0)/(xb-x0)*s1,s1+(x-xb)/(x1-xb)*(line.length-s1))
ys=np.interp(S,x2s(c[:,0]),c[:,1]);r=ys-el
f=np.polyfit(S,r,1);print('tilt slope',f,'deg',math.degrees(math.atan(f[0])),'resid sd',np.std(r-np.polyval(f,S)));
for i in range(0,len(S),190): print(int(S[i]),round(el[i]),round(ys[i]),round(r[i]),round(r[i]-np.polyval(f,S[i])))
# lag check
b=el-el.mean();d=(ys-np.polyval(f,S));d-=d.mean()
for lag in range(-60,61,10): 
    q=np.roll(d,lag);print(lag*10,np.corrcoef(b[60:-60],q[60:-60])[0,1].round(3),end=' | ')
# units along line
G=pd.concat([gpd.read_file(D+q+'-geol.e00',layer='PAL')[['PTYPE','geometry']] for q in 'ri bv ow oe lt sl ha'.split()]);G.crs=None;G['geometry']=G.buffer(0);G['PTYPE']=G.PTYPE.fillna('').str.strip();G=G[G.PTYPE!=''].reset_index(drop=True)
t=shapely.STRtree(G.geometry.values);u=np.full(len(S),'',object);i,j=t.query(shapely.points(P),predicate='within');u[i]=G.PTYPE.values[j]
Z=gpd.read_file(D+'oak-xsb.e00',layer='PAL');Z['PTYPE']=Z.PTYPE.fillna('').str.strip();tz=shapely.STRtree(Z.geometry.values)
s2x=lambda s:np.where(s<s1,x0+s/s1*(xb-x0),xb+(s-s1)/(line.length-s1)*(x1-xb))
v=np.full(len(S),'',object);i,j=tz.query(shapely.points(s2x(S),ys-12),predicate='within');v[i]=Z.PTYPE.values[j]
print('\nsurface unit agreement',(u==v).mean())
def runs(w): 
    o=[];p=0
    for k in range(1,len(w)+1):
        if k==len(w) or w[k]!=w[p]: o.append(f'{w[p]}@{int(S[p])}');p=k
    return ' '.join(o)
print('MAP',runs(u));print('SEC',runs(v))
