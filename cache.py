import geopandas as gpd,pandas as pd,sys,pickle,warnings
warnings.filterwarnings('ignore')
D='mf2342/x/oakdb/';q=sys.argv[1]
from shapely.geometry import LineString,box
import json
L=json.load(open('line.json'));z=LineString(L).buffer(2500)
if q=='x':
    pickle.dump({k:gpd.read_file(D+'oak-xsb.e00',layer=k) for k in('ARC','PAL')},open('c_x.pkl','wb'));sys.exit()
o={}
for k,f in(('PAL','geol'),('ARC','geol'),('LAB','strc')):
    try: g=gpd.read_file(D+f'{q}-{f}.e00',layer=k)
    except Exception: continue
    g=g[g.intersects(z)]
    if k=='PAL': g['geometry']=g.buffer(0).intersection(z)
    o[k]=g
pickle.dump(o,open(f'c_{q}.pkl','wb'))
