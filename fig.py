import model as m,numpy as np,pickle,matplotlib;matplotlib.use('Agg')
import matplotlib.pyplot as plt,shapely
from matplotlib.collections import PolyCollection
from matplotlib.patches import Patch
from scipy.ndimage import label
R,T=pickle.load(open('res.pkl','rb'));INK,SEC,GRID='#191919','#666666','#e7e7e7'
plt.rcParams.update({'font.family':'DejaVu Sans','font.size':9,'text.color':INK,'axes.edgecolor':'#c2c2c2','xtick.color':SEC,'ytick.color':SEC,'axes.labelcolor':SEC})
# approximates the USGS map sheet's unit colors
C=dict(Jgb='#8d5a9a',gb='#8d5a9a',Jsv='#ee82e0',Jpb='#c48a7c',KJk='#5a9a68',Kjm='#6cb40a',Ko='#8fe0a0',Ksc='#c3d3ae',Kcv='#6df00a',Kr='#a9bd62',Tsm='#b98a5c',Tcc='#f0bc48',Tes='#5cc8b0',Ta='#1ea0e8',Tor='#e8743c',Tmll='#dcc096',Tmlu='#ecd8c0',Tus='#dcc000',Tn='#c98f58',Tbg='#f4ac6c',Tbf='#e4562c',Tbe='#d8800c',Tbd='#f4b400',Tr='#cfa678',Tbr='#f2b050',Th='#c4b078',Tt='#a85a14',To='#c4a050',Tcs='#eee080',Ts='#c08050',Tshc='#c0e4f0',Tgvt='#e4b800',Tc='#e0c080',H2O='#9adcf0')
DM=1200;top=R['z']<=DM;km=lambda s:np.asarray(s)/1000
fig=plt.figure(figsize=(22,13.2),facecolor='white')
W=.925;H=W*22*((DM+650)/1000)/(m.LEN/1000)/13.2
axs=[fig.add_axes([.045,y,W,H]) for y in(.785,.575,.375)]
def base(a,t):
    a.set_xlim(0,km(m.LEN));a.set_ylim(-1.15,.7);a.set_anchor('SW');a.set_aspect('equal');a.plot(km(m.S),km(m.el),color=INK,lw=1,zorder=6)
    a.set_yticks([-1,-.5,0,.5]);a.set_yticklabels(['-1,000','-500','sea level','500 m'])
    a.text(0,1.02,t,transform=a.transAxes,fontsize=13,weight='bold',va='bottom',**{})
    for s in('top','right'):a.spines[s].set_visible(False)
def cells(a,col):
    s,e=R['s'],m.topo(R['s']);v,c=[],[]
    for j in np.where(top)[0]:
        for i in range(len(s)):
            if col[j,i] is None:continue
            y1=e[i]-R['z'][j]+12.5+(12.5 if j==0 else 0);y0=e[i]-R['z'][j]-12.5;v.append([(km(s[i]-12.7),km(y0)),(km(s[i]+12.7),km(y0)),(km(s[i]+12.7),km(y1)),(km(s[i]-12.7),km(y1))]);c.append(col[j,i])
    a.add_collection(PolyCollection(v,facecolors=c,edgecolors='none',antialiased=False,zorder=2))
def labels(a,U,mn):
    for n in set(U[top].ravel())-{''}:
        l,k=label((U==n)&top[:,None])
        for q in range(1,k+1):
            j,i=np.where(l==q)
            if len(j)<mn or (mn>45 and np.ptp(i)<9):continue
            p=np.argmin((j-j.mean())**2+(i-i.mean())**2);a.text(km(R['s'][i[p]]),km(m.topo(R['s'][i[p]])-R['z'][j[p]]),n,fontsize=8,ha='center',va='center',zorder=8)
col=lambda U:np.vectorize(lambda x:C.get(x,'#dddddd') if x else '#f3f3f3',otypes=[object])(U)
base(axs[0],"USGS section B–B′–B″ (drawn by a geologist, R.W. Graymer, 2000)");cells(axs[0],col(T));labels(axs[0],T,46)
a=m.X['ARC'];
for g,t in zip(a.geometry,a.LTYPE.str.strip()):
    if t.startswith(('fault','thrust','form','contact')):
        c=shapely.get_coordinates(g);s=m.x2s(c[:,0]);y=c[:,1]-np.polyval(m.F,s)
        if (m.topo(s)-y).max()<-5:continue
        k=(m.topo(s)-y)<=DM*1.02
        s,y=np.where(k,s,np.nan),np.where(k,y,np.nan)
        if k.sum()>1:axs[0].plot(km(s),km(y),color=INK,lw=1.3 if t.startswith(('fault','thrust')) else .35,zorder=5)
U=R['straight'];base(axs[1],"Simple slice (computed from the surface map and strike/dip points only; ticks are measured dips, dashed lines are faults assumed vertical)");cells(axs[1],col(U));labels(axs[1],U,46)
for f in m.FS:
    y=m.topo(f);axs[1].plot([km(f)]*2,[km(y),km(y-DM)],color=INK,lw=.8,ls=(0,(4,3)),zorder=5)
for s,t in zip(m.ms,m.th):
    c,n=np.cos(t),np.sin(t);c,n=(c,n) if n<0 else (-c,-n);y=m.topo(s);axs[1].plot(km([s,s+110*c]),km([y+15,y+15+110*n]),color=INK,lw=.9,zorder=7)
base(axs[2],"Where they agree");mt=np.full(T.shape,'#ffffff',object);has=T!='';mt[has]='#e4e4e4';p=has&(U!='');mt[p&(U==T)]='#257de0';mt[p&(U!=T)]='#f47230';cells(axs[2],mt)
axs[2].legend(handles=[Patch(color='#257de0',label='same unit'),Patch(color='#f47230',label='different unit'),Patch(color='#e4e4e4',label='slice has no answer'),Patch(facecolor='white',edgecolor='#c2c2c2',label='not drawn by USGS, or loose surface deposits')],loc='upper right',bbox_to_anchor=(1,1.17),ncol=4,frameon=False,fontsize=10)
axs[2].set_xlabel('km from B (southwest) to B″ (northeast), no vertical exaggeration')
for n,s in(('B',0),('B′',m.s1),('B″',m.LEN)):axs[0].text(km(s),.60,n,fontsize=12,weight='bold',ha={'B':'left','B′':'center','B″':'right'}[n])
for n,s in(('Chabot fault',2300),('Moraga fault',6850),('Las Trampas Ridge',11700),('Calaveras fault',14350)):axs[0].text(km(s),.64,n,fontsize=9,color=SEC,ha='center')
# charts
bd=[(0,100),(100,200),(200,300),(300,500),(500,750),(750,1000),(1000,1500)];x=np.arange(7);D={k:[] for k in('cov','acc','dr','fix')}
for lo,hi in bd:
    b=(R['Z']>lo)&(R['Z']<=hi)&has;p=b&(U!='');w=p&(R['drape']!=T);D['cov'].append(p.sum()/b.sum());D['acc'].append((U[p]==T[p]).mean());D['dr'].append((R['drape'][p]==T[p]).mean());D['fix'].append((U[w]==T[w]).mean())
for k,(t,s) in enumerate((('How much of the section it can fill in',[('cov','#257de0','simple slice')]),('Correct unit, where it gives an answer',[('acc','#257de0','simple slice'),('dr','#8a8a8a','surface map\nextended straight down')]),('Correct unit, where straight down is wrong',[('fix','#257de0','simple slice')]))):
    a=fig.add_axes([.045+k*.325,.06,.255,.21]);a.set_ylim(0,1);a.set_xlim(-.2,6.4)
    for q,c,n in s:a.plot(x,D[q],color=c,lw=2,marker='o',ms=7,mec='white',mew=1.5)
    a.set_yticks([0,.25,.5,.75,1]);a.set_yticklabels(['0%','25%','50%','75%','100%']);a.set_xticks(x);a.set_xticklabels([f'{l:,}–{h:,}' for l,h in bd],fontsize=8);a.grid(axis='y',color=GRID,lw=.8);a.set_axisbelow(True)
    for z in('top','right','left'):a.spines[z].set_visible(False)
    a.tick_params(length=0);a.set_title(t,loc='left',fontsize=12,weight='bold',color=INK);a.set_xlabel('meters below the surface')
    for q in ((0,3,6) if k!=1 else ()):a.annotate(f"{D[s[0][0]][q]:.0%}",(x[q],D[s[0][0]][q]),xytext=(0,9),textcoords='offset points',ha='center')
    if k==1:a.text(4.15,.73,'simple slice',color=INK);a.text(2.3,.42,'surface map extended\nstraight down',color=INK)
fig.savefig('bb-comparison.png',dpi=130);print(D)
