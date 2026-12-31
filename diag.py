import model as m,numpy as np,pandas as pd,pickle
R=m.run();T=m.truth(R['S'],R['Z'])
print('MODE',m.MODE,'| used',len(m.ms),'of',m.N_NEAR,'within 1 km; faults',len(m.FS))
a=m.X['ARC'];FL=m.formlines()
m.X['ARC']=a[a.LTYPE.str.startswith('form')];FF=m.formlines()
ax=lambda x:np.abs((np.degrees(x)+90)%180-90);tb=[]
for lo,hi in((0,100),(100,200),(200,300),(300,500),(500,750),(750,1000),(1000,1500)):
    b=(R['Z']>lo)&(R['Z']<=hi)&(T!='');r={'band':f'{lo}-{hi}'}
    for k in('straight','smooth'):
        p=b&(R[k]!='');dw=p&(R['drape']!=T);dr=p&(R['drape']==T)
        r[k+' cov']=p.sum()/b.sum();r[k+' acc']=(R[k][p]==T[p]).mean();r[k+' fixes%']=(R[k][dw]==T[dw]).mean();r[k+' n_dw']=dw.sum();r[k+' breaks%']=(R[k][dr]!=T[dr]).mean()
    f=FF[(FF[:,1]>lo)&(FF[:,1]<=hi)];ii=np.clip(np.round((f[:,0]-12.5)/25).astype(int),0,len(R['s'])-1);jj=np.clip(np.round(f[:,1]/25).astype(int)-1,0,59)
    for k in('T1','T2'):
        e=ax(R[k][jj,ii]-f[:,2]);e=e[~np.isnan(e)];r['formdip '+k]=np.median(e)
    r['flat']=np.median(ax(f[:,2]));tb.append(r)
print(pd.DataFrame(tb).round(2).to_string(index=False))
if m.MODE=='':
    a0=m.direction(m.S,np.full(len(m.S),150.),m.block(m.S))
    print('surface line: no dip %.2f, unit hidden under surficial %.2f, both ok %.2f'%(np.isnan(a0).mean(),(m.bed=='').mean(),(~np.isnan(a0)&(m.bed!='')).mean()))
    sh=(R['Z']<=300)&(T!='')
    for lo,hi,n in((0,m.s1,'B-B1'),(m.s1,14000,'B1-Calaveras'),(14000,m.LEN,'E of Calaveras')):
        q=sh&(R['S']>lo)&(R['S']<hi);p=q&(R['smooth']!='');print(n,'<300m cov',(p.sum()/q.sum()).round(2),'acc',(R['smooth'][p]==T[p]).mean().round(2),'drape',(R['drape'][p]==T[p]).mean().round(2))
    pickle.dump((R,T),open('res.pkl','wb'))
