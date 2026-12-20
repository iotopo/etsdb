import argparse,datetime,hashlib,json,os,pathlib,platform,statistics,subprocess,time
p=argparse.ArgumentParser()
p.add_argument('--workdir',required=True)
p.add_argument('--legacy',required=True)
p.add_argument('--logical',required=True)
p.add_argument('--rounds',type=int,default=12)
p.add_argument('--extended-rounds',type=int,default=8)
a=p.parse_args()
out=pathlib.Path(__file__).resolve().parent
work=pathlib.Path(a.workdir)
variants={'legacy_multi':pathlib.Path(a.legacy),'single_logical':pathlib.Path(a.logical),'native_control':work/'unpatched.exe','native_fixed':work/'current.exe'}
result={'started':datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=8))).isoformat(),'platform':platform.platform(),'go':subprocess.check_output(['go','version'],text=True).strip(),'cpu_count':os.cpu_count(),'environment':{k:os.environ.get(k) for k in ('GOMAXPROCS','GOGC','GOEXPERIMENT')},'binaries':{},'short':[],'extended':[],'resources':[]}
for name,path in variants.items():
 result['binaries'][name]={'path':str(path),'sha256':hashlib.sha256(path.read_bytes()).hexdigest(),'build':subprocess.check_output(['go','version','-m',str(path)],text=True)}
def save():
 out.joinpath('measurements.json').write_text(json.dumps(result,indent=2,ensure_ascii=False),encoding='utf-8')
def run(name,args,extra=None):
 env=os.environ.copy()
 env.pop('ETSDB_MEASURE_ROWS',None)
 env.pop('ETSDB_MEASURE_QUERIES',None)
 if extra:env.update(extra)
 t=time.perf_counter()
 r=subprocess.run([str(variants[name]),*args],capture_output=True,text=True,env=env,timeout=180)
 if r.returncode:raise RuntimeError(f'{name}: {r.stdout}\n{r.stderr}')
 data=json.loads(r.stdout)
 data.update(variant=name,process_seconds=time.perf_counter()-t)
 return data
# One excluded warmup per executable. All measured processes run sequentially.
for name in variants:run(name,['1','workload'])
order=list(variants)
for i in range(a.rounds):
 sequence=order[i%4:]+order[:i%4]
 if (i//4)%2:sequence=list(reversed(sequence))
 for name in sequence:
  data=run(name,['1','workload']);data['round']=i+1
  result['short'].append(data);save()
 print(f'short round {i+1}/{a.rounds}',flush=True)
for i in range(a.extended_rounds):
 names=['native_control','native_fixed']
 if i%2:names.reverse()
 for name in names:
  data=run(name,['1','workload','restore'],{'ETSDB_MEASURE_ROWS':'65536','ETSDB_MEASURE_QUERIES':'1024'})
  data['round']=i+1;result['extended'].append(data);save()
 print(f'extended round {i+1}/{a.extended_rounds}',flush=True)
for count in (0,1,10,100):
 for i in range(3):
  for name in ('single_logical','native_fixed'):
   data=run(name,[str(count)]);data['round']=i+1
   result['resources'].append(data);save()
 print(f'resources databases={count}',flush=True)
result['completed']=datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=8))).isoformat()
save()
for group in ('short','extended'):
 print(group)
 for name in variants:
  rows=[x for x in result[group] if x['variant']==name]
  if not rows:continue
  keys=['write_rows_per_second','write_batch_p50_ns','write_batch_p95_ns','write_batch_p99_ns','query_p50_ns','query_p95_ns','query_p99_ns','compact_ns','backup_ns','backup_bytes','restore_ns']
  print(name,json.dumps({k:statistics.median(x[k] for x in rows) for k in keys if k in rows[0]}),flush=True)
