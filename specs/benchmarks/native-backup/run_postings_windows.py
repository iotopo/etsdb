import argparse,datetime,hashlib,json,pathlib,statistics,subprocess
out=pathlib.Path(__file__).resolve().parent
parser=argparse.ArgumentParser()
parser.add_argument('--workdir',required=True)
args=parser.parse_args()
work=pathlib.Path(args.workdir)
executables={'range_control':work/'range.exe','prefix_fixed':work/'current-postings.exe'}
result={'started':datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=8))).isoformat(),'binaries':{k:{'path':str(v),'sha256':hashlib.sha256(v.read_bytes()).hexdigest()} for k,v in executables.items()},'runs':[]}
for round in range(6):
 names=list(executables)
 if round%2:names.reverse()
 for name in names:
  process=subprocess.run([str(executables[name]),'postings'],capture_output=True,text=True,timeout=180)
  if process.returncode:raise RuntimeError(process.stdout+process.stderr)
  data=json.loads(process.stdout);data.update(variant=name,round=round+1)
  result['runs'].append(data)
  out.joinpath('postings.json').write_text(json.dumps(result,indent=2),encoding='utf-8')
 print(f'postings round {round+1}/6',flush=True)
result['completed']=datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=8))).isoformat()
out.joinpath('postings.json').write_text(json.dumps(result,indent=2),encoding='utf-8')
for name in executables:
 runs=[r for r in result['runs'] if r['variant']==name]
 print(name,json.dumps({case:{metric:statistics.median(r[case][metric] for r in runs) for metric in runs[0][case]} for case in ('table','tag')}))
