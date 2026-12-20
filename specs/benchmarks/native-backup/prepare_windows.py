"""Build current and isolated control executables without editing production files."""
import argparse,difflib,json,pathlib,shutil,subprocess,tempfile
p=argparse.ArgumentParser()
p.add_argument('--workdir')
a=p.parse_args()
report=pathlib.Path(__file__).resolve().parent
repo=report.parents[2]
work=pathlib.Path(a.workdir) if a.workdir else pathlib.Path(tempfile.mkdtemp(prefix='etsdb-native-bench-'))
work.mkdir(parents=True,exist_ok=True)
mod=(repo/'go.mod').read_text(encoding='utf-8')
(work/'control.mod').write_text(mod,encoding='utf-8')
shutil.copyfile(repo/'go.sum',work/'control.sum')
index=(repo/'badger_index.go').read_text(encoding='utf-8')
range_code=index.replace('''\tif len(after) > 0 && !bytes.HasPrefix(after, prefix) {
\t\treturn nil, fmt.Errorf("index cursor is outside prefix")
\t}
''','').replace('\t\topts.Prefix = prefix','\t\topts.Prefix = nil').replace('for it.Seek(seek); it.ValidForPrefix(prefix) && len(page) < limit; it.Next() {','for it.Seek(seek); it.Valid() && len(page) < limit; it.Next() {\n if bytes.Compare(it.Item().Key(),prefixEnd(prefix))>=0 { break }')
if range_code==index:raise RuntimeError('posting-list scan changed; update the control overlay')
(work/'range_index.go').write_text(range_code,encoding='utf-8')
(work/'range-overlay.json').write_text(json.dumps({'Replace':{str(repo/'badger_index.go'):str(work/'range_index.go')}}),encoding='utf-8')
name='range-control.patch'
(report/name).write_text(''.join(difflib.unified_diff(index.splitlines(True),range_code.splitlines(True),fromfile='current',tofile='control')),encoding='utf-8')
def build(name,*flags):
 subprocess.run(['go','build',*flags,'-o',str(work/name),'./specs/benchmarks/native-backup'],cwd=repo,check=True)
build('current.exe')
build('range.exe','-modfile',str(work/'control.mod'),'-overlay',str(work/'range-overlay.json'))
shutil.copyfile(work/'current.exe',work/'current-postings.exe')
print(work)
