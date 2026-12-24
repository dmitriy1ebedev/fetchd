import os,sys,hashlib,subprocess,time,threading,http.server,functools,json,statistics,platform,urllib.request
from pathlib import Path
b=Path(__file__).parent
if len(sys.argv)>1:
 url,out,sha,size=sys.argv[1:]
 h=hashlib.sha256()
 with urllib.request.urlopen(url,timeout=60) as r,open(out+".part","wb") as f:
  while chunk:=r.read(1024*1024): f.write(chunk)
  f.flush();os.fsync(f.fileno())
 with open(out+".part","rb") as f:
  while chunk:=f.read(1024*1024):h.update(chunk)
 assert h.hexdigest()==sha and os.path.getsize(out+".part")==int(size)
 os.rename(out+".part",out)
 sys.exit()
home=Path.home()
subprocess.run(["/opt/homebrew/bin/go","build","-o",str(b/"go-fetch"),"."],cwd=b,check=True)
size=1024**3
p=b/"payload"
h=hashlib.sha256()
with p.open("wb") as f:
 for _ in range(1024):
  chunk=os.urandom(1024*1024);f.write(chunk);h.update(chunk)
 f.flush();os.fsync(f.fileno())
sha=h.hexdigest()
class Handler(http.server.SimpleHTTPRequestHandler):
 def log_message(self,*a):pass
server=http.server.ThreadingHTTPServer(("127.0.0.1",0),functools.partial(Handler,directory=str(b)))
threading.Thread(target=server.serve_forever,daemon=True).start()
url=f"http://127.0.0.1:{server.server_port}/payload"
rows=[]
for round in range(3):
 for lang in ["Python","Go","Rust"][round:]+["Python","Go","Rust"][:round]:
  out=str(b/"output")
  args=[sys.executable,__file__,url,out,sha,str(size)] if lang=="Python" else [str(b/"go-fetch" if lang=="Go" else Path(os.environ["FETCH_RUST_BIN"])),"get","--url",url,"--out",out,"--sha256",sha,"--size",str(size),"--retries","1"]
  start=time.monotonic()
  r=subprocess.run(["/usr/bin/time","-l"]+args,capture_output=True,text=True,timeout=180)
  elapsed=time.monotonic()-start
  if r.returncode:raise RuntimeError(r.stderr)
  import re
  m=re.search(r"(\d+)\s+maximum resident set size",r.stderr)
  cpu=re.search(r"([\d.]+) user\s+([\d.]+) sys",r.stderr)
  assert os.path.getsize(out)==size
  rows.append(dict(language=lang,round=round+1,seconds=elapsed,MiB_s=1024/elapsed,peak_RSS_MiB=int(m[1])/1048576,cpu_seconds=float(cpu[1])+float(cpu[2])))
  os.unlink(out)
  print(rows[-1],flush=True)
(b/"results.json").write_text(json.dumps(dict(platform=platform.platform(),python=sys.version,go=subprocess.check_output(["/opt/homebrew/bin/go","version"],text=True).strip(),rows=rows),indent=2))
p.unlink()
print("BENCH_PASS",flush=True)
