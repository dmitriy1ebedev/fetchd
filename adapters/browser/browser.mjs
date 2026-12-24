import {chromium} from 'playwright';
import {mkdtemp,chmod,link,rm,open,stat} from 'node:fs/promises';
import {dirname,resolve,join} from 'node:path';
import {createHash} from 'node:crypto';
import {createReadStream} from 'node:fs';
import {execFile} from 'node:child_process';
import {promisify} from 'node:util';
export async function download(raw,out,{timeout=120000,zip=false,sha256,handoff}={}) {
 const u=new URL(raw); if(!['https:','http:'].includes(u.protocol)||u.username||u.password) throw Error('Invalid URL');
 out=resolve(out); const dir=await mkdtemp(join(dirname(out),'.fetchd-browser-')); await chmod(dir,0o700); let browser; let progressTimer; let buttonTask; let session; let guid; let previous=0; let last=performance.now();
 try {
  browser=await chromium.launch({headless:true,chromiumSandbox:true,timeout:30000});
  const context=await browser.newContext({acceptDownloads:true}); const page=await context.newPage();
  session=await browser.newBrowserCDPSession();
  await session.send('Browser.setDownloadBehavior',{behavior:'allowAndName',downloadPath:dir,eventsEnabled:true});
  let latest=null;
  session.on('Browser.downloadWillBegin',e=>{if(!guid)guid=e.guid;});
  session.on('Browser.downloadProgress',e=>{if(e.guid===guid)latest=e;});
  progressTimer=setInterval(()=>{if(!latest)return;const now=performance.now(),bytes=latest.receivedBytes,total=latest.totalBytes>0?latest.totalBytes:null,speed=Math.max(0,bytes-previous)/Math.max(.001,(now-last)/1000);previous=bytes;last=now;console.error(JSON.stringify({event:'progress',bytes,total,bytes_per_second:speed,eta_seconds:total!==null&&speed>0?Math.max(0,total-bytes)/speed:null}));},1000);
  page.on("domcontentloaded",()=>console.error(JSON.stringify({event:"diagnostic",code:"navigation_finished"})));
  const diag=code=>console.error(JSON.stringify({event:'diagnostic',code}));
  page.on('pageerror',()=>diag('javascript_error'));
  page.on('response',r=>{if(r.status()===401||r.status()===403)diag('access_denied');else if(r.status()===429)diag('rate_limited');else if(r.status()>=500)diag('server_error');});
  page.on('requestfailed',()=>diag('request_failed'));
  page.on('domcontentloaded',async()=>{try{const flags=await page.evaluate(()=>{const t=document.body?.innerText||'';return {login:/log in|sign in|войти/i.test(t),expired:/expired|invalid link|link is no longer/i.test(t),challenge:/verify you are human|checking your browser|just a moment/i.test(t),button:[...document.querySelectorAll('button,a')].some(e=>/download|скачать/i.test(e.innerText||''))}});if(flags.login)diag('login_visible');if(flags.expired)diag('expired_visible');if(flags.challenge)diag('challenge_visible');if(flags.button)diag('download_control_visible');}catch{}});
  const event=page.waitForEvent('download',{timeout});
  const navigation=page.goto(u.href,{waitUntil:'domcontentloaded',timeout}).catch(()=>{});
  if(zip && u.origin==='https://chatgpt.com' && u.pathname==='/data-export/download') {buttonTask=(async()=>{await navigation;for(let i=0;i<30;i++){if(page.isClosed()||guid)return;try{if(new URL(page.url()).origin!=='https://chatgpt.com'||new URL(page.url()).pathname!=='/data-export/download')return;const control=page.getByRole('button',{name:/^(download|download data|download export|загрузить|скачать|скачать данные)$/i}).or(page.getByRole('link',{name:/^(download|download data|download export|загрузить|скачать|скачать данные)$/i}));if(await control.count()===1&&await control.isVisible()&&await control.isEnabled()){diag('download_control_visible');await control.click({timeout:2000});diag('download_control_clicked');return;}}catch{}await new Promise(r=>setTimeout(r,500));}})();buttonTask.catch(()=>{});}
  const dl=await event; console.error(JSON.stringify({event:"diagnostic",code:"download_started"})); if(handoff && await handoff(dl.url())) {await dl.cancel(); return {mode:'handoff'};} const file=join(dir,'payload');
  let timer; try {await Promise.race([dl.saveAs(file),new Promise((_,reject)=>{timer=setTimeout(()=>reject(Error('Download timeout')),timeout)})]);} finally {clearTimeout(timer);}
  await navigation; const failure=await dl.failure(); if(failure) throw Error('Browser download failed');
  const info=await stat(file); if(!info.size) throw Error('Empty download');
  if(zip){const fd=await open(file,'r');try{const b=Buffer.alloc(4);await fd.read(b,0,4,0);if(!['504b0304','504b0506','504b0708'].includes(b.toString('hex')))throw Error('Not ZIP');}finally{await fd.close();}await promisify(execFile)('/usr/bin/unzip',['-tqq',file],{timeout:60000,maxBuffer:65536});}
  const hash=createHash('sha256');for await(const chunk of createReadStream(file))hash.update(chunk);const digest=hash.digest('hex');if(sha256&&digest!==sha256.toLowerCase())throw Error('SHA256 mismatch');
  await chmod(file,0o600);await link(file,out);return {bytes:info.size,sha256:digest,integrity:sha256?'expected_sha256':'unverified_source',mode:'browser'};
 } finally {clearInterval(progressTimer);try{await browser?.close();}finally{await rm(dir,{recursive:true,force:true});}}
}
