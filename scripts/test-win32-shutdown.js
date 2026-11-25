'use strict';
// Maintainer smoke test of the actual binaries. Never opens a COM port.
const {spawn}=require('child_process');
const fs=require('fs');
const path=require('path');
if(process.platform!=='win32')throw new Error('Run on Windows; this test executes the native binaries.');
const rounds=Number(process.argv[2]||50);
if(!Number.isInteger(rounds)||rounds<1||rounds>1000)throw new Error('Rounds must be 1..1000');
const log=path.resolve('native-shutdown-'+Date.now()+'.jsonl');
function record(v){fs.appendFileSync(log,JSON.stringify({time:new Date().toISOString(),...v})+'\n');}
function cycle(arch,round,mode){return new Promise((resolve,reject)=>{
 const child=spawn(path.join(__dirname,'../bin/windows',arch,'zserial-sync.exe'),[String(process.pid),'trace'],{windowsHide:true});
 let buffer='',ack=false,hello=false,stderr='';
 const timer=setTimeout(()=>{record({arch,round,mode,pid:child.pid,event:'deadline',stderr});child.kill();reject(new Error('Native shutdown deadline; see '+log));},8000);
 child.on('error',e=>{clearTimeout(timer);reject(e);});
 child.stderr.on('data',b=>{stderr=(stderr+b).slice(-16384);});
 child.stdout.on('data',b=>{
  buffer+=b;let i;
  while((i=buffer.indexOf('\n'))>=0){const line=buffer.slice(0,i);buffer=buffer.slice(i+1);let m;
   try{m=JSON.parse(line);}catch(e){clearTimeout(timer);child.kill();reject(e);return;}
   if(m.type==='hello'&&!hello){hello=true;
    if(mode==='close')child.stdin.write(JSON.stringify({v:1,id:1,op:'close'})+'\n');
    else child.stdin.end();
   }
   if(m.type==='reply'&&m.id===1&&m.ok)ack=true;
  }
 });
 child.on('close',(code,signal)=>{
  clearTimeout(timer);record({arch,round,mode,pid:child.pid,event:'close',code,signal,hello,ack,stderr});
  if(code!==0||signal||!hello||(mode==='close'&&!ack))reject(new Error('Native shutdown failed; see '+log));else resolve();
 });
});}
(async()=>{
 const archs=(process.arch==='x64'||process.env.PROCESSOR_ARCHITEW6432)?['x86','x64']:['x86'];
 for(const arch of archs)for(let round=1;round<=rounds;round++)for(const mode of ['close','eof'])await cycle(arch,round,mode);
 console.log('PASS: '+archs.join('/')+' x '+rounds+' rounds x close/EOF. Log: '+log);
})().catch(e=>{console.error(e);process.exitCode=1;});
