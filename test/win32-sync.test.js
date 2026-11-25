'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const vm = require('vm');
const fs = require('fs');
const path = require('path');
const { EventEmitter } = require('events');
const { PassThrough, Writable } = require('stream');
const source = fs.readFileSync(path.join(__dirname, '../lib/win32-sync-port.js'), 'utf8');
const tick = () => new Promise(resolve => setImmediate(resolve));
function fixture({platform = 'win32', arch = 'x64', onCommand, spawnError, accessError, handshake = true, stuck = false, appendFile = fs.appendFile} = {}) {
    const child = new EventEmitter(), commands = [], timers = new Set();
    child.stdout = new PassThrough(); child.stderr = new PassThrough();
    child.send = message => child.stdout.write(JSON.stringify({v: 1, ...message}) + '\n');
    child.stdin = new Writable({write(data, enc, done) {
        const cmd = JSON.parse(data.toString()); commands.push(cmd); done();
        process.nextTick(() => {
            if (onCommand && onCommand(cmd, child) === false) return;
            child.send({type: 'reply', id: cmd.id, ok: true, written: cmd.data ? Buffer.from(cmd.data, 'base64').length : 0});
            if (cmd.op === 'close') process.nextTick(() => child.emit('close', 0, null));
        });
    }});
    child.stdin.on('finish', () => { if (!stuck) process.nextTick(() => child.emit('close', 0, null)); });
    child.kill = () => { child.killed = true; process.nextTick(() => child.emit('close', 1, null)); };
    let spawnOptions, exe;
    const exports = {exports: {}};
    const realRequire = require;
    const sandbox = {
        module: exports, Buffer, __dirname: path.join(__dirname, '../lib'),
        process: {platform, arch, pid: 123, nextTick: process.nextTick, emitWarning: process.emitWarning},
        setTimeout: (fn, ms) => { const t = setTimeout(() => {timers.delete(t); fn();}, ms); timers.add(t); return t; },
        clearTimeout: t => {timers.delete(t); clearTimeout(t);},
        require: name => {
            if(name === 'fs') return {mkdir:fs.mkdir, appendFile, constants: fs.constants, accessSync: () => {if(accessError)throw accessError;}};
            if(name === 'child_process') return {spawn: (file, args, opts) => {
                exe = file; spawnOptions = opts;
                process.nextTick(() => {
                    if(spawnError)child.emit('error', spawnError);
                    else if(handshake)child.send({type: 'hello', build: 'test', bits: arch === 'ia32' ? 32 : 64});
                }); return child;
            }};
            return realRequire(name);
        }
    };
    vm.runInNewContext(source, sandbox);
    const Port = exports.exports;
    return {Port, child, commands, timers, get exe(){return exe;}, get spawnOptions(){return spawnOptions;}};
}
async function opened(f) {
    let port;
    await new Promise((resolve, reject) => {port = new f.Port({path:'COM11',baudRate:9600,parity:'EVEN'}, e => e ? reject(e) : resolve());});
    return port;
}
async function closed(port) {await new Promise((resolve,reject)=>port.close(e=>e?reject(e):resolve()));}

test('open config, safe spawn, pre-open write and arbitrary binary RX', async () => {
    const f=fixture();let rx;let calls=0;
    const p=new f.Port({path:'COM11',baudRate:'9600',parity:'EVEN'},e=>assert.ifError(e));
    p.on('data', b=>rx=b);
    const payload=Buffer.from([0,254,255,10,13]);
    await new Promise((resolve,reject)=>p.write(payload,e=>{calls++;e?reject(e):resolve();}));
    assert.equal(calls,1);assert.equal(f.commands[0].parity,'even');assert.equal(f.commands[0].baud,9600);
    assert.equal(f.spawnOptions.shell,false);assert.match(f.exe,/windows[\\/]x64/);
    assert.deepEqual(Buffer.from(f.commands[1].data,'base64'),payload);
    const line=JSON.stringify({v:1,type:'data',data:payload.toString('base64')})+'\n';
    f.child.stdout.write(line.slice(0,8));f.child.stdout.write(line.slice(8));assert.deepEqual(rx,payload);
    await closed(p);assert.equal(f.timers.size,0);
});
test('32-bit Node chooses x86', async()=>{const f=fixture({arch:'ia32'});const p=await opened(f);assert.match(f.exe,/windows[\\/]x86/);await closed(p);});
test('non-Windows and missing binary fail through open callback only', async()=>{
    for(const opts of [{platform:'darwin'},{accessError:new Error('ENOENT')}]){
        const f=fixture(opts);let count=0;const p=new f.Port({path:'COM11',baudRate:9600},e=>{assert(e);count++;});
        p.on('error',()=>assert.fail('unexpected error event'));await tick();assert.equal(count,1);assert.equal(p.isOpen,false);assert.equal(f.timers.size,0);
    }
});
test('native open failure is not duplicated as close/error',async()=>{
    const f=fixture({onCommand:(cmd,c)=>{if(cmd.op==='open'){c.send({type:'reply',id:cmd.id,ok:false,phase:'open',win32Code:5,message:'access denied'});return false;}}});
    let calls=0;const p=new f.Port({path:'COM11',baudRate:9600},e=>{assert.equal(e.win32Code,5);calls++;});
    p.on('error',()=>assert.fail('duplicate'));p.on('close',()=>assert.fail('initial failure close'));
    await tick();await tick();assert.equal(calls,1);assert.equal(f.timers.size,0);
});
test('early RX, partial write, update, set and flush callbacks',async()=>{
    const f=fixture({onCommand:(cmd,c)=>{if(cmd.op==='write'){c.send({type:'data',data:'/wA='});c.send({type:'reply',id:cmd.id,ok:true,written:1});return false;}}});
    const p=await opened(f);let rx;p.on('data',b=>rx=b);
    await new Promise(resolve=>p.write(Buffer.from([1,2]),e=>{assert.equal(e.phase,'write');assert.equal(e.writtenBytes,1);resolve();}));
    assert.deepEqual(rx,Buffer.from([255,0]));
    assert.equal(p.isHealthy,false);
    await closed(p);
    const hf = fixture();
    const healthy = await opened(hf);
    for(const [op,arg] of [['update',{baudRate:1200}],['set',{rts:false,dtr:true}],['flush',null]])await new Promise((resolve,reject)=>{const cb=e=>e?reject(e):resolve();arg?healthy[op](arg,cb):healthy[op](cb);});
    assert.equal(hf.commands.find(c=>c.op==='update').baud,1200);
    assert.equal(hf.commands.find(c=>c.op==='set').rts,false);
    await closed(healthy);
});
test('unexpected exit fails pending write once and emits one close',async()=>{
    const f=fixture({onCommand:cmd=>cmd.op==='write'?false:undefined});const p=await opened(f);let errors=0,closes=0,calls=0;
    p.on('error',()=>errors++);p.on('close',()=>closes++);
    p.write(Buffer.from([1]),e=>{assert(e);calls++;});await tick();f.child.emit('close',9,null);await tick();
    assert.equal(errors,1);assert.equal(closes,1);assert.equal(calls,1);assert.equal(f.timers.size,0);
});
test('protocol errors kill only this bridge',async()=>{
    const f=fixture();const p=await opened(f);let error;p.on('error',e=>error=e);
    f.child.send({v:99,type:'data',data:'AA=='});await tick();assert(error);assert.equal(f.child.stdin.writableEnded,true);assert.equal(f.timers.size,0);
});
test('close during startup cancels callback and pending writes',async()=>{
    const f=fixture({handshake:false});let opens=0,writes=0;
    const p=new f.Port({path:'COM11',baudRate:9600},e=>{assert(e);opens++;});
    p.write(Buffer.from([1]),e=>{assert(e);writes++;});await tick();await closed(p);await tick();
    assert.equal(opens,1);assert.equal(writes,1);assert.equal(f.timers.size,0);
});
test('oversized writes rejected without transmitting',async()=>{
    const f=fixture();const p=await opened(f);
    await new Promise(resolve=>p.write(Buffer.alloc(1024*1024+1),e=>{assert(e);resolve();}));
    assert(!f.commands.some(c=>c.op==='write'));await closed(p);
});
test('startup timeout kills hung child and leaves no callbacks/timers',async()=>{
    const f=fixture({handshake:false});let errors=0;
    await new Promise(resolve=>{
        const p=new f.Port({path:'COM11',baudRate:9600},e=>{assert.equal(e.code,'ERR_BRIDGE_TIMEOUT');resolve();});
        p.on('error',()=>errors++);
    });
    await tick();assert.equal(errors,0);assert.equal(f.child.stdin.writableEnded,true);assert.equal(f.timers.size,0);
});
test('native close failure reaches close callback once',async()=>{
    const f=fixture({onCommand:(cmd,c)=>{if(cmd.op==='close'){c.send({type:'reply',id:cmd.id,ok:false,phase:'close',win32Code:6});return false;}}});
    const p=await opened(f);let errors=0,closes=0;
    p.on('error',()=>errors++);p.on('close',()=>closes++);
    await new Promise(resolve=>p.close(e=>{assert.equal(e.win32Code,6);resolve();}));
    await tick();assert.equal(errors,1);assert.equal(closes,1);assert.equal(f.timers.size,0);
});

test('unconfirmed exit blocks a second bridge for the same COM', async () => {
    const f = fixture({stuck:true});
    const first = await opened(f);
    first.on('error', () => {});
    f.child.send({v:99,type:'data'});
    const err = await new Promise(resolve => new f.Port({path:'com11',baudRate:2400},resolve));
    assert.equal(err.code,'ERR_BRIDGE_STILL_PRESENT');
    f.child.emit('close',1,null);
    assert.equal(f.timers.size,0);
});

test('diagnostics correlate native stages, baud-specific commands and confirmed exit', async () => {
    const f = fixture();
    f.child.pid = 6224;
    const dir = fs.mkdtempSync(path.join(require('os').tmpdir(),'zserial-test-'));
    try {
        const port = new f.Port({path:'COM17', baudRate:9600, autoOpen:false, diagnosticDir:dir});
        await new Promise((resolve,reject) => port.open(err => err ? reject(err) : resolve()));
        await new Promise((resolve,reject) => port.write(Buffer.from([0x68]),err => err ? reject(err) : resolve(),2400));
        f.child.stderr.write('event=close-received stage=ReadFile\n');
        await closed(port);
        let log = [];
        for (let retry=0; retry<100; retry++) {
            const files = fs.readdirSync(dir);
            if (files.length) log = fs.readFileSync(path.join(dir,files[0]),'utf8').trim().split('\n').filter(Boolean).map(JSON.parse);
            if (log.some(e => e.event === 'exit')) break;
            await new Promise(resolve => setTimeout(resolve,10));
        }
        const tx = log.find(e => e.event==='request' && e.op==='write');
        assert.equal(tx.baud,2400);
        assert.equal(f.commands.find(c => c.op==='write').baud,2400);
        assert.ok(log.some(e => e.event==='reply' && e.id===tx.id && e.written===1));
        assert.ok(log.some(e => e.event==='native' && e.text.includes('ReadFile')));
        assert.equal(log.at(-1).event,'exit');
        assert.equal(log.at(-1).bridgePid,6224);
    } finally { fs.rmSync(dir,{recursive:true,force:true}); }
});

test('close rejects further writes and waits for actual process exit after acknowledgement', async () => {
    const f = fixture({onCommand(cmd, child) {
        if (cmd.op === 'close') {
            child.send({type:'reply',id:cmd.id,ok:true});
            return false;
        }
    }});
    const port = await opened(f);
    let completed = 0;
    port.close(err => {assert.ifError(err); completed++;});
    await new Promise(resolve => port.write(Buffer.from([1]), err => {
        assert.ok(err);
        resolve();
    }));
    await tick();
    assert.equal(completed,0);
    assert.equal(f.commands.filter(cmd => cmd.op==='write').length,0);
    f.child.emit('close',0,null);
    assert.equal(completed,1);
    assert.equal(f.timers.size,0);
});

test('close bypasses a full operation queue and owns its timeout', async()=>{
    const f=fixture({onCommand:(cmd)=>cmd.op==='write'?false:undefined});
    const p=await opened(f);let canceled=0;
    for(let i=0;i<256;i++)p.write(Buffer.from([i]),e=>{assert(e);canceled++;});
    assert.equal(p._pending.size,256);
    const done=closed(p);
    assert.equal(f.timers.size,1); // one close deadline; no competing request timer
    await done;
    assert.equal(canceled,256);assert.equal(f.commands.at(-1).op,'close');assert.equal(f.timers.size,0);
});
test('OS exit notification alone does not release the port before streams close', async()=>{
    const f=fixture({onCommand:(cmd,c)=>{if(cmd.op==='close'){c.send({type:'reply',id:cmd.id,ok:true});return false;}}});
    const p=await opened(f);let completed=0;
    p.close(e=>{assert.ifError(e);completed++;});await tick();
    f.child.emit('exit',0,null);assert.equal(completed,0);assert.equal(p.bridgePresent,true);
    f.child.emit('close',0,null);assert.equal(completed,1);assert.equal(p.bridgePresent,false);
    f.child.emit('close',0,null);assert.equal(completed,1);assert.equal(f.timers.size,0);
});

test('native device failure prevents further I/O but permits explicit close', async()=>{
    const f=fixture({onCommand(cmd,c){if(cmd.op==='write'){c.send({type:'reply',id:cmd.id,ok:false,phase:'WriteFile',win32Code:1450});return false;}}});
    const p=await opened(f);
    const write=()=>new Promise(resolve=>p.write(Buffer.from([1]),resolve));
    assert.equal((await write()).win32Code,1450);
    assert.equal(p.isHealthy,false);
    assert.equal((await write()).win32Code,1450);
    assert.equal(f.commands.filter(c=>c.op==='write').length,1);
    await closed(p);assert.equal(f.timers.size,0);
});

test('busy diagnostic file retries asynchronously without delaying port close', async()=>{
    let attempts=0, text='';
    const f=fixture({appendFile(file,data,encoding,cb){
        attempts++;
        setImmediate(()=>{if(attempts===1)cb(Object.assign(new Error('busy'),{code:'EBUSY'}));else {text+=data;cb(null);}});
    }});
    const dir=fs.mkdtempSync(path.join(require('os').tmpdir(),'zserial-log-'));
    try {
        const p=new f.Port({path:'COM8',baudRate:2400,autoOpen:false,diagnosticDir:dir});
        await new Promise((resolve,reject)=>p.open(e=>e?reject(e):resolve()));
        await closed(p);
        assert.equal(text,''); // retry has not run; close is already complete
        for(let i=0;i<100&&!text.includes('"event":"exit"');i++)await new Promise(resolve=>setTimeout(resolve,10));
        assert.ok(attempts>=2);
        const records=text.trim().split('\n').map(JSON.parse);
        assert.equal(records[0].event,'spawn');
        assert.equal(records.at(-1).event,'exit');
    } finally {fs.rmSync(dir,{recursive:true,force:true});}
});

test('confirmed exit with stuck pipes releases after bounded drain, once only', async()=>{
    const f=fixture({stuck:true,onCommand(cmd,c){if(cmd.op==='close'){c.send({type:'reply',id:cmd.id,ok:true});return false;}}});
    const p=await opened(f);let released=0,completed=0;
    p.on('bridgeReleased',()=>released++);
    const finished=new Promise(resolve=>p.close(e=>{assert.ifError(e);completed++;resolve();}));
    await tick();f.child.emit('exit',0,null);
    assert.equal(p.bridgePresent,true);
    await finished;
    assert.equal(p.bridgePresent,false);
    for(const stream of [f.child.stdin,f.child.stdout,f.child.stderr])assert.equal(stream.destroyed,true);
    f.child.emit('close',0,null);
    assert.equal(released,1);assert.equal(completed,1);assert.equal(f.timers.size,0);
});

test('repeated close checks original process exit evidence instead of cached error',async()=>{
    const f=fixture({stuck:true,onCommand:cmd=>cmd.op==='close'?false:undefined});
    const p=await opened(f);
    p._state='failed';p.isOpen=false;
    p._releaseError=Object.assign(new Error('old failure'),{code:'ERR_BRIDGE_STILL_PRESENT'});
    const err=await new Promise(resolve=>p.close(resolve));
    assert.equal(err.code,'ERR_BRIDGE_STILL_PRESENT');assert.equal(p.bridgePresent,true);
    f.child.exitCode=0;f.child.signalCode=null;
    await closed(p);
    assert.equal(p.bridgePresent,false);assert.equal(f.timers.size,0);
});

test('close ACK switches to an exit deadline and accepts ACK draining after exit',async()=>{
    let closeId;
    const f=fixture({stuck:true,onCommand:cmd=>{if(cmd.op==='close'){closeId=cmd.id;return false;}}});
    const p=await opened(f);
    const finish=closed(p);await tick();
    f.child.emit('exit',0,null);
    f.child.send({type:'reply',id:closeId,ok:true});
    assert.equal(p._closeAcknowledged,true);
    assert.equal(f.timers.size,1); // only bounded stdio drain remains
    f.child.emit('close',0,null);await finish;
    assert.equal(f.timers.size,0);
});
