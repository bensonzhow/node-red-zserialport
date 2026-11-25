'use strict';

const { EventEmitter } = require('events');
const { spawn } = require('child_process');
const path = require('path');
const fs = require('fs');

const activeBridges = new Map();
let openSequence = 0;
const VERSION = 1;
const MAX_WRITE = 1024 * 1024;
const MAX_LINE = 2 * 1024 * 1024;
const MAX_PENDING = 256;

// One asynchronous writer per daily file across all COM ports. Bounded memory,
// ordered batches, and bounded retries: diagnostics never block serial callbacks.
const traceWriters = new Map();
const TRACE_LIMIT = 2 * 1024 * 1024;
function queueTrace(dir, day, record) {
    const file = path.join(dir, day + '.jsonl');
    let w = traceWriters.get(file);
    if (!w) {
        w = {queue:[], bytes:0, busy:false, dropped:0, warned:false};
        traceWriters.set(file, w);
    }
    let line;
    try { line = JSON.stringify(record) + '\n'; }
    catch (_) { w.dropped++; return; }
    const bytes = Buffer.byteLength(line);
    if (w.bytes + bytes > TRACE_LIMIT) { w.dropped++; return; }
    w.queue.push({line, bytes}); w.bytes += bytes;
    if (w.busy) return;
    w.busy = true;
    function drain() {
        if (!w.queue.length) { w.busy = false; return; }
        const batch = w.queue.slice(0, 128);
        const dropped = w.dropped;
        const notice = dropped ? JSON.stringify({time:new Date().toISOString(), event:'diagnostics-dropped', count:dropped}) + '\n' : '';
        const data = notice + batch.map(x => x.line).join('');
        let attempts = 0;
        function write() {
            fs.appendFile(file, data, 'utf8', err => {
                if (err && ['EBUSY','EACCES','EPERM'].includes(err.code) && ++attempts < 5) {
                    setTimeout(write, 100 * attempts);
                    return;
                }
                for (const item of w.queue.splice(0, batch.length)) w.bytes -= item.bytes;
                if (err) {
                    w.dropped += batch.length;
                    if (!w.warned) process.emitWarning('zserial diagnostics: ' + err.message + ' (bounded retry exhausted; records dropped)');
                    w.warned = true;
                } else { w.dropped -= dropped; w.warned = false; }
                drain();
            });
        }
        write();
    }
    fs.mkdir(dir, {recursive:true}, err => {
        if (err) {
            w.dropped += w.queue.length; w.queue = []; w.bytes = 0; w.busy = false;
            if (!w.warned) process.emitWarning('zserial diagnostics directory: ' + err.message);
            w.warned = true;
            return;
        }
        drain();
    });
}

function failure(message, phase, code) {
    return Object.assign(new Error(message), { backend: 'win32-sync', phase, code });
}

class Win32SyncPort extends EventEmitter {
    constructor(options, callback) {
        super();
        this.path = options.path;
        this.isOpen = false;
        this.isHealthy = true;
        this._options = { ...options };
        this._pending = new Map();
        this._nextId = 0;
        this._queuedBytes = 0;
        this._state = 'new';
        this._closedEmitted = false;
        this._stdout = '';
        this._stderr = '';
        this._beforeOpen = [];
        this._beforeOpenBytes = 0;
        if (options.autoOpen !== false) process.nextTick(() => { if (this._state === 'new') this.open(callback); });
    }

    trace(event, details = {}) {
        if (!this._options.diagnosticDir) return;
        const now = new Date().toISOString();
        const record = {time:now, port:this.path, nodePid:process.pid, bridgePid:this._child?.pid,
            openAttemptId:this.openAttemptId, build:this._bridgeVersion, event, ...details};
        queueTrace(this._options.diagnosticDir, now.slice(0,10), record);
    }

    get pendingOperations() { return this._pending.size; }

    _markUnhealthy(err) {
        this.isHealthy = false;
        this._healthError = err;
        this.trace('unhealthy', {phase:err.phase, code:err.code, win32Code:err.win32Code, message:err.message});
    }

    open(callback) {
        if (this._state !== 'new') return this._report(failure('Port already opened or closed', 'open'), callback);
        this.openAttemptId = ++openSequence;
        this._state = 'opening';
        this._openCallback = callback;
        try {
            if (process.platform !== 'win32') throw failure('win32-sync requires Windows', 'open', 'ERR_BACKEND_UNAVAILABLE');
            const arch = { ia32: 'x86', x64: 'x64' }[process.arch];
            if (!arch) throw failure('Unsupported Windows architecture: ' + process.arch, 'open', 'ERR_BACKEND_UNAVAILABLE');
            if (!/^COM[0-9]+$/i.test(this.path)) throw failure('Expected a Windows COM port name', 'open');
            const o = this._options;
            this._wireOptions = {
                port: this.path.toUpperCase(), baud: Number(o.baudRate),
                bits: Number(o.dataBits === undefined ? 8 : o.dataBits),
                stops: Number(o.stopBits === undefined ? 1 : o.stopBits),
                parity: String(o.parity || 'none').toLowerCase()
            };
            const w = this._wireOptions;
            if (!Number.isInteger(w.baud) || w.baud <= 0 || w.baud > 0xffffffff ||
                ![5, 6, 7, 8].includes(w.bits) || ![1, 1.5, 2].includes(w.stops) ||
                !['none', 'even', 'odd', 'mark', 'space'].includes(w.parity)) throw failure('Invalid serial configuration', 'open');
            const exe = path.join(__dirname, '..', 'bin', 'windows', arch, 'zserial-sync.exe');
            fs.accessSync(exe, fs.constants.R_OK);
            const previous = activeBridges.get(this._wireOptions.port);
            if (previous) throw failure('Previous bridge still present: ' + this.path + ' pid=' + previous.pid, 'open', 'ERR_BRIDGE_STILL_PRESENT');
            const child = this._child = spawn(exe, [String(process.pid), ...(o.diagnosticDir ? ['trace'] : [])], {
                windowsHide: true, shell: false, stdio: ['pipe', 'pipe', 'pipe']
            });
            this.trace('spawn', {configuration:this._wireOptions, nodeVersion:process.version, arch:process.arch});
            activeBridges.set(this._wireOptions.port, child);
            this._startupTimer = setTimeout(() => this._abort(failure('Bridge startup/open timed out', 'open', 'ERR_BRIDGE_TIMEOUT')), 5000);
            child.stdout.setEncoding('utf8');
            child.stderr.setEncoding('utf8');
            child.stdout.on('data', chunk => this._consume(chunk));
            child.stderr.on('data', chunk => { this._stderr = (this._stderr + chunk).slice(-8192); this.trace('native', {text:chunk}); });
            child.stdin.on('error', err => this._abort(Object.assign(err, { phase: 'ipc' })));
            child.on('error', err => this._abort(Object.assign(err, { phase: 'spawn' })));
            child.on('exit', (code, signal) => this._processExit(code, signal));
            child.stdout.on('end', () => this.trace('stdout-end'));
            child.stderr.on('end', () => this.trace('stderr-end'));
            child.on('close', (code, signal) => this._onExit(code, signal));
        } catch (err) { this._abort(err); }
    }

    _consume(chunk) {
        if (this._state === 'closed' || this._state === 'failed') return;
        this._stdout += chunk;
        if (Buffer.byteLength(this._stdout) > MAX_LINE) return this._abort(failure('Bridge output exceeded limit', 'ipc'));
        let index;
        while ((index = this._stdout.indexOf('\n')) >= 0) {
            const line = this._stdout.slice(0, index);
            this._stdout = this._stdout.slice(index + 1);
            try { this._message(JSON.parse(line)); }
            catch (err) { this._abort(Object.assign(err, { phase: 'ipc' })); return; }
        }
    }

    _message(m) {
        if (m.v !== VERSION) throw failure('Incompatible bridge protocol version', 'ipc');
        if (m.type === 'hello') {
            if (this._state === 'closing') return;
            if (this._hello || this._state !== 'opening' || m.bits !== (process.arch === 'ia32' ? 32 : 64)) throw failure('Unexpected bridge handshake', 'ipc');
            this._hello = true;
            this._bridgeVersion = m.build;
            this._request('open', this._wireOptions, err => {
                clearTimeout(this._startupTimer);
                if (err) return this._abort(err);
                if (this._state !== 'opening') return;
                this._state = 'open'; this.isOpen = true;
                const cb = this._openCallback; this._openCallback = null;
                this.emit('open');
                if (cb) cb(null);
                const writes = this._beforeOpen; this._beforeOpen = []; this._beforeOpenBytes = 0;
                for (const item of writes) this.write(item.data, item.callback, item.baud);
            });
            return;
        }
        if (m.type === 'data') {
            if (this._state !== 'open') return;
            if (typeof m.data !== 'string' || !/^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/.test(m.data)) throw failure('Invalid RX encoding', 'ipc');
            const data = Buffer.from(m.data, 'base64');
            this.trace('rx', {bytes:data.length});
            if (data.length) this.emit('data', data);
            return;
        }
        if (m.type === 'fatal') {
            this._abort(this._remoteError(m)); return;
        }
        if (m.type !== 'reply' || !Number.isSafeInteger(m.id) || typeof m.ok !== 'boolean') throw failure('Invalid bridge reply', 'ipc');
        const pending = this._pending.get(m.id);
        if (!pending) throw failure('Unexpected bridge reply id', 'ipc');
        this.trace('reply', {id:m.id, op:pending.op, phase:m.phase, ok:m.ok, win32Code:m.win32Code, written:m.written});
        this._pending.delete(m.id); clearTimeout(pending.timer);
        this._queuedBytes -= pending.bytes;
        if (m.ok && pending.op === 'write' && m.written !== pending.bytes) {
            const err = failure('Bridge reported incomplete write', 'write'); err.writtenBytes = m.written;
            this._markUnhealthy(err);
            pending.callback(err); return;
        }
        const err = m.ok ? null : this._remoteError(m);
        // Configuration validation errors do not invalidate an otherwise healthy port.
        // Severe native failures must not be silently reused by keep-open flows.
        if (err && this._state === 'open' && [6,31,55,121,995,1167,1450].includes(err.win32Code)) this._markUnhealthy(err);
        pending.callback(err);
    }

    _remoteError(m) {
        return Object.assign(failure(m.message || 'Native serial operation failed', m.phase, 'ERR_NATIVE'), {
            bridgePid: this._child.pid, openAttemptId: this.openAttemptId, win32Code: m.win32Code, writtenBytes: m.written, bridgeVersion: this._bridgeVersion
        });
    }

    _request(op, args, callback, bytes = 0) {
        if (!this._child || !this._child.stdin.writable || ['closed', 'failed'].includes(this._state) || (this._state === 'closing' && op !== 'close')) {
            process.nextTick(() => callback(failure('Bridge is not available', op))); return;
        }
        if (op !== 'close' && (this._pending.size >= MAX_PENDING || this._queuedBytes + bytes > 4 * MAX_WRITE || this._child.stdin.writableLength > 6 * MAX_WRITE)) {
            process.nextTick(() => callback(failure('Bridge queue limit exceeded', op, 'ERR_BACKPRESSURE'))); return;
        }
        const id = ++this._nextId;
        this.trace('request', {id, op, bytes, baud:args.baud});
        const timer = op === 'close' ? null : setTimeout(() => this._abort(failure(op + ' operation timed out', op, 'ERR_BRIDGE_TIMEOUT')), 5000);
        this._pending.set(id, { op, callback, timer, bytes }); this._queuedBytes += bytes;
        this._child.stdin.write(JSON.stringify({ v: VERSION, id, op, ...args }) + '\n');
    }

    _report(err, callback) {
        process.nextTick(() => { if (callback) callback(err); else this.emit('error', err); });
    }

    _operation(op, args, callback, bytes) {
        if (!this.isHealthy) return this._report(this._healthError || failure('Sync port requires recovery', op, 'ERR_SYNC_UNHEALTHY'), callback);
        if (!this.isOpen) return this._report(failure('Port is not open', op), callback);
        this._request(op, args, err => { if (callback) callback(err); else if (err) this.emit('error', err); }, bytes);
    }

    write(data, callback, baud) {
        const b = Buffer.isBuffer(data) ? data : Buffer.from(data);
        if (b.length > MAX_WRITE) { this._report(failure('Write exceeds 1MiB limit', 'write'), callback); return false; }
        if (this._state === 'opening' || this._state === 'new') {
            if (this._beforeOpen.length >= MAX_PENDING || this._beforeOpenBytes + b.length > 4 * MAX_WRITE) {
                this._report(failure('Pre-open queue limit exceeded', 'write', 'ERR_BACKPRESSURE'), callback); return false;
            }
            this._beforeOpen.push({ data: Buffer.from(b), callback, baud }); this._beforeOpenBytes += b.length;
            return true;
        }
        if (baud !== undefined && (!Number.isInteger(baud) || baud < 1 || baud > 0xffffffff)) {
            this._report(failure('Invalid baud rate', 'update'), callback); return false;
        }
        this._operation('write', { baud, data: b.toString('base64') }, callback, b.length);
        return this._queuedBytes < 4 * MAX_WRITE;
    }
    update(options, callback) {
        const baud = Number(options.baudRate);
        if (!Number.isInteger(baud) || baud <= 0 || baud > 0xffffffff) return this._report(failure('Invalid baud rate', 'update'), callback);
        this._operation('update', { baud }, callback);
    }
    set(flags = {}, callback) {
        // Match serialport's defaults and Windows CTS/DSR event-mask behavior.
        this._operation('set', { rts: flags.rts === undefined ? true : !!flags.rts,
            dtr: flags.dtr === undefined ? true : !!flags.dtr, brk: !!flags.brk,
            cts: !!flags.cts, dsr: !!flags.dsr }, callback);
    }
    flush(callback) { this._operation('flush', {}, callback); }
    get bridgePresent() {
        return !!this._child && activeBridges.get(this._wireOptions.port) === this._child;
    }

    // Only the original ChildProcess handle supplies exit evidence. Never use
    // PID existence alone: PIDs can be reused and kill submission is not exit.
    recheckExit() {
        const child = this._child;
        if (!this._closedEmitted && child && !this._processExited &&
            (child.exitCode != null || child.signalCode != null)) {
            this._processExit(child.exitCode, child.signalCode);
        }
        this.trace('exit-recheck', {confirmed:!!this._processExited, released:!!this._closedEmitted});
        return !!this._processExited;
    }

    _processExit(code, signal) {
        if (this._processExited || this._closedEmitted) return;
        this._processExited = {code, signal};
        this.isOpen = false;
        this.trace('process-exit', {code, signal});
        clearTimeout(this._startupTimer); clearTimeout(this._closeTimer);
        clearTimeout(this._killTimer); clearTimeout(this._releaseTimer);
        for (const pending of this._pending.values()) clearTimeout(pending.timer);
        // Let buffered ACK/diagnostics drain; inherited or stuck pipes must not
        // hold ownership forever after Windows has confirmed process exit.
        this._drainTimer = setTimeout(() => {
            this.trace('stdio-drain-timeout');
            this._onExit(code, signal);
        }, 1000);
    }

    close(callback) {
        this.recheckExit();
        if (this._processExited && !this._closedEmitted) {
            if (!this._closeCallbacks) this._closeCallbacks = [];
            if (callback) this._closeCallbacks.push(callback);
            return;
        }
        if (this._releaseError && !this._closedEmitted) return this._report(this._releaseError, callback);
        if (this._state === 'closed') { if (callback) process.nextTick(() => callback(null)); return; }
        if (!this._closeCallbacks) this._closeCallbacks = [];
        if (callback) this._closeCallbacks.push(callback);
        if (this._state === 'closing' || this._state === 'failed') return;
        this.trace('close-start', {pending:[...this._pending].map(([id,p])=>({id,op:p.op,bytes:p.bytes})), queuedBytes:this._queuedBytes});
        // Close owns the deadline now; old operation timers must not abort it.
        for (const pending of this._pending.values()) clearTimeout(pending.timer);
        this._state = 'closing'; this.isOpen = false;
        clearTimeout(this._startupTimer);
        if (this._openCallback) { const cb = this._openCallback; this._openCallback = null; process.nextTick(() => cb(failure('Open canceled by close', 'open'))); }
        this._failBeforeOpen(failure('Port closed before write', 'write'));
        this._closeTimer = setTimeout(() => this._abort(failure('Bridge close acknowledgement timed out', 'close')), 8000);
        this._request('close', {}, err => {
            if (err) return this._abort(err);
            this._closeAcknowledged = true;
            this.trace('close-ack');
            clearTimeout(this._closeTimer);
            if (!this._processExited) this._closeTimer = setTimeout(() =>
                this._abort(failure('Bridge exit after acknowledgement timed out', 'close')), 2000);
        });
        if (!this._child) this._onExit(null, null);
    }

    _abort(err) {
        if (this._state === 'failed' || this._state === 'closed') return;
        this.trace('abort', {phase:err.phase, message:err.message});
        this._terminalError = Object.assign(err, { backend: 'win32-sync', stderr: this._stderr, bridgeVersion: this._bridgeVersion });
        const opening = this._state === 'opening';
        this._suppressClose = opening;
        this._state = 'failed'; this.isOpen = false;
        clearTimeout(this._startupTimer); clearTimeout(this._closeTimer);
        const cb = this._openCallback; this._openCallback = null;
        this._failPending(err);
        this._failBeforeOpen(err);
        if (this._child && !this._processExited) {
            // The native helper exits after reporting an open failure. For other
            // failures EOF wakes its watchdog and lets the I/O thread clean up.
            this._child.stdin.end();
            this._killTimer = setTimeout(() => {
                this.trace('kill-request');
                const submitted = this._child.kill();
                this.trace('kill-result', {submitted});
            }, 5000);
            this._releaseTimer = setTimeout(() => {
                const stuck = failure('Bridge exit unconfirmed: ' + this.path + ' pid=' + this._child.pid,
                    'close', 'ERR_BRIDGE_STILL_PRESENT');
                Object.assign(stuck, {port: this.path, bridgePid: this._child.pid, openAttemptId: this.openAttemptId, bridgeVersion:this._bridgeVersion, stderr:this._stderr});
                this.trace('exit-unconfirmed', {state:this._state, closeAcknowledged:!!this._closeAcknowledged, stderr:this._stderr});
                this._releaseError = stuck;
                for (const done of (this._closeCallbacks || []).splice(0)) done(stuck);
                if (this.listenerCount('error')) this.emit('error', stuck);
            }, 6500);
        }
        if (opening && cb) cb(err); else if (!opening || !cb) this.emit('error', err);
        // Initial open failures follow serialport: callback only, no close event.
        if (!this._child) this._onExit(null, null);
    }

    _failPending(err) {
        const pending = [...this._pending.values()]; this._pending.clear(); this._queuedBytes = 0;
        for (const item of pending) { clearTimeout(item.timer); item.callback(err); }
    }

    _failBeforeOpen(err) {
        const writes = this._beforeOpen; this._beforeOpen = []; this._beforeOpenBytes = 0;
        for (const item of writes) this._report(err, item.callback);
    }

    _onExit(code, signal) {
        if (this._closedEmitted) return;
        this._processExited = this._processExited || {code, signal};
        this.trace('exit', {code, signal});
        if (this._state === 'closing' && this._child && (!this._closeAcknowledged || code !== 0 || signal)) {
            this._terminalError = failure('Bridge exited before a clean close: ' + code + ' ' + signal, 'close');
        }
        if (!['closing', 'failed'].includes(this._state)) this._abort(failure('Bridge exited: ' + code + ' ' + signal, 'exit', 'ERR_BRIDGE_EXIT'));
        clearTimeout(this._startupTimer); clearTimeout(this._closeTimer);
        clearTimeout(this._killTimer); clearTimeout(this._releaseTimer); clearTimeout(this._drainTimer);
        if (this._child && activeBridges.get(this._wireOptions.port) === this._child) activeBridges.delete(this._wireOptions.port);
        this.isOpen = false; this._state = 'closed'; this._closedEmitted = true;
        this._releaseError = null;
        this._stdout = '';
        // Destroy local pipes only after exit confirmation, never to fake exit.
        if (this._child) for (const stream of [this._child.stdin, this._child.stdout, this._child.stderr]) {
            if (stream) stream.destroy();
        }
        this.emit('bridgeReleased');
        this._failPending(this._terminalError || failure('Port closed', 'close'));
        if (!this._suppressClose) this.emit('close');
        for (const cb of this._closeCallbacks || []) cb(this._terminalError || null);
        this._closeCallbacks = [];
    }
}

module.exports = Win32SyncPort;
