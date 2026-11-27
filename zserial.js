
module.exports = function (RED) {
    /*jshint -W082 */
    "use strict";
    var settings = RED.settings;
    var events = require("events");
    const { inspect } = require("util");
    const { SerialPort } = require('serialport');
    var bufMaxSize = 32768;  // Max serial buffer size, for inputs...
    const serialReconnectTime = settings.serialReconnectTime || 15000;

    // Keep one listener per node/connection, with the latest request as context.
    function watchInitError(node, connection, msg, serialConfig) {
        if (!node._initErrorWatches) {
            node._initErrorWatches = new Map();
            node.on('close', function () {
                node._initErrorWatches.forEach(function (watch) {
                    watch.connection.off('initerror', watch.handler);
                });
                node._initErrorWatches.clear();
            });
        }
        var port = serialConfig.serialport;
        var watch = node._initErrorWatches.get(port);
        if (watch && watch.connection !== connection) {
            watch.connection.off('initerror', watch.handler);
            node._initErrorWatches.delete(port);
            watch = null;
        }
        if (!watch) {
            watch = { connection: connection };
            watch.handler = function (failedPort, attempt, err) {
                var errorMsg = RED.util.cloneMessage(watch.msg);
                errorMsg.status = 'ERR_INIT';
                errorMsg.port = failedPort;
                errorMsg.serialConfig = RED.util.cloneMessage(watch.serialConfig);
                errorMsg.serialError = {
                    phase: err.phase || 'open',
                    win32Code: err.win32Code, bridgePid: err.bridgePid, openAttemptId: err.openAttemptId,
                    attempt: attempt,
                    name: err.name,
                    message: err.message || String(err),
                    stack: err.stack,
                    code: err.code,
                    errno: err.errno,
                    syscall: err.syscall,
                    details: inspect(err, { showHidden: true, depth: null, colors: false,
                        maxArrayLength: null, maxStringLength: null })
                };
                const detail = err.backend === 'win32-sync'
                    ? ' [attempt=' + attempt + ', bridgePid=' + err.bridgePid + ', openAttemptId=' + err.openAttemptId + ']' : '';
                node.error('[zserial initerror] ' + failedPort + ': ' + errorMsg.serialError.message + detail, errorMsg);
            };
            node._initErrorWatches.set(port, watch);
            connection.on('initerror', watch.handler);
        }
        watch.msg = RED.util.cloneMessage(msg);
        watch.serialConfig = RED.util.cloneMessage(serialConfig);
    }

    function waitForClosing(configs, resume, fail) {
        const pending = configs.map(config => serialPool.curConnections()[config.serialport])
            .filter(connection => connection && connection.closePending)
            .map(connection => connection.closePending);
        if (!pending.length) return false;
        Promise.all(pending).then(resume, fail);
        return true;
    }

    function batchCloseError(errors) {
        if (errors.length <= 1) return errors[0];
        return Object.assign(new Error(errors.map(err => err.message).join('; ')), { errors });
    }

    function SerialCloseAllNode(n) {
        RED.nodes.createNode(this, n);
        var node = this;

        function finishClose(msg, err, done) {
            if (err) {
                const errors = err.errors || [err];
                msg.serialCloseErrors = errors.map(e => ({port:e.port, bridgePid:e.bridgePid, code:e.code, message:e.message}));
                if (!errors.every(e => e.backend === 'win32-sync' && e.code === 'ERR_BRIDGE_STILL_PRESENT')) return done(err);
                // Preserve the existing per-position recovery flow; the error details
                // travel with the message so failed ports can be excluded downstream.
                node.error(err, RED.util.cloneMessage(msg));
            }
            else delete msg.serialCloseErrors;
            node.send(msg);
            done();
        }

        function onMsg(msg, send, done) {
            if (msg.serialConfig) {
                serialPool.close(msg.serialConfig.serialport, (err) => {
                    if (err) {
                        msg.status = "Close Error";
                        if (err.backend === 'win32-sync') msg.serialCloseErrors = [{port:err.port, bridgePid:err.bridgePid, code:err.code, message:err.message}];
                    } else {
                        delete msg.serialCloseErrors;
                        msg.status = "Closed Ok"
                    }
                    node.send(msg);
                    done();
                }, node, msg.forceClose !== true);
            }
            else if (msg.serialConfigs) {
                if (!Array.isArray(msg.serialConfigs)) return done(new Error('serialConfigs must be an array'));
                if (msg.serialConfigs.length === 0) return finishClose(msg, null, done);
                let allLen = msg.serialConfigs.length;
                let total = msg.serialConfigs.length;
                const closeErrors = [];
                try {
                    for (var i = 0; i < allLen; i++) {
                        let serialConfig = msg.serialConfigs[i];
                        serialPool.close(serialConfig.serialport, function (err) {
                            if (err) closeErrors.push(err);
                            total--;
                            if (total <= 0) {
                                finishClose(msg, batchCloseError(closeErrors), done);
                            }
                        }, node, msg.forceClose !== true);
                    }
                } catch (error) {
                    node.error(error, msg);
                    done();
                }
            }
            else {
                serialPool.closeAll((err) => {
                    finishClose(msg, err, done);
                }, node, msg.forceClose !== true);
            }
        }
        this.on("input", function (msg, send, done) {
            onMsg(msg, send, done);
        })

    }
    RED.nodes.registerType("zserial closeAll", SerialCloseAllNode);
    function SerialOutNode(n) {
        RED.nodes.createNode(this, n);
        var node = this;
        function onMsg(msg, send, done) {

            if (!msg.serialConfig) {
                node.error('msg.serialConfig 没有定义,已创建更新波特率使用 msg.baudrate');
                msg.status = "NO_SERIAL_CONFIG";
                node.send(msg);
                done();
                return;
            }
            if (waitForClosing([msg.serialConfig], () => onMsg(msg, send, done), done)) return;
            let curPort = serialPool.get(msg.serialConfig);

            watchInitError(node, curPort, msg, msg.serialConfig);

            if (msg.hasOwnProperty("baudrate") && (!curPort.keepOpen || !msg.hasOwnProperty("payload") && !msg.serialConfigs)) {
                var baud = parseInt(msg.baudrate);
                if (isNaN(baud)) {
                    node.error(RED._("serial.errors.badbaudrate"), msg);
                } else {
                    curPort.update({ baudRate: baud }, function (err, res) {
                        if (err) {
                            node.error(err);
                        }
                    });
                }
            }
            if (!msg.hasOwnProperty("payload")) {
                node.warn(RED._("serial.errors.nopayload"));
                done();
                return;
            } // do nothing unless we have a payload

            setCallback(msg);

            // 是否队列发送
            if (msg.hasOwnProperty("queueSend") && msg.queueSend === true) {
                curPort.enqueue(msg, node, function (err, res) {
                    if (err) {
                        node.error(err);
                    }
                    done();
                });
            } else {
                var payload = curPort.encodePayload(msg.payload);
                curPort.write(payload, function (err, res) {
                    if (err) {
                        node.error(err);
                        msg.status = "ERR_WRITE";
                    } else {
                        msg.status = "OK";
                    }
                    done();
                }, msg);
            }
        }

        function setCallback(msg) {
            let curPort = serialPool.get(msg.serialConfig);
            // 确保只绑定一次事件
            if (curPort._isBindOnOutEventInit) {
                return;
            }
            curPort._isBindOnOutEventInit = true;

            curPort.on('ready', function () {
                node.status({ fill: "green", shape: "dot", text: "node-red:common.status.connected" });
            });
            curPort.on('closed', function () {
                node.status({ fill: "red", shape: "ring", text: "node-red:common.status.not-connected" });
            });
            curPort.on('stopped', function () {
                node.status({ fill: "grey", shape: "ring", text: "serial.status.stopped" });
            });
        }


        this.on("input", function (msg, send, done) {
            onMsg(msg, send, done);
        })


    }
    RED.nodes.registerType("zserial out", SerialOutNode);

    function SerialInNode(n) {
        RED.nodes.createNode(this, n);
        var node = this;
        function onMsg(msg, send, done) {
            setCallback(msg, send, done);
            done();
        }

        this.on("input", function (msg, send, done) {
            onMsg(msg, send, done);
        })

        function getConnection() {
            let conns = serialPool.curConnections();
            let connKeys = Object.keys(conns) || [];
            return { conns, connKeys }
        }

        function setCallback(msg, send, done) {
            let { conns, connKeys } = getConnection();
            // node.warn(connKeys);
            node.status({ fill: "green", shape: "dot", text: "当前连接数：" + connKeys.length });

            connKeys.forEach(function (key) {
                let curPort = conns[key];
                if (!curPort) {
                    return;
                }
                // 确保只绑定一次事件
                if (curPort._isBindOnInEventInit) {
                    // if (done) done();
                    return;
                }
                curPort._isBindOnInEventInit = true;
                curPort.on('data', function (msgout) {
                    node.send(msgout);
                });
                curPort.on('ready', function () {
                    let { conns, connKeys } = getConnection();
                    //node.status({ fill: "green", shape: "dot", text: "node-red:common.status.connected" });
                    node.status({ fill: "green", shape: "dot", text: "当前连接数：" + connKeys.length });

                });
                curPort.on('closed', function () {
                    let { conns, connKeys } = getConnection();
                    //node.status({ fill: "red", shape: "ring", text: "node-red:common.status.not-connected" });
                    node.status({ fill: "green", shape: "dot", text: "当前连接数：" + connKeys.length });

                });
                curPort.on('stopped', function () {
                    let { conns, connKeys } = getConnection();
                    //node.status({ fill: "grey", shape: "ring", text: "serial.status.stopped" });
                    node.status({ fill: "green", shape: "dot", text: "当前连接数：" + connKeys.length });

                });
            });
        }
        let connNumChange = function () {
            // node.warn('connNumChange');
            setCallback();
        };
        try {
            serialPool.on('connNumChange', connNumChange);
        } catch (error) {
            node.error("绑定事件监听器时出错: " + error.toString());
        }

        this.on("close", function (done) {
            try {
                serialPool.off('connNumChange', connNumChange);
                serialPool.closeAll(done, node);
            } catch (error) {
                // node.warn("移除事件监听器时出错: " + error.toString());
                done();
            }
        });


    }
    RED.nodes.registerType("zserial in", SerialInNode);


    // request data and waits for reply
    function SerialRequestNode(n) {
        RED.nodes.createNode(this, n);
        var node = this;
        function onMsg(msg, send, done) {

            if (!msg.serialConfig) {
                node.error('msg.serialConfig 没有定义,已创建更新波特率使用 msg.baudrate');
                done();
                return;
            }
            if (waitForClosing([msg.serialConfig], () => onMsg(msg, send, done), done)) return;
            let curPort = serialPool.get(msg.serialConfig);

            watchInitError(node, curPort, msg, msg.serialConfig);

            if (msg.hasOwnProperty("baudrate") && (!curPort.keepOpen || !msg.hasOwnProperty("payload") && !msg.serialConfigs)) {
                var baud = parseInt(msg.baudrate);
                if (isNaN(baud)) {
                    node.error(RED._("serial.errors.badbaudrate"), msg);
                } else {
                    curPort.update({ baudRate: baud }, function (err, res) {
                        if (err) {
                            var errmsg = err.toString().replace("Serialport", "Serialport " + curPort.serial.path);
                            node.error(errmsg, msg);
                        }
                    });
                }
            }
            if (!msg.hasOwnProperty("payload")) {
                done();
                return;
            } // do nothing unless we have a payload
            if (msg.hasOwnProperty("count") && (typeof msg.count === "number") && (msg.serialConfig.out === "count")) {
                msg.serialConfig.newline = msg.count;
            }
            if (msg.hasOwnProperty("flush") && msg.flush === true) { curPort.serial.flush(); }
            let statusText = `waiting：${curPort.serial.path}`
            node.status({ fill: "yellow", shape: "dot", text: statusText });

            setCallback(msg, done);

            curPort.enqueue(msg, node, function (err, res) {
                if (err) {
                    node.error(err)
                }
            });
        }
        function setCallback(msg, done) {
            let curPort = serialPool.get(msg.serialConfig);
            // 确保只绑定一次事件
            if (curPort._isBindEventInit) {
                return;
            }
            // node.warn("setCallback called for " + curPort.serial.path);
            curPort._isBindEventInit = true;

            curPort.on('data', function (msgout, sender) {
                // node.warn("对象绑定：："+ node == sender);
                // serial request will only process incoming data pertaining to its own request (i.e. when it's at the head of the queue)
                if (sender !== node) { return; }
                node.status({ fill: "green", shape: "dot", text: "ok:::" + curPort.serial.path });
                msgout.status = "OK";
                node.send(msgout);
                if (done) done();
            });
            curPort.on('timeout', function (msgout, sender) {
                if (sender !== node) { return; }
                msgout.status = "ERR_TIMEOUT";
                msgout.port = curPort.serial.path;
                node.status({ fill: "red", shape: "ring", text: "timeout:::" + curPort.serial.path });
                node.send(msgout);
                if (done) done();
            });
            curPort.on('ready', function () {
                node.status({ fill: "green", shape: "dot", text: "connected:::" + curPort.serial.path });
            });
            curPort.on('closed', function () {
                node.status({ fill: "red", shape: "ring", text: "not-connected:::" + curPort.serial.path });
                if (done) done();
            });
            curPort.on('stopped', function () {
                node.status({ fill: "grey", shape: "ring", text: "stopped:::" + curPort.serial.path });
            });
        }

        this.on("input", function (msg, send, done) {
            onMsg(msg, send, done);
        })
        this.on("close", function (done) {
            // node.warn("close serial in node")
            try {
                serialPool.closeAll(done, node);
            } catch (error) {
                done();
            }

        });
    }
    RED.nodes.registerType("zserial request", SerialRequestNode);

    function SerialBatchRequest(n) {
        RED.nodes.createNode(this, n);
        var node = this;
        const pendingRequests = new Set();
        let closing = false;

        function onMsg(msg, send, done) {
            if (!Array.isArray(msg.serialConfigs)) {
                done(new Error("需要配置批量配置：msg.serialConfigs"));
                return;
            }

            const totalMsg = new Map();
            const successMsg = new Map();
            const errorMsg = new Map();
            const portNames = new Set(msg.serialConfigs.map(config => config?.serialport));
            const usedKeys = new Set();
            let remaining = msg.serialConfigs.length;

            function sendAll() {
                node.send([null, null, {...msg, payload: {
                    totalMsg: Object.fromEntries(totalMsg),
                    successMsg: Object.fromEntries(successMsg),
                    errorMsg: Object.fromEntries(errorMsg)
                }}]);
                done();
            }

            if (!remaining) {
                sendAll();
                return;
            }

            for (const [index, config] of msg.serialConfigs.entries()) {
                const port = config?.serialport;
                const validPort = typeof port === 'string' && port.trim() !== '';
                let key = port;
                if (!validPort || usedKeys.has(port)) {
                    key = `#${index}`;
                    while (portNames.has(key)) key = '#' + key;
                }
                usedKeys.add(key);

                const request = {...config, _msgid: msg._msgid + '_' + index};
                sendRequest(msg, request, validPort, (result, failed) => {
                    if (failed && result.payload) {
                        result.sendPayload = result.payload;
                        result.payload = '';
                    }
                    totalMsg.set(key, result);
                    (failed ? errorMsg : successMsg).set(key, result);
                    const output = {...msg, payload: result};
                    node.send(failed ? [null, output, null] : [output, null, null]);
                    if (--remaining === 0) sendAll();
                });
            }
        }

        function sendRequest(msg, request, validPort, complete) {
            const port = request.serialport;
            const sender = {};
            let connection;
            let openTimer;
            let lastInitError;
            let settled = false;

            function cleanup() {
                settled = true;
                pendingRequests.delete(cleanup);
                clearTimeout(openTimer);
                if (!connection) return;
                connection.off('ready', enqueue);
                connection.off('initerror', onInitError);
                connection.off('closing', onClose);
                connection.off('data', onData);
                connection.off('timeout', onTimeout);
            }

            function finish(result, failed = false) {
                if (settled || closing) return;
                cleanup();
                complete(result, failed);
            }

            function fail(status, text, error) {
                const result = {...request, port, status, text};
                if (error) {
                    result.serialError = {
                        message: error.message || String(error),
                        code: error.code,
                        phase: error.phase,
                        win32Code: error.win32Code,
                        bridgePid: error.bridgePid,
                        openAttemptId: error.openAttemptId
                    };
                    if (error.bridgePid !== undefined) result.bridgePid = error.bridgePid;
                }
                finish(result, true);
            }

            function onClose() {
                fail('ERR_CLOSE', '串口已关闭，当前请求未完成');
            }

            function onInitError(failedPort, attempt, err) {
                lastInitError = err;
            }

            function onData(result, owner) {
                if (owner === sender) finish({...result, status: 'OK'});
            }

            function onTimeout(result, owner) {
                if (owner !== sender) return;
                node.status({fill: 'red', shape: 'ring', text: 'timeout:::' + port});
                finish({...result, port, status: 'ERR_TIMEOUT', text: '等待串口响应超时'}, true);
            }

            function enqueue() {
                if (settled || closing) return;
                clearTimeout(openTimer);
                connection.off('ready', enqueue);
                connection.off('initerror', onInitError);
                try {
                    connection.enqueue(request, sender, err => {
                        if (!err || settled || closing) return;
                        fail('ERR_WRITE', err.message || String(err), err);
                        connection.cancelRequest(sender);
                    });
                } catch (err) {
                    fail('ERR_IN_QUEUE', err.message, err);
                }
            }

            function prepare() {
                if (settled || closing) return;
                try {
                    connection = serialPool.get(request);
                } catch (err) {
                    fail('ERR_INIT', err.message, err);
                    return;
                }
                connection.on('closing', onClose);
                connection.on('data', onData);
                connection.on('timeout', onTimeout);

                try {
                    if (msg.baudrate !== undefined) {
                        const baud = parseInt(msg.baudrate);
                        if (isNaN(baud)) {
                            fail('ERR_UPDATE', RED._('serial.errors.badbaudrate'));
                            return;
                        }
                        if (connection.keepOpen) request.baudrate = msg.baudrate;
                        else connection.update({baudRate: baud}, err => {
                            if (!err || settled) return;
                            fail('ERR_UPDATE', '更新波特率失败', err);
                            connection.cancelRequest(sender);
                        });
                    }
                    if (settled) return;
                    if (typeof msg.count === 'number' && request.out === 'count') {
                        request.newline = msg.count;
                    }
                    if (msg.flush === true) connection.serial.flush();

                    if (connection.isopen) {
                        enqueue();
                        return;
                    }

                    connection.on('initerror', onInitError);
                    connection.once('ready', enqueue);
                    openTimer = setTimeout(() => {
                        const detail = lastInitError ? '，原因：' + lastInitError.message : '';
                        fail('ERR_IN_QUEUE', '等待串口就绪超时' + detail, lastInitError);
                    }, msg.openTimeout || 5000);
                } catch (err) {
                    fail('ERR_INIT', err.message, err);
                }
            }

            if (!validPort) {
                fail('ERR_INIT', '缺少有效的 serialport（串口号）');
                return;
            }
            if (!Object.prototype.hasOwnProperty.call(request, 'payload')) {
                fail('ERR_IN_QUEUE', 'No payload');
                return;
            }

            pendingRequests.add(cleanup);
            const closePending = serialPool.curConnections()[port]?.closePending;
            if (closePending) {
                closePending.then(prepare, err => fail('ERR_CLOSE', err.message, err));
            } else {
                prepare();
            }
        }

        this.on('input', onMsg);
        this.on('close', function (done) {
            closing = true;
            pendingRequests.forEach(cleanup => cleanup());
            serialPool.closeAll(done, node);
        });
    }
    RED.nodes.registerType("zserial batch", SerialBatchRequest);



    var serialPool = (function () {
        var connections = Object.create(null);
        var _zemitter = new events.EventEmitter();
        _zemitter.setMaxListeners(500); // 设置最大监听器数量为500，防止警告
        return {
            on: function (event, callback) { _zemitter.on(event, callback); },
            off: function (event, callback) { _zemitter.off(event, callback); },
            curConnections: function () { return connections; },
            get: function (serialConfig, node) {
                // make local copy of configuration -- perhaps not needed?
                var port = serialConfig.serialport,
                    baud = serialConfig.serialbaud || 57600,
                    databits = serialConfig.databits || 8,
                    parity = serialConfig.parity || 'none',
                    stopbits = serialConfig.stopbits || 1,
                    dtr = serialConfig.dtr || 'none',
                    rts = serialConfig.rts || 'none',
                    cts = serialConfig.cts || 'none',
                    dsr = serialConfig.dsr || 'none',
                    newline = "" + serialConfig.newline,
                    spliton = serialConfig.out || 'char',
                    waitfor = serialConfig.waitfor || '',
                    binoutput = serialConfig.bin || 'false',
                    addchar = serialConfig.addchar || '',
                    responsetimeout = serialConfig.responsetimeout || 10000,
                    retryNum = serialConfig.retryNum || 5;
                var id = port;
                // just return the connection object if already have one
                // key is the port (file path)
                if (connections[id]) { return connections[id]; }

                // State variables to be used by the on('data') handler
                var i = 0; // position in the buffer
                // .newline is misleading as its meaning depends on the split input policy:
                //  - "char"       : send when a character equal to .newline is received
                //  - "time"       : send after .newline milliseconds
                //  - "interbyte"  : send when no byte arrives for .newline milliseconds
                //  - "count"      : send after .newline characters
                //   - "frame"      : (NEW) parse DL/T645 & DL/T698.45 (Len & HDLC) frames; emit on complete frame
                // If "count", we already know how big the buffer will be
                var bufSize = (spliton === "count") ? Number(newline) : bufMaxSize;

                waitfor = waitfor.replace("\\n", "\n").replace("\\r", "\r")
                    .replace("\\t", "\t").replace("\\e", "\e")
                    .replace("\\f", "\f").replace("\\0", "\0"); // jshint ignore:line
                if (waitfor.substr(0, 2) == "0x") { waitfor = parseInt(waitfor, 16); }
                if (waitfor.length === 1) { waitfor = waitfor.charCodeAt(0); }
                var active = (waitfor === "") ? true : false;
                var buf = new Buffer.alloc(bufSize);

                var splitc; // split character
                // Parse the split character onto a 1-char buffer we can immediately compare against
                if (newline.substr(0, 2) == "0x") {
                    splitc = new Buffer.from([newline]);
                }
                else {
                    splitc = new Buffer.from(newline.replace("\\n", "\n").replace("\\r", "\r").replace("\\t", "\t").replace("\\e", "\e").replace("\\f", "\f").replace("\\0", "\0")); // jshint ignore:line
                }
                if (addchar === true) { addchar = splitc; }
                addchar = addchar.replace("\\n", "\n").replace("\\r", "\r").replace("\\t", "\t").replace("\\e", "\e").replace("\\f", "\f").replace("\\0", "\0"); // jshint ignore:line

                if (addchar.substr(0, 2) == "0x") { addchar = new Buffer.from([addchar]); }
                let assembleBuf = Buffer.alloc(0);
                let recoveringFrame = false;
                connections[id] = (function () {
                    var obj = {
                        _emitter: new events.EventEmitter(),
                        _isBindEventInit: false,
                        serial: null,
                        _closing: false,
                        isopen: false,
                        _retryNum: 0,
                        tout: null,
                        responseTimer: null,
                        queue: [],
                        // 防重复推进：同一次 serial 'data' 回调只允许 dequeue 一次。
                        _rxToken: 0,
                        _rxDequeuedToken: -1,
                        // 发送序号：用于标记本次 writehead 的队首请求。
                        _txSeq: 0,
                        _framePending: null,
                        on: function (a, b) { this._emitter.on(a, b); },
                        off: function (a, b) { this._emitter.off(a, b); },
                        once: function (a, b) { this._emitter.once(a, b); },
                        close: function (cb) {
                            this.serial.close(cb);
                        },
                        encodePayload: function (payload) {
                            if (!Buffer.isBuffer(payload)) {
                                if (typeof payload === "object") {
                                    payload = JSON.stringify(payload);
                                }
                                else {
                                    payload = payload.toString();
                                }
                                if (addchar !== "") { payload += addchar; }
                            }
                            else if (addchar !== "") {
                                payload = Buffer.concat([payload, Buffer.from(addchar)]);
                            }
                            return payload;
                        },
                        write: function (m, cb, request) {
                            const rate = request && (request.baudrate ?? request.serialConfig?.serialbaud ?? request.serialbaud);
                            if (this.keepOpen && rate != null) this.serial.write(m, cb, Number(rate));
                            else this.serial.write(m, cb);
                        },
                        update: function (m, cb) { this.serial.update(m, cb); },
                        resetIdleReceive: function () {
                            clearTimeout(this.responseTimer);
                            this.responseTimer = null;
                            assembleBuf = Buffer.alloc(0);
                            recoveringFrame = false;
                            this._framePending = null;
                            i = 0;
                        },
                        enqueue: function (msg, sender, cb, encb) {
                            var payload = this.encodePayload(msg.payload);
                            var qobj = {
                                sender: sender,
                                msg: msg,
                                payload: payload,
                                cb: cb,
                            }
                            this.queue.push(qobj);

                            // If we're enqueing the first message in line,
                            // we shall send it right away
                            if (encb) {
                                encb(this.queue)
                            }
                            if (this.queue.length === 1) {
                                this.writehead();
                            }

                        },
                        writehead: function () {
                            if (!this.queue.length) { return; }
                            var qobj = this.queue[0];
                            qobj._done = false;
                            qobj._txId = (++obj._txSeq);
                            var msg = qobj.msg;
                            var timeout = msg.timeout || msg.responsetimeout || responsetimeout;
                            var maxPartialWait = msg.maxPartialWait || serialConfig.maxPartialWait || (timeout * 2);
                            const sentAt = Date.now();
                            var scheduleTimeout = function (delay) {
                                obj.responseTimer = setTimeout(onResponseTimeout, delay);
                            };
                            var onResponseTimeout = function () {
                                obj.responseTimer = null;

                                // 只处理仍然挂在队首的同一个请求；正常回包已推进队列时，该 timeout 失效。
                                if (!obj.queue || !obj.queue.length) { return; }
                                if (obj.queue[0] !== qobj) { return; }
                                if (qobj._done) { return; }

                                if (spliton === "frame" && obj._framePending) {
                                    var now = Date.now();
                                    var startedAt = Math.max(sentAt, obj._framePending.since);
                                    var waited = now - startedAt;
                                    const remaining = Math.min(maxPartialWait - waited, sentAt + Number(timeout) + Number(maxPartialWait) - now);
                                    if (remaining > 0) {
                                        scheduleTimeout(Math.min(Math.max(50, timeout), remaining));
                                        return;
                                    }
                                }

                                qobj._done = true;

                                // // if we have some leftover stuff, just send it
                                // if (i !== 0) {
                                //     var m = buf.slice(0, i);
                                //     m = Buffer.from(m);
                                //     i = 0;
                                //     if (binoutput !== "bin") { m = m.toString(); }
                                //     msgout.payload = m;
                                // }
                                // Prefer flushing data depending on split mode
                                var m = null;
                                if (spliton === "frame") {
                                    if (assembleBuf.length) m = assembleBuf;
                                    assembleBuf = Buffer.alloc(0);
                                    recoveringFrame = false;
                                    obj._framePending = null;
                                } else {
                                    if (i !== 0) {
                                        m = buf.slice(0, i);
                                        i = 0;
                                    }
                                }

                                var msgout = obj.dequeue(true) || {};
                                msgout.port = id;
                                if (m) {
                                    if (spliton === "frame") {
                                        const mbuf = Buffer.from(m);
                                        msgout.partial_payload = mbuf;
                                        msgout.partial_payload_hex = mbuf.toString('hex').toUpperCase();
                                        msgout.payload = Buffer.alloc(0);
                                        msgout.payload_hex = "";
                                        msgout.reason = "FRAME_TIMEOUT_PARTIAL";
                                    } else {
                                        if (binoutput !== "bin") { m = m.toString(); }
                                        msgout.payload = m;
                                    }
                                } else {
                                    if (spliton === "frame") {
                                        msgout.payload = Buffer.alloc(0);
                                        msgout.payload_hex = "";
                                    } else {
                                        msgout.payload = (binoutput !== "bin") ? "" : Buffer.alloc(0);
                                    }
                                }
                                msgout.status = "ERR_TIMEOUT";
                                /* Notify the sender that a timeout occurred */
                                obj._emitter.emit('timeout', msgout, qobj.sender);
                            };
                            scheduleTimeout(timeout);
                            try {
                                this.write(qobj.payload, qobj.cb, qobj.msg);
                            } catch (err) {
                                if (!qobj.cb) throw err;
                                qobj.cb(err);
                            }
                        },
                        cancelRequest: function (sender) {
                            const index = this.queue.findIndex(request => request.sender === sender);
                            if (index < 0) return;
                            if (index > 0) {
                                this.queue.splice(index, 1);
                                return;
                            }
                            assembleBuf = Buffer.alloc(0);
                            recoveringFrame = false;
                            this._framePending = null;
                            i = 0;
                            this.dequeue(true);
                        },
                        dequeue: function (ignoreRxTokenGuard) {
                            // if we are trying to dequeue stuff from an
                            // empty queue, that's an unsolicited message
                            if (!this.queue.length) { return null; }

                            // 同一次 serial 'data' 回调内只允许一次出队，避免粘包/误判让队列连续推进。
                            if (!ignoreRxTokenGuard) {
                                if (typeof this._rxToken === 'number' && this._rxDequeuedToken === this._rxToken) {
                                    return null;
                                }
                                if (typeof this._rxToken === 'number') {
                                    this._rxDequeuedToken = this._rxToken;
                                }
                            }

                            var qobj = this.queue[0];
                            if (qobj && qobj._done !== true) { qobj._done = true; }

                            var msg = Object.assign({}, qobj.msg);
                            msg = Object.assign(msg, {
                                request_payload: msg.payload,
                                request_msgid: msg._msgid,
                            });
                            delete msg.payload;
                            delete msg.serialEcho;
                            if (qobj.serialEcho) msg.serialEcho = {...qobj.serialEcho};
                            if (obj.responseTimer) {
                                clearTimeout(obj.responseTimer);
                                obj.responseTimer = null;
                            }
                            this.queue.shift();
                            this.writehead();
                            return msg;
                        },
                    }
                    //newline = newline.replace("\\n","\n").replace("\\r","\r");
                    obj._emitter.setMaxListeners(500);
                    var olderr = "";
                    obj.syncBackend = serialConfig.backend === "win32-sync";
                    obj.keepOpen = obj.syncBackend && (serialConfig.syncKeepOpen ?? settings.zserialSyncKeepOpen) === true;
                    var setupSerial = function () {
                        if (obj._closing) return;
                        // Keep ownership of the failed adapter until its child really exits.
                        if (obj.syncBackend && obj.serial && obj.serial.bridgePresent) {
                            if (!obj.retryAfterExit) {
                                obj.retryAfterExit = true;
                                obj.exitWaitTimer = setTimeout(() => {
                                    const err = Object.assign(new Error('Waiting for previous bridge exit: ' + port), {
                                        backend:'win32-sync', port, code:'ERR_BRIDGE_STILL_PRESENT'
                                    });
                                    obj._emitter.emit('initerror', id, obj._retryNum, err);
                                }, 10000);
                                obj.serial.once('bridgeReleased', () => {
                                    clearTimeout(obj.exitWaitTimer);
                                    obj.retryAfterExit = false;
                                    if (!obj._closing) setupSerial();
                                });
                            }
                            return;
                        }
                        obj._retryNum++;
                        // RED.log.info(obj._retryNum)
                        if (obj._retryNum > retryNum) {
                            // serialPool.zlog("已经重试" + retryNum + "次，请检查串口是否正常！", {});
                            // obj._emitter.emit('retryerror', id, retryNum);
                            return null;
                        }
                        const PortImpl = serialConfig.backend === 'win32-sync'
                            ? require('./lib/win32-sync-port') : SerialPort;
                        obj.serial = new PortImpl({
                            path: port,
                            baudRate: baud,
                            dataBits: databits,
                            parity: parity,
                            stopBits: stopbits,
                            //parser: serialp.parsers.raw,
                            ...(obj.syncBackend && (serialConfig.syncDiagnostics ?? settings.zserialSyncDiagnostics) === true
                                ? { diagnosticDir: require('path').join(settings.userDir || process.cwd(), 'zserial-diagnostics') } : {}),
                            autoOpen: true
                        }, function (err, results) {
                            if (obj._closing) return;
                            if (err) {
                                RED.log.error("[zserial initerror] " + inspect({
                                    port: port,
                                    attempt: obj._retryNum,
                                    maxAttempts: retryNum,
                                    baudRate: baud,
                                    dataBits: databits,
                                    parity: parity,
                                    stopBits: stopbits,
                                    error: err
                                }, {
                                    showHidden: true,
                                    depth: null,
                                    colors: false,
                                    maxArrayLength: null,
                                    maxStringLength: null
                                }));
                                obj._emitter.emit('initerror', id, obj._retryNum, err);
                                if (err.toString() !== olderr) {
                                    olderr = err.toString();
                                }
                                var delay = serialReconnectTime + Math.floor(Math.random() * 1000);
                                obj.tout = setTimeout(function () {
                                    setupSerial();
                                }, delay);
                                // obj.tout = setTimeout(function () {
                                //     setupSerial();
                                // }, serialReconnectTime);
                            } else {
                                obj.isopen = true;
                            }
                            _zemitter.emit('connNumChange', Object.keys(connections).length)
                        });
                        obj.serial.on('error', function (err) {
                            if (obj._closing) return;
                            obj.isopen = false;
                            serialPool.zlog("Err2:[serialconfig:" + id + "] " + RED._("serial.errors.error", { port: port, error: err.toString() }), {});
                            obj._emitter.emit('closed', id);
                            if (obj.tout) { clearTimeout(obj.tout); }
                            // obj.tout = setTimeout(function () {
                            //     setupSerial();
                            // }, serialReconnectTime);
                            var delay = serialReconnectTime + Math.floor(Math.random() * 1000);
                            obj.tout = setTimeout(function () {
                                setupSerial();
                            }, delay);
                        });
                        obj.serial.on('close', function () {
                            obj.isopen = false;
                            assembleBuf = Buffer.alloc(0);
                            recoveringFrame = false;
                            obj._framePending = null;
                            if (!obj._closing) {
                                if (olderr !== "unexpected") {
                                    olderr = "unexpected";
                                    serialPool.zlog("Err3:[serialconfig:" + id + "] " + RED._("serial.errors.unexpected-close", { port: port }), {});
                                }
                                obj._emitter.emit('closed', id);
                                if (obj.tout) { clearTimeout(obj.tout); }
                                // obj.tout = setTimeout(function () {
                                //     setupSerial();
                                // }, serialReconnectTime);
                                var delay = serialReconnectTime + Math.floor(Math.random() * 1000);
                                obj.tout = setTimeout(function () {
                                    setupSerial();
                                }, delay);
                            }
                            else {
                                obj._emitter.emit('stopped', id);
                            }
                        });
                        obj.serial.on('open', function () {
                            olderr = "";
                            serialPool.zlog("[serialconfig:" + serialConfig.id + "] " + RED._("serial.onopen", { port: port, baud: baud, config: databits + "" + parity.charAt(0).toUpperCase() + stopbits }));
                            // Set flow control pins if necessary. Must be set all in same command.
                            var flags = {};
                            if (dtr != "none") { flags.dtr = (dtr != "low"); }
                            if (rts != "none") { flags.rts = (rts != "low"); }
                            if (cts != "none") { flags.cts = (cts != "low"); }
                            if (dsr != "none") { flags.dsr = (dsr != "low"); }
                            if (dtr != "none" || rts != "none" || cts != "none" || dsr != "none") { obj.serial.set(flags); }
                            if (obj.tout) { clearTimeout(obj.tout); obj.tout = null; }
                            //obj.serial.flush();
                            obj.isopen = true;
                            obj._emitter.emit('ready', id);
                        });


                        /***** -------------------------------- Frame parsers for DL/T645 & DL/T698.45 (FULL) -------------------------------- *****/
                        // FE 去前导（645/部分场景）
                        function stripFE(buf) {
                            let s = 0;
                            while (s < buf.length && buf[s] === 0xFE) s++;
                            return buf.slice(s);
                        }
                        // 8bit 累加和（[start,end)）
                        function sum8(buf, start, end) {
                            let sum = 0;
                            for (let i = start; i < end; i++) sum = (sum + buf[i]) & 0xFF;
                            return sum;
                        }
                        // CRC-16/X25：init 0xFFFF, poly 0x1021（反射实现：0x8408），xorout 0xFFFF，帧内低字节在前
                        function crc16x25(buf, start, end) {
                            let crc = 0xFFFF;
                            for (let i = start; i < end; i++) {
                                crc ^= buf[i];
                                for (let b = 0; b < 8; b++) {
                                    if (crc & 1) crc = (crc >>> 1) ^ 0x8408;
                                    else crc >>>= 1;
                                }
                            }
                            crc ^= 0xFFFF;
                            return crc & 0xFFFF;
                        }
                        // HDLC 透明传输反转义：0x7D 0xXX -> 0xXX ^ 0x20
                        function unescapeHDLC(src) {
                            const out = [];
                            for (let i = 0; i < src.length; i++) {
                                const b = src[i];
                                if (b === 0x7D && i + 1 < src.length) {
                                    out.push(src[i + 1] ^ 0x20);
                                    i++;
                                } else {
                                    out.push(b);
                                }
                            }
                            return Buffer.from(out);
                        }


                        const bleHeader = Buffer.from([0x7E, 0x7E, 0x7E, 0x5A]);

                        function tryParseBleGNW(buf) {
                            const proto = 'ble-gnw';
                            if (buf.length < 5) return { proto, pending: true };
                            const length = buf[4] + 3;
                            if (length < 9) return { proto, err: 'BLE_LEN_MISMATCH' };
                            if (buf.length < length) return { proto, pending: true };
                            const frame = buf.subarray(0, length);
                            if (frame[length - 2] !== 0x7E || frame[length - 1] !== 0xA5) {
                                return { proto, frame, err: 'BLE_BAD_END' };
                            }
                            if (sum8(frame, 0, length - 3) !== frame[length - 3]) {
                                return { proto, frame, err: 'BLE_CS_FAIL' };
                            }
                            return { proto, frame };
                        }

                        function tryParse645(buf) {
                            const proto = '645';
                            if (buf.length < 8) return { proto, pending: true };
                            if (buf[7] !== 0x68) return {};
                            if (buf.length < 10) return { proto, pending: true };
                            const length = 12 + buf[9];
                            if (buf.length < length) return { proto, pending: true };
                            const frame = buf.subarray(0, length);
                            if (frame[length - 1] !== 0x16) return { proto, frame, err: '645_BAD_END' };

                            const cs = frame[length - 2];
                            const full = sum8(frame, 0, length - 2);
                            if (cs === full) return { proto, frame, meta: { cs_mode: 'full', cs_calc: full } };

                            // Legacy devices in this deployment also use a checksum over C, L and DATA.
                            const legacy = sum8(frame, 8, length - 2);
                            if (cs === legacy) return { proto, frame, meta: { cs_mode: 'std', cs_calc: legacy } };
                            return { proto, frame, err: '645_CS_FAIL' };
                        }

                        function tryParse698Len(buf) {
                            const proto = '698-len';
                            if (buf.length < 5) return { proto, pending: true };
                            const rawLength = buf.readUInt16LE(1);
                            if (rawLength & 0x8000) return {};
                            const units = (rawLength & 0x4000) ? 1024 : 1;
                            const length = (rawLength & 0x3FFF) * units + 2;
                            const fcsStart = length - 3;
                            const control = buf[3];

                            // The draft carries HCS after M, while the deployed 2017 layout carries
                            // it after SA and CA. The existing decoder also accepts a two-byte CA.
                            const firstHcs = 7 + (buf[4] & 0x0F);
                            const hcsOffsets = (control & 0x04) ? [firstHcs] : [firstHcs, firstHcs + 1];
                            let headerPending = false;
                            let headerValid = false;
                            for (const offset of hcsOffsets) {
                                if (offset + 2 > fcsStart) continue;
                                if (buf.length < offset + 2) {
                                    headerPending = true;
                                } else if (crc16x25(buf, 1, offset) === buf.readUInt16LE(offset)) {
                                    headerValid = true;
                                    break;
                                }
                            }
                            if (!headerValid) return headerPending ? { proto, pending: true } : {};
                            if (buf.length < length) return { proto, pending: true, trusted: true };

                            const frame = buf.subarray(0, length);
                            if (frame[length - 1] !== 0x16) return { proto, frame, trusted: true, err: '698_LEN_BAD_END' };
                            const fcs = frame.readUInt16LE(fcsStart);
                            const standard = crc16x25(frame, 1, fcsStart);
                            const legacy = crc16x25(frame, 0, fcsStart);
                            const valid = fcs === standard || fcs === legacy;
                            return {
                                proto, frame, trusted: true,
                                err: valid ? undefined : '698_LEN_FCS_FAIL',
                                meta: { fcs_ok: valid, fcs_frame: fcs, fcs_calc_a: legacy, fcs_calc_b: standard }
                            };
                        }

                        function tryParseHDLC(buf) {
                            const proto = '698-hdlc';
                            const end = buf.indexOf(0x7E, 1);
                            if (end === -1) return buf.length <= bufMaxSize ? { proto, pending: true } : { proto, err: 'HDLC_TOO_LONG' };
                            if (end === 1) return {};
                            const frame = buf.subarray(0, end + 1);
                            const payload = unescapeHDLC(frame.subarray(1, end));
                            if (payload.length < 3) return { proto, frame, err: '698_HDLC_TOO_SHORT' };
                            const fcsStart = payload.length - 2;
                            if (crc16x25(payload, 0, fcsStart) !== payload.readUInt16LE(fcsStart)) {
                                return { proto, frame, err: '698_HDLC_CRC_FAIL' };
                            }
                            return { proto, frame };
                        }

                        function parseFrame(buf, expectedProto) {
                            if (buf[0] === 0x7E) {
                                const prefix = buf.subarray(0, bleHeader.length);
                                if (prefix.equals(bleHeader.subarray(0, prefix.length))) return tryParseBleGNW(buf);
                                return tryParseHDLC(buf);
                            }
                            if (buf[0] !== 0x68) return {};
                            const meter = tryParse645(buf);
                            const exchange = tryParse698Len(buf);
                            if (expectedProto === '645' && meter.frame && !meter.err) return meter;
                            if (exchange.err && meter.frame && !meter.err) return meter;
                            if (exchange.trusted) return exchange;
                            if (exchange.pending && (expectedProto === '698-len' || meter.err)) return exchange;
                            if (meter.frame || meter.pending) return meter;
                            return exchange;
                        }

                        function is645Reply(frame, request) {
                            const control = frame[8];
                            if (!(control & 0x80) || (control & 0x1F) !== (request[8] & 0x1F)) return false;
                            for (let i = 1; i <= 6; i++) {
                                if (request[i] !== 0xAA && frame[i] !== request[i]) return false;
                            }
                            // Normal read replies carry the request's DI. Error replies carry an error byte.
                            if (!(control & 0x40) && [0x11, 0x12].includes(control & 0x1F)) {
                                return frame[9] >= 4 && request[9] >= 4 &&
                                    frame.subarray(10, 14).equals(request.subarray(10, 14));
                            }
                            return true;
                        }

                        function findValidFrame(buf, expectedProto) {
                            for (let i = 1; i < buf.length; i++) {
                                if (buf[i] !== 0x68 && buf[i] !== 0x7E) continue;
                                const candidate = parseFrame(buf.subarray(i), expectedProto);
                                if (candidate.frame && !candidate.err) return i;
                            }
                            return 0;
                        }

                        function feedAndExtract(d, request, emitOk, emitErr) {
                            assembleBuf = Buffer.concat([assembleBuf, d]);
                            const sent = Buffer.isBuffer(request?.payload) ? stripFE(request.payload) : null;
                            const parsed = sent ? parseFrame(sent) : null;
                            const expected = parsed?.frame && !parsed.err && parsed.frame.length === sent.length ? parsed.proto : undefined;
                            const expectedProto = expected === '645' && (sent[8] & 0x80) ? undefined : expected;
                            while (assembleBuf.length) {
                                let start = 0;
                                while (start < assembleBuf.length && assembleBuf[start] !== 0x68 && assembleBuf[start] !== 0x7E) start++;
                                assembleBuf = assembleBuf.subarray(start);
                                if (!assembleBuf.length) break;
                                const result = parseFrame(assembleBuf, expectedProto);
                                const { proto, frame, err, pending, meta } = result;
                                if (pending) {
                                    // After a rejected boundary, a marker inside the bad frame
                                    // can look like a partial header and hide the following frame.
                                    const next = recoveringFrame ? findValidFrame(assembleBuf, expectedProto) : 0;
                                    if (next) {
                                        assembleBuf = assembleBuf.subarray(next);
                                        continue;
                                    }
                                    obj._framePending = {
                                        proto,
                                        since: obj._framePending?.proto === proto ? obj._framePending.since : Date.now()
                                    };
                                    return;
                                }
                                obj._framePending = null;

                                if (!frame || err) {
                                    // A corrupt length may overlap a following frame. Resume one byte later.
                                    assembleBuf = assembleBuf.subarray(1);
                                    if (err) {
                                        recoveringFrame = true;
                                        if (frame) emitErr(frame, err);
                                    }
                                    continue;
                                }
                                recoveringFrame = false;
                                assembleBuf = assembleBuf.subarray(frame.length);
                                const isEcho = sent && frame.equals(sent) &&
                                    ((proto === '645' && !(frame[8] & 0x80)) ||
                                     (proto === '698-len' && !(frame[3] & 0x80)));
                                if (isEcho) {
                                    // Bounded per-request metadata, not another response/output.
                                    // Frame bytes exclude FE wakeup bytes; repeated echoes only update
                                    // the count and last observation, never the response deadline.
                                    request.serialEcho = {
                                        count: (request.serialEcho?.count || 0) + 1,
                                        lastHex: frame.toString('hex').toUpperCase(),
                                        lastAt: new Date().toISOString(), proto
                                    };
                                    continue;
                                }
                                const related = (!expectedProto || proto === expectedProto) &&
                                    (expectedProto !== '645' || is645Reply(frame, sent));
                                emitOk(frame, { ...meta, proto }, related ? request : null);
                            }
                            obj._framePending = null;
                            recoveringFrame = false;
                        }

                        /***** -------------------------------- Frame parsers for DL/T645 & DL/T698.45 (FULL) End -------------------------------- *****/


                        obj.serial.on('data', function (d) {
                            obj._rxToken = (obj._rxToken || 0) + 1;
                            // RED.log.info("data::::" + d);
                            function emitData(data) {
                                if (active === true) {
                                    var m = Buffer.from(data);
                                    var last_sender = null;
                                    if (obj.queue.length) { last_sender = obj.queue[0].sender; }
                                    if (binoutput !== "bin") { m = m.toString(); }
                                    var msgout = obj.dequeue() || {};
                                    msgout.payload = m;
                                    msgout.port = port;
                                    obj._emitter.emit('data', msgout, last_sender);
                                }
                                active = (waitfor === "") ? true : false;
                            }

                            // —— 新增：frame 模式（645/698 全覆盖），完整帧即回，错帧带原始数据与原因 —— 
                            if (spliton === "frame") {
                                feedAndExtract(
                                    d,
                                    obj.queue[0],
                                    // 完整 OK 帧
                                    function (frameBuf, meta, request) {
                                        // frame 模式下，务必保持 Buffer 原样输出（避免 0x00 等字节在字符串链路中被截断/损坏）
                                        // 同时附带 payload_hex 便于日志/排障。
                                        var m = Buffer.from(frameBuf);
                                        const msg = request && obj.queue[0] === request ? obj.dequeue() : null;
                                        const msgout = msg || {};
                                        msgout.payload = m;
                                        msgout.payload_hex = m.toString('hex').toUpperCase();
                                        msgout.port = port;
                                        msgout.status = "OK";
                                        msgout.frame_meta = meta;
                                        if (!msg) msgout.is_unsolicited = true;
                                        obj._emitter.emit('data', msgout, msg ? request.sender : null);
                                    },
                                    // 错误帧（已有边界但校验/结束符不通过）
                                    function (badBuf, reason) {
                                        // 错误帧同样保持 Buffer 输出，并提供 HEX 字符串，便于定位截断点/前导位置
                                        var m = Buffer.from(badBuf);
                                        var msgout = {};
                                        msgout.payload = m;
                                        msgout.payload_hex = m.toString('hex').toUpperCase();
                                        msgout.port = port;
                                        msgout.status = "ERR_FRAME";
                                        msgout.reason = reason || "FRAME_INVALID";
                                        msgout.is_unsolicited = !(obj.queue && obj.queue.length);
                                        // 错误帧不绑定请求 sender，也不 dequeue；队首请求继续等完整帧或超时。
                                        obj._emitter.emit('data', msgout, null);
                                    }
                                );
                                return; // 已处理
                            }

                            // —— 其余兼容模式（time/interbyte/count/char）保持原逻辑 —— 
                            // -------- existing legacy split modes (time/interbyte/count/char) --------

                            for (var z = 0; z < d.length; z++) {
                                var c = d[z];
                                if (c === waitfor) { active = true; }
                                if (!active) { continue; }
                                // handle the trivial case first -- single char buffer
                                if ((newline === 0) || (newline === "")) {
                                    emitData(new Buffer.from([c]));
                                    continue;
                                }

                                // save incoming data into local buffer
                                buf[i] = c;
                                i += 1;

                                // do the timer thing
                                if (spliton === "time" || spliton === "interbyte") {
                                    // start the timeout at the first character in case of regular timeout
                                    // restart it at the last character of the this event in case of interbyte timeout
                                    if ((spliton === "time" && i === 1) ||
                                        (spliton === "interbyte" && z === d.length - 1)) {
                                        // if we had a response timeout set, clear it:
                                        // we'll emit at least 1 character at some point anyway
                                        if (obj.responseTimer) {
                                            clearTimeout(obj.responseTimer);
                                            obj.responseTimer = null;
                                        }
                                        obj.responseTimer = setTimeout(function () {
                                            obj.responseTimer = null;
                                            emitData(buf.slice(0, i));
                                            i = 0;
                                        }, newline);
                                    }
                                }
                                // count bytes into a buffer...
                                else if (spliton === "count") {
                                    newline = serialConfig.newline;
                                    if (i >= parseInt(newline)) {
                                        emitData(buf.slice(0, i));
                                        i = 0;
                                    }
                                }
                                // look to match char...
                                else if (spliton === "char") {
                                    if ((c === splitc[0]) || (i === bufMaxSize)) {
                                        emitData(buf.slice(0, i));
                                        i = 0;
                                    }
                                }
                            }
                        });
                        // obj.serial.on("disconnect",function() {
                        //     RED.log.error(RED._("serial.errors.disconnected",{port:port}));
                        // });
                    }
                    setupSerial();
                    return obj;
                }());
                return connections[id];
            },
            close: function (port, done, node, flowClose) {
                if (connections[port]) {
                    const connection = connections[port];
                    if (flowClose && connection.keepOpen && connection.serial.isOpen && !connection.closePending) {
                        // Retaining a handle is not permission to discard an active transaction.
                        // Refuse the reset until the previous work has completed/canceled.
                        if (connection.serial.isHealthy === false || connection.queue.length || connection.serial.pendingOperations > 0) {
                            const unhealthy = connection.serial.isHealthy === false;
                            const err = Object.assign(new Error(unhealthy ? 'Sync port requires recovery: ' + port : 'Sync port still has pending requests: ' + port), {
                                backend:'win32-sync', port, code:unhealthy ? 'ERR_SYNC_UNHEALTHY' : 'ERR_SYNC_BUSY'
                            });
                            connection.serial.trace('retain-rejected', {code:err.code});
                            done(err);
                            return;
                        }
                        connection.resetIdleReceive();
                        connection.serial.trace('retain');
                        done();
                        return;
                    }
                    if (connection.syncBackend) {
                        const closeTrace = (event, details = {}) => {
                            if (typeof connection.serial.trace === 'function') connection.serial.trace(event, {
                                nodeId: node && node.id, nodeName: node && node.name,
                                flowClose: !!flowClose, alreadyClosing: !!connection.closePending, ...details
                            });
                        };
                        closeTrace('pool-close-request');
                        // A completed failed close is retriable for exit verification;
                        // in-flight closes still share one promise.
                        if (connection.closeFailed) {
                            connection.closeFailed = false;
                            connection.closePending = null;
                        }
                        if (!connection.closePending) {
                            connection._closing = true;
                            clearTimeout(connection.tout);
                            clearTimeout(connection.exitWaitTimer);
                            clearTimeout(connection.responseTimer);
                            connection.responseTimer = null;
                            connection.queue.length = 0;
                            const adapter = connection.serial;
                            const release = () => {
                                if (connection.releaseListener) {
                                    adapter.removeListener('bridgeReleased', connection.releaseListener);
                                    connection.releaseListener = null;
                                }
                                if (connections[port] !== connection) return;
                                delete connections[port];
                                _zemitter.emit('connNumChange', Object.keys(connections).length);
                                _zemitter.emit('afterClosed', port);
                            };
                            connection.closePending = Promise.resolve().then(() => new Promise((resolve, reject) => {
                                connection.close(err => {
                                    if (err && adapter.bridgePresent) {
                                        // Keep the rejected promise visible to subsequent close/open
                                        // requests. A late native exit releases this exact connection.
                                        if (!connection.releaseListener) {
                                            connection.releaseListener = release;
                                            adapter.once('bridgeReleased', release);
                                        }
                                    } else {
                                        release();
                                    }
                                    connection.closeFailed = !!err;
                                    if (err) reject(err); else resolve();
                                });
                            }));
                            connection._emitter.emit('closing', port);
                        }
                        connection.closePending.then(() => { closeTrace('pool-close-result', {ok:true}); done(); }, err => {
                            closeTrace('pool-close-result', {ok:false, message:err.message}); done(err);
                        });
                        return;
                    }
                    clearTimeout(connection.tout);
                    connection._closing = true;
                    clearTimeout(connection.responseTimer);
                    connection.responseTimer = null;
                    connection.queue.length = 0;
                    delete connections[port];
                    connection._emitter.emit('closing', port);
                    connection._retryNum = 0;
                    connection._isBindOnOutEventInit = false;
                    connection._isBindOnInEventInit = false;
                    connection._isBindEventInit = false;
                    serialPool.zlog(node, "开始执行关闭");
                    try {
                        connection.close(function () {
                            serialPool.zlog(node, "关闭成功");
                            _zemitter.emit('afterClosed', port);
                            RED.log.info(RED._("serial.errors.closed", { port: port }), {});
                            done();
                        });
                    }
                    catch (err) {
                        done(err);
                    }
                    // RED.log.error("close:::::::::::::::::connNumChange");
                    _zemitter.emit('connNumChange', Object.keys(connections).length)
                }
                else {
                    done();
                }
            },
            closeAll(done, node, flowClose) {
                serialPool.zlog(node, "开始关闭所有串口连接");
                serialPool.zlog(node, connections);
                var keys = Object.keys(connections), total = keys.length;
                const closeErrors = [];
                serialPool.zlog(node, "需要关闭的连接数: " + total);

                // 如果没有连接需要关闭，立即完成
                if (keys.length === 0) {
                    serialPool.zlog(node, "没有串口连接需要关闭");
                    done();
                    return;
                }
                try {
                    for (var i = 0; i < keys.length; i++) {
                        serialPool.close(keys[i], function (err) {
                            if (err) closeErrors.push(err);
                            total--;
                            if (total <= 0) {
                                done(batchCloseError(closeErrors));
                                serialPool.zlog(node, "全部关闭完成");
                            }
                        }, node, flowClose);
                    }
                } catch (error) {
                    done(error);
                }

            },
            zlog(node, msg) {
                // node && node.warn(msg);
            }
        }
    }());


}
