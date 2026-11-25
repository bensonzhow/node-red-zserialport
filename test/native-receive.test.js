'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const {spawnSync} = require('node:child_process');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
for (const scenario of ['receive', 'shutdown']) test('native C policy: ' + scenario, t => {
    const cc = process.env.CC || 'cc';
    if (spawnSync(cc, ['--version']).status !== 0) return t.skip('C compiler required for native receive test');
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'zserial-native-'));
    try {
        const executable = path.join(dir, process.platform === 'win32' ? 'receive.exe' : 'receive');
        const build = spawnSync(cc, ['-std=c99', '-Wall', '-Wextra', '-Werror', path.join(__dirname, 'native/' + scenario + '.c'), '-o', executable], {encoding:'utf8'});
        assert.equal(build.status, 0, build.stderr);
        const run = spawnSync(executable, [], {encoding:'utf8', timeout:5000});
        assert.equal(run.status, 0, run.stderr);
    } finally { fs.rmSync(dir, {recursive:true, force:true}); }
});
