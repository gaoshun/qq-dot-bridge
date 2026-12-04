import test from 'node:test';
import assert from 'node:assert/strict';
import {cpSync,existsSync,mkdirSync,mkdtempSync,readFileSync,rmSync,statSync,symlinkSync,unlinkSync,writeFileSync} from 'node:fs';
import {spawnSync} from 'node:child_process';
import {tmpdir} from 'node:os';
import path from 'node:path';

test('launcher uses the project-local tunnel client without a PATH entry',()=>{
 const temp=mkdtempSync(path.join(tmpdir(),'qq-start-'));
 const project=path.join(temp,'project'), tools=path.join(project,'.tools'), stateDir=path.join(temp,'state');
 try{
  mkdirSync(tools,{recursive:true});
  for(const f of ['start.mjs','config.mjs'])cpSync(new URL('../'+f,import.meta.url),path.join(project,f));
  writeFileSync(path.join(project,'config.json'),JSON.stringify({
   qq:{appId:'123456',appSecret:'fixture'},
   openai:{tunnelId:'tunnel_'+'1'.repeat(32),apiKey:'fixture'},
   stateDir
  }),{mode:0o600});
  writeFileSync(path.join(tools,'tunnel-client'),`#!/bin/sh
case "$1" in
  init)
    [ -z "$QQ_DOT_PAIR_CODE" ] && [ -z "$CONTROL_PLANE_API_KEY" ] || exit 4
    printf 'client init log\\n' >&2
    while [ "$#" -gt 1 ]; do
      if [ "$1" = --profile-dir ]; then shift; printf 'fixture\\n' > "$1/qq-dot-bridge.yaml"; exit 0; fi
      shift
    done
    ;;
  run) printf 'project-local client ran\\n'; printf 'client run stderr\\n' >&2; exit 0 ;;
esac
exit 3
`,{mode:0o700});
  const launch=()=>spawnSync(process.execPath,[path.join(project,'start.mjs')],{
   cwd:temp,env:{...process.env,PATH:''},encoding:'utf8',timeout:5000
  });
  const r=launch();
  assert.equal(r.status,0,r.stderr);
  const logFile=path.join(project,'bridge.log'), log=readFileSync(logFile,'utf8');
  assert.equal(existsSync(path.join(stateDir,'bridge.log')),false);
  assert.equal(statSync(logFile).mode&0o777,0o600);
  assert.match(r.stdout,/运行日志（相对于项目根目录）：\.\/bridge\.log/);
  assert.ok(!r.stdout.includes(project));
  const match=r.stdout.match(/绑定 ([0-9a-f]{32})/);
  assert.ok(match,'pairing code shown in the terminal');
  assert.ok(!log.includes(match[1]),'pairing code not persisted');
  for(const line of ['client init log','project-local client ran','client run stderr']){
   assert.ok(log.includes(line));
   assert.ok(!(r.stdout+r.stderr).includes(line));
  }
  assert.equal(existsSync(path.join(stateDir,'launch.lock')),false);
  unlinkSync(logFile);
  const target=path.join(temp,'unrelated');
  writeFileSync(target,'unchanged',{mode:0o600});
  symlinkSync(target,logFile);
  assert.match(launch().stderr,/无法写入私有日志文件/);
  assert.equal(readFileSync(target,'utf8'),'unchanged');
  assert.equal(existsSync(path.join(stateDir,'launch.lock')),false);
 }finally{rmSync(temp,{recursive:true,force:true})}
});
