import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync,writeFileSync,symlinkSync,chmodSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { defaultConfig, readConfig, validateConfig } from '../config.mjs';
import { groupRoute, fingerprint, replyRoute } from '../policy.mjs';
const config={qq:{appId:'123456',appSecret:'placeholder-qq'},openai:{tunnelId:'tunnel_'+ '0'.repeat(32),apiKey:'placeholder-api'}};
const msg={kind:'group',rawEventType:'GROUP_AT_MESSAGE_CREATE',senderId:'member-a',groupOpenid:'group-a',replyTarget:{scope:'group',targetId:'group-a',msgId:'message!!'}};
const g=fingerprint('group','group-a'), m=fingerprint('member','member-a','group-a');
test('configuration defaults to no groups; rejects unknown keys and malformed allowlists',()=>{
 assert.deepEqual(validateConfig(config).groups.rules,{});
 assert.equal(validateConfig(config).publicTasks,false);
 assert.equal(validateConfig(config).managedNetwork,false);
 assert.equal(validateConfig({...config,managedNetwork:true}).managedNetwork,true);
 assert.throws(()=>validateConfig({...config,managedNetwork:'true'}));
 assert.throws(()=>validateConfig({...config,publicTasks:'true'}));
 assert.deepEqual(validateConfig(config).trustedQQ.allowlist,[]);
 assert.throws(()=>validateConfig({...config,trustedQQ:{allowlist:['123456789']}}));
 assert.throws(()=>validateConfig({...config,trustedQQ:{discoveryCode:'guessable'}}));
 assert.throws(()=>validateConfig({...config,unknown:1}));
 assert.throws(()=>validateConfig({...config,groups:{rules:{[g]:{mode:'allowlist',members:['bad']}}}}));
});
test('local config defaults to the project root and rejects unsafe files',()=>{
 assert.equal(defaultConfig, fileURLToPath(new URL('../config.json', import.meta.url)));
 const d=mkdtempSync(join(tmpdir(),'qq-config-'));const f=join(d,'config.json');
 writeFileSync(f,JSON.stringify(config),{mode:0o644});chmodSync(f,0o644);assert.throws(()=>readConfig(f));
 const own=join(d,'private.json');writeFileSync(own,JSON.stringify(config),{mode:0o600});
 assert.equal(readConfig(own).qq.appId,'123456');
 const link=join(d,'link.json');symlinkSync(own,link);assert.throws(()=>readConfig(link));
});
test('public task limits default independently and accept zero but reject invalid values',()=>{
 assert.deepEqual(validateConfig(config).publicTaskLimits,{maxPerMinute:12,maxActiveReceipts:30});
 assert.deepEqual(validateConfig({...config,publicTaskLimits:{maxPerMinute:0}}).publicTaskLimits,{maxPerMinute:0,maxActiveReceipts:30});
 assert.deepEqual(validateConfig({...config,publicTaskLimits:{maxActiveReceipts:0}}).publicTaskLimits,{maxPerMinute:12,maxActiveReceipts:0});
 for(const value of [-1,1.5,'1',null,Number.MAX_SAFE_INTEGER+1]){
  assert.throws(()=>validateConfig({...config,publicTaskLimits:{maxPerMinute:value}}),/publicTaskLimits/);
  assert.throws(()=>validateConfig({...config,publicTaskLimits:{maxActiveReceipts:value}}),/publicTaskLimits/);
 }
 assert.throws(()=>validateConfig({...config,publicTaskLimits:{typo:0}}),/publicTaskLimits/);
});
test('group @ only: unknown group, malformed route and non-allowlisted members fail closed',()=>{
 const allow={rules:{[g]:{mode:'allowlist',members:[m]}}};
 assert.equal(groupRoute(msg,{rules:{}}),null);
 assert.equal(groupRoute({...msg,senderId:'member-b'},allow),null);
 assert.equal(groupRoute({...msg,rawEventType:'GROUP_MESSAGE_CREATE'},allow),null);
 assert.equal(groupRoute({...msg,replyTarget:{...msg.replyTarget,targetId:'group-b'}},allow),null);
 assert.deepEqual(groupRoute(msg,allow),{scope:'group',peer:'group-a',msgId:'message!!'});
 assert.ok(groupRoute({...msg,senderId:'member-b'},{rules:{[g]:{mode:'all',members:[]}}}));
});

test('reply receipts cannot cross chat scope or outlive the reply window',()=>{
 const g={at:1000,delivered:true,route:{scope:'group',peer:'group-a',msgId:'message!!'}};
 assert.equal(replyRoute(g,'c2c','final',2000),null);
 assert.equal(replyRoute(g,'group','progress',2000),null);
 assert.equal(replyRoute({...g,delivered:false},'group','final',2000),null);
 assert.equal(replyRoute(g,'group','final',242000),null);
 assert.equal(replyRoute(g,'group','final',2000).peer,'group-a');
});
