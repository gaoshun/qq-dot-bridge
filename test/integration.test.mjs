import {test} from 'node:test';
import assert from 'node:assert/strict';
import {spawn} from 'node:child_process';
import {mkdtempSync,writeFileSync,rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import path from 'node:path';
import {createInterface} from 'node:readline';
import {fingerprint,delegateId} from '../policy.mjs';

for(const [label,publicTasks,publicTaskLimits] of [
 ['disabled',false,undefined],
 ['defaults',true,undefined],
 ['per-minute cap',true,{maxPerMinute:2,maxActiveReceipts:0}],
 ['active-receipts cap',true,{maxPerMinute:0,maxActiveReceipts:2}],
 ['no public caps',true,{maxPerMinute:0,maxActiveReceipts:0}],
 ['one research group',true,undefined]
])test('stdio bridge public tasks: '+label,{timeout:6000},async()=>{
 const d=mkdtempSync(path.join(tmpdir(),'qq-offline-')),cfg=path.join(d,'config.json'),eventFile=path.join(d,'event.json');
 const grp='only-group',member='allowed-member';
 writeFileSync(cfg,JSON.stringify({qq:{appId:'123456',appSecret:'fake-qq-key'},openai:{tunnelId:'tunnel_'+'0'.repeat(32),apiKey:'fake-openai-key'},
 groups:{rules:{[fingerprint('group',grp)]:{mode:'allowlist',members:[fingerprint('member',member,grp)]}},
   ...(label==='one research group'?{researchGroup:fingerprint('group',grp),researchDiscoveryCode:'c'.repeat(16)}:{})},
 trustedQQ:{allowlist:[delegateId('123456','trusted-peer')],discoveryCode:'b'.repeat(32)},publicTasks,publicTaskLimits,
 stateDir:path.join(d,'state')}),{mode:0o600});
 const proc=spawn(process.execPath,['--import','./fixtures/offline-loader.mjs','bridge.mjs'],
 {env:{...process.env,QQ_DOT_CONFIG:cfg,QQ_TEST_EVENT_FILE:eventFile,QQ_DOT_PAIR_CODE:'a'.repeat(32)},stdio:['pipe','pipe','pipe']});
 const out=createInterface({input:proc.stdout}),err=createInterface({input:proc.stderr});
 let seq=0,sendRecords=[],events=[],discovered=[],researchGroups=[];
 const waiting=new Map();
 out.on('line',l=>{const v=JSON.parse(l);waiting.get(v.id)?.(v)});
 err.on('line',l=>{
   if(l.startsWith('OFFLINE_EVENT '))events.push(JSON.parse(l.slice(14)));
   if(l.startsWith('OFFLINE_SEND '))sendRecords.push(JSON.parse(l.slice(13)));
   if(l.startsWith('QQ task discovery: '))discovered.push(l.slice(19));
   if(l.startsWith('QQ research group discovery: '))researchGroups.push(l.split(' ').at(-1));
 });
 const rpc=(method,params={})=>new Promise(resolve=>{const id=++seq;waiting.set(id,resolve);proc.stdin.write(JSON.stringify({jsonrpc:'2.0',id,method,params})+'\n')});
 const deadline=async(fn)=>{for(let i=0;i<80;i++){const r=fn();if(r)return r;await new Promise(a=>setTimeout(a,25))}throw Error('fixture not observed')};
 const msg=(senderId,msgId)=>({rawEventType:'GROUP_AT_MESSAGE_CREATE',kind:'group',senderId,groupOpenid:grp,content:'公开问题',replyTarget:{scope:'group',targetId:grp,msgId}});
 const privateMsg=(senderId,msgId,content)=>({rawEventType:'C2C_MESSAGE_CREATE',kind:'c2c',senderId,content,replyTarget:{scope:'c2c',targetId:senderId,msgId}});
 try{
  const publicEvent='qq.public_task_received';
  const researchEvent='qq.group_research_received';
  assert.deepEqual((await rpc('events/list')).result.events.map(x=>x.name),['qq.message_received','qq.group_message_received','qq.delegated_task_received',...(publicTasks?[publicEvent]:[]),...(label==='one research group'?[researchEvent]:[])]);
  const params={name:'qq.group_message_received',arguments:{},delivery:{mode:'webhook',url:'https://connectors.api.openai.com/webhook/mcp-events/offline_fixture',secret:'whsec_'+Buffer.alloc(32,1).toString('base64')}};
  assert.ok((await rpc('events/subscribe',params)).result.id);
  const call=(name,args)=>rpc('tools/call',{name,arguments:args});
  if(publicTasks){
   assert.ok((await rpc('events/subscribe',{...params,name:publicEvent})).result.id);
   assert.ok((await rpc('events/subscribe',{...params,name:'qq.message_received'})).result.id);
   if(label==='one research group')assert.ok((await rpc('events/subscribe',{...params,name:researchEvent})).result.id);
   writeFileSync(eventFile,JSON.stringify(privateMsg('owner-peer','p-1!!','绑定 '+'a'.repeat(32))));
   await deadline(()=>sendRecords[0]);
   const newGroup={...msg('stranger','pub-1!!'),groupOpenid:'unconfigured-group',replyTarget:{scope:'group',targetId:'unconfigured-group',msgId:'pub-1!!'}};
   writeFileSync(eventFile,JSON.stringify({...newGroup,rawEventType:'GROUP_MESSAGE_CREATE'}));
   await new Promise(a=>setTimeout(a,180));assert.equal(events.length,0);
   writeFileSync(eventFile,JSON.stringify(newGroup));
   const group=await deadline(()=>events[0]);
   assert.deepEqual([group.name,group.data.chat],[publicEvent,'group']);
   const a={receipt:group.receipt,phase:'final',text:'群任务结果'};
   assert.equal((await call('reply_qq',{...a})).result.structuredContent.status,'unknown_or_expired_receipt');
   assert.equal((await call('reply_qq_group',{receipt:a.receipt,text:a.text})).result.structuredContent.status,'unknown_or_expired_receipt');
   assert.equal((await call('reply_qq_public_task',{...a,phase:'progress'})).result.structuredContent.status,'unknown_or_expired_receipt');
   assert.equal((await call('reply_qq_public_task',a)).result.structuredContent.status,'accepted_by_qq');
   writeFileSync(eventFile,JSON.stringify(privateMsg('stranger','pub-2!!','帮我整理公开资料')));
   const dm=await deadline(()=>events[1]);
   assert.deepEqual([dm.name,dm.data.chat],[publicEvent,'private']);
   const b={receipt:dm.receipt,phase:'final',text:'私聊任务结果'};
   assert.equal((await call('reply_qq_delegate',b)).result.structuredContent.status,'unknown_or_expired_receipt');
   assert.equal((await call('reply_qq_public_task',{...b,phase:'progress'})).result.structuredContent.status,'accepted_by_qq');
   assert.equal((await call('reply_qq_public_task',b)).result.structuredContent.status,'accepted_by_qq');
   assert.equal((await call('reply_qq_public_task',b)).result.structuredContent.status,'duplicate_suppressed');
   writeFileSync(eventFile,JSON.stringify(privateMsg('owner-peer','pub-3!!','主人消息')));
   const owner=await deadline(()=>events[2]);
   assert.equal(owner.name,'qq.message_received');
   assert.equal((await call('reply_qq_public_task',{...b,receipt:owner.receipt})).result.structuredContent.status,'unknown_or_expired_receipt');
   await deadline(()=>sendRecords[3]);
   assert.deepEqual(sendRecords.slice(1),[
    {path:'/v2/groups/unconfigured-group/messages',hasMsgId:true,seq:1},
    {path:'/v2/users/stranger/messages',hasMsgId:true,seq:1},
    {path:'/v2/users/stranger/messages',hasMsgId:true,seq:2}
   ]);
   if(label==='per-minute cap'||label==='active-receipts cap'){
    writeFileSync(eventFile,JSON.stringify(privateMsg('stranger','pub-4!!','超限任务')));
    await new Promise(a=>setTimeout(a,180));
    assert.equal(events.length,3);
   }
   if(label==='no public caps'){
    for(let i=0;i<12;i++){
     writeFileSync(eventFile,JSON.stringify(privateMsg('stranger','extra-'+i+'!!','额外任务')));
     assert.equal((await deadline(()=>events[3+i])).name,publicEvent);
    }
   }
   if(label==='one research group'){
    writeFileSync(eventFile,JSON.stringify({...msg(member,'marker!!'),content:'确认研究群 '+'c'.repeat(16)}));
    assert.equal(await deadline(()=>researchGroups[0]),fingerprint('group',grp));
    assert.equal(events.length,3);
    writeFileSync(eventFile,JSON.stringify(msg('any-member','research!!')));
    const item=await deadline(()=>events[3]);
    assert.equal(item.name,researchEvent);
    const progress={receipt:item.receipt,phase:'progress',text:'在查公开资料'};
    assert.equal((await call('reply_qq_public_task',progress)).result.structuredContent.status,'accepted_by_qq');
    assert.equal((await call('reply_qq_public_task',progress)).result.structuredContent.status,'duplicate_suppressed');
    assert.equal((await call('reply_qq_public_task',{receipt:item.receipt,phase:'final',text:'公开资料结果'})).result.structuredContent.status,'accepted_by_qq');
    assert.equal((await call('reply_qq_public_task',progress)).result.structuredContent.status,'final_already_attempted');
    await deadline(()=>sendRecords[5]);
    assert.deepEqual(sendRecords.slice(4),[1,2].map(seq=>({path:'/v2/groups/only-group/messages',hasMsgId:true,seq})));
   }
   return;
  }
  assert.equal((await rpc('events/subscribe',{...params,name:publicEvent})).error.code,-32602);
  writeFileSync(eventFile,JSON.stringify(msg('unlisted','m-1!!')));
  await new Promise(a=>setTimeout(a,180));assert.equal(events.length,0);
  writeFileSync(eventFile,JSON.stringify(msg(member,'m-2!!')));
  const {receipt}=await deadline(()=>events[0]);
  assert.equal(events[0].name,'qq.group_message_received');
  assert.equal((await call('reply_qq',{receipt,phase:'final',text:'不会跨聊发送'})).result.structuredContent.status,'unknown_or_expired_receipt');
  assert.equal((await call('reply_qq_group',{receipt,text:'公开回答'})).result.structuredContent.status,'accepted_by_qq');
  assert.equal((await call('reply_qq_group',{receipt,text:'重复'})).result.structuredContent.status,'duplicate_suppressed');
  await deadline(()=>sendRecords[0]);
  assert.deepEqual(sendRecords,[{path:'/v2/groups/only-group/messages',hasMsgId:true,seq:1}]);
  assert.ok((await rpc('events/subscribe',{...params,name:'qq.delegated_task_received'})).result.id);
  assert.ok((await rpc('events/subscribe',{...params,name:'qq.message_received'})).result.id);
  writeFileSync(eventFile,JSON.stringify(privateMsg('owner-peer','p-1!!','绑定 '+'a'.repeat(32))));
  await deadline(()=>sendRecords[1]);
  writeFileSync(eventFile,JSON.stringify(privateMsg('stranger','p-2!!','申请任务权限 '+'b'.repeat(32))));
  await deadline(()=>discovered[0]);
  assert.deepEqual(discovered,[delegateId('123456','stranger')]);
  writeFileSync(eventFile,JSON.stringify(privateMsg('stranger','p-3!!','帮我整理资料')));
  await new Promise(a=>setTimeout(a,180));assert.equal(events.length,1);assert.equal(sendRecords.length,2);
  writeFileSync(eventFile,JSON.stringify(privateMsg('owner-peer','p-4!!','主人消息')));
  const own=await deadline(()=>events[1]);
  assert.equal(own.name,'qq.message_received');
  writeFileSync(eventFile,JSON.stringify(privateMsg('trusted-peer','p-5!!','整理下面的文字')));
  const delegated=await deadline(()=>events[2]);
  assert.equal(delegated.name,'qq.delegated_task_received');
  assert.deepEqual(Object.keys(delegated.data).sort(),['receipt','text']);
  const args={receipt:delegated.data.receipt,phase:'final',text:'整理结果'};
  assert.equal((await call('reply_qq',{...args})).result.structuredContent.status,'unknown_or_expired_receipt');
  assert.equal((await call('reply_qq_group',{receipt:args.receipt,text:args.text})).result.structuredContent.status,'unknown_or_expired_receipt');
  assert.equal((await call('reply_qq_delegate',{...args,receipt:own.data.receipt})).result.structuredContent.status,'unknown_or_expired_receipt');
  assert.equal((await call('reply_qq_delegate',{...args,phase:'progress'})).result.structuredContent.status,'accepted_by_qq');
  assert.equal((await call('reply_qq_delegate',args)).result.structuredContent.status,'accepted_by_qq');
  assert.equal((await call('reply_qq_delegate',args)).result.structuredContent.status,'duplicate_suppressed');
  await deadline(()=>sendRecords[3]);
  assert.deepEqual(sendRecords.slice(2),[1,2].map(seq=>({path:'/v2/users/trusted-peer/messages',hasMsgId:true,seq})));
 }finally{
  proc.stdin.end();
  await new Promise(resolve=>{if(proc.exitCode!==null)resolve();else proc.once('exit',resolve)});
  out.close();err.close();
  rmSync(d,{recursive:true,force:true});
 }
});
