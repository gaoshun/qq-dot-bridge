import test from "node:test";
import assert from "node:assert/strict";
import {mkdtempSync,writeFileSync,rmSync} from "node:fs";
import {spawn} from "node:child_process";
import {createInterface} from "node:readline";
import {tmpdir} from "node:os";
import path from "node:path";
import {groupScheduleCommand,advanceDaily} from "../group-schedule.mjs";
import {fingerprint} from "../policy.mjs";

const start=Date.parse("2026-12-04T01:00:00Z");
test("scheduled commands interpret dates in Beijing time and reject expired or malformed requests",()=>{
 assert.deepEqual(groupScheduleCommand("定时任务 每天 09:00 天气",start),
  {kind:"create",daily:true,at:start+86_400_000,text:"天气"});
 assert.equal(groupScheduleCommand("定时任务 2026-12-04 09:00 天气",start).kind,"invalid_time");
 assert.equal(groupScheduleCommand("定时任务 2026-02-30 12:00 天气",start).kind,"help");
 assert.equal(groupScheduleCommand("定时任务 2026-12-04 09:05 天气",start).at,start+300_000);
 assert.equal(advanceDaily(start,start+2*86_400_000+60_000),start+3*86_400_000);
});
test("spoken commands accept clear times without scheduling questions or guesses",()=>{
 assert.deepEqual(groupScheduleCommand("每天早上8点推送北京天气",start),
  {kind:"create",daily:true,at:Date.parse("2026-12-05T00:00:00Z"),text:"推送北京天气"});
 assert.deepEqual(groupScheduleCommand("<@!bot> 请明天下午三点半提醒大家开会",start),
  {kind:"create",daily:false,at:Date.parse("2026-12-05T07:30:00Z"),text:"提醒大家开会"});
 assert.equal(groupScheduleCommand("每天早上提醒我看日报",start).kind,"ambiguous_time");
 assert.equal(groupScheduleCommand("明天上午12点提醒我开会",start).kind,"ambiguous_time");
 assert.equal(groupScheduleCommand("每天早上8点推送北京天气吗？",start),null);
 assert.equal(groupScheduleCommand("取消每天早上8点推送北京天气",start),null);
 assert.equal(groupScheduleCommand("群里有人说每天早上8点推送北京天气",start),null);
});

test("ordinary member in the designated group can schedule and cancel, and due receipt can push only once",{timeout:10000},async()=>{
 const d=mkdtempSync(path.join(tmpdir(),"qq-group-jobs-"));
 const configFile=path.join(d,"config.json"), wire=path.join(d,"msg.json"), clock=path.join(d,"clock");
 const group="target-group", event="qq.group_scheduled_due";
 writeFileSync(clock,String(start));
 writeFileSync(configFile,JSON.stringify({
  qq:{appId:"123456",appSecret:"fixture"},openai:{tunnelId:"tunnel_"+"1".repeat(32),apiKey:"fixture"},
  stateDir:path.join(d,"state"),publicTasks:true,groups:{researchGroup:fingerprint("group",group),allowScheduledTasks:true}
 }),{mode:0o600});
 const proc=spawn(process.execPath,["--import","./fixtures/offline-loader.mjs","bridge.mjs"],
  {env:{...process.env,QQ_DOT_CONFIG:configFile,QQ_DOT_PAIR_CODE:"a".repeat(32),QQ_TEST_EVENT_FILE:wire,QQ_TEST_CLOCK_FILE:clock},stdio:["pipe","pipe","pipe"]});
 const out=createInterface({input:proc.stdout}), err=createInterface({input:proc.stderr});
 const pending=new Map(), sends=[], events=[];
 let seq=0;
 out.on("line",l=>{const r=JSON.parse(l);pending.get(r.id)?.(r);pending.delete(r.id)});
 err.on("line",l=>{
  if(l.startsWith("OFFLINE_SEND "))sends.push(JSON.parse(l.slice(13)));
  if(l.startsWith("OFFLINE_EVENT "))events.push(JSON.parse(l.slice(14)));
 });
 const rpc=(method,params={})=>new Promise(resolve=>{const id=++seq;pending.set(id,resolve);proc.stdin.write(JSON.stringify({jsonrpc:"2.0",id,method,params})+"\n")});
 const call=(name,arguments_)=>rpc("tools/call",{name,arguments:arguments_});
 const wait=async fn=>{for(let i=0;i<180;i++){const v=fn();if(v)return v;await new Promise(r=>setTimeout(r,25))}throw Error("fixture not observed")};
 const dm={rawEventType:"C2C_MESSAGE_CREATE",kind:"c2c",senderId:"owner",content:"绑定 "+"a".repeat(32),replyTarget:{scope:"c2c",targetId:"owner",msgId:"owner!"}};
 const msg=(peer,member,id,content)=>({kind:"group",rawEventType:"GROUP_AT_MESSAGE_CREATE",groupOpenid:peer,senderId:member,content,replyTarget:{scope:"group",targetId:peer,msgId:id}});
 try{
  const params={name:event,arguments:{},delivery:{mode:"webhook",url:"https://connectors.api.openai.com/webhook/mcp-events/schedule_fixture",secret:"whsec_"+Buffer.alloc(32,1).toString("base64")}};
  assert.ok((await rpc("events/subscribe",params)).result.id);
  writeFileSync(wire,JSON.stringify(dm));await wait(()=>sends[0]);
  writeFileSync(wire,JSON.stringify(msg("other-group","visitor","other!","定时任务 2026-12-04 09:01 不应被登记")));
  await new Promise(r=>setTimeout(r,160));assert.equal(sends.length,1);
  writeFileSync(wire,JSON.stringify(msg(group,"ordinary-member","a!","今天上午九点1分推送北京天气")));
  await wait(()=>sends[1]);assert.equal(events.length,0);
  const {DatabaseSync}=await import("node:sqlite");
  const db=new DatabaseSync(path.join(d,"state","bridge.db"),{readOnly:true});
  let job;try{job=db.prepare("SELECT id,body FROM group_jobs").all()}finally{db.close()}
  assert.equal(job.length,1);assert.equal(job[0].body,"推送北京天气");
  writeFileSync(wire,JSON.stringify(msg(group,"another-member","b!","取消定时任务 "+job[0].id)));
  await wait(()=>sends[2]);
  writeFileSync(clock,String(start+60_000));
  const due=await wait(()=>events[0]);
  assert.equal(due.name,event);assert.equal(due.data.text,"推送北京天气");
  assert.equal(due.data.scheduledAt,"2026-12-04T01:01:00.000Z");
  assert.equal((await call("reply_qq_public_task",{receipt:due.receipt,phase:"final",text:"wrong lane"})).result.structuredContent.status,"unknown_or_expired_receipt");
  const args={receipt:due.receipt,text:"公开天气结果"};
  assert.equal((await call("notify_qq_group_scheduled",args)).result.structuredContent.status,"accepted_by_qq");
  assert.equal((await call("notify_qq_group_scheduled",args)).result.structuredContent.status,"duplicate_suppressed");
  assert.deepEqual(await wait(()=>sends[3]),{path:"/v2/groups/target-group/messages",hasMsgId:false});
 }finally{
  proc.stdin.end();
  await new Promise(r=>{if(proc.exitCode!==null)r();else proc.once("exit",r)});
  out.close();err.close();rmSync(d,{recursive:true,force:true});
 }
});

test("cloud scheduling reconciles provision/cancel and replays only the original group after restart",{timeout:12000},async()=>{
 const d=mkdtempSync(path.join(tmpdir(),"qq-cloud-jobs-"));
 const configFile=path.join(d,"config.json"),wire=path.join(d,"msg.json"),clock=path.join(d,"clock");
 const group="cloud-target", event="qq.group_schedule_sync";
 writeFileSync(clock,String(start));
 writeFileSync(configFile,JSON.stringify({
  qq:{appId:"123456",appSecret:"fixture"},openai:{tunnelId:"tunnel_"+"1".repeat(32),apiKey:"fixture"},
  stateDir:path.join(d,"state"), publicTasks:true,
  groups:{researchGroup:fingerprint("group",group),allowScheduledTasks:true,scheduledBackend:"dot"},
 }),{mode:0o600});
 const processes=[];
 const launch=()=>{
  const proc=spawn(process.execPath,["--import","./fixtures/offline-loader.mjs","bridge.mjs"],
   {env:{...process.env,QQ_DOT_CONFIG:configFile,QQ_DOT_PAIR_CODE:"a".repeat(32),QQ_TEST_EVENT_FILE:wire,QQ_TEST_CLOCK_FILE:clock},stdio:["pipe","pipe","pipe"]});
  processes.push(proc);
  const out=createInterface({input:proc.stdout}),err=createInterface({input:proc.stderr});
  const pending=new Map(),sends=[],events=[];
  let seq=0;
  out.on("line",l=>{const r=JSON.parse(l);pending.get(r.id)?.(r);pending.delete(r.id)});
  err.on("line",l=>{
   if(l.startsWith("OFFLINE_SEND "))sends.push(JSON.parse(l.slice(13)));
   if(l.startsWith("OFFLINE_EVENT "))events.push(JSON.parse(l.slice(14)));
  });
  const rpc=(method,params={})=>new Promise(resolve=>{const id=++seq;pending.set(id,resolve);proc.stdin.write(JSON.stringify({jsonrpc:"2.0",id,method,params})+"\n")});
  const call=async(name,args={})=>(await rpc("tools/call",{name,arguments:args})).result.structuredContent;
  return {proc,rpc,call,sends,events};
 };
 const stop=async p=>{if(p.exitCode===null){p.stdin.end();await new Promise(resolve=>p.once("exit",resolve))}};
 const wait=async fn=>{for(let i=0;i<150;i++){const v=fn();if(v)return v;await new Promise(r=>setTimeout(r,25))}throw Error("fixture not observed")};
 const msg=(peer,member,id,content)=>({kind:"group",rawEventType:"GROUP_AT_MESSAGE_CREATE",groupOpenid:peer,senderId:member,content,replyTarget:{scope:"group",targetId:peer,msgId:id}});
 try {
  let b=launch();
  const params={arguments:{},delivery:{mode:"webhook",url:"https://connectors.api.openai.com/webhook/mcp-events/cloud_fixture",secret:"whsec_"+Buffer.alloc(32,1).toString("base64")}};
  for(const name of [event,"qq.group_scheduled_due"])assert.ok((await b.rpc("events/subscribe",{...params,name})).result.id);
  writeFileSync(wire,JSON.stringify({rawEventType:"C2C_MESSAGE_CREATE",kind:"c2c",senderId:"owner",
   content:"绑定 "+"a".repeat(32),replyTarget:{scope:"c2c",targetId:"owner",msgId:"owner!"}}));
  await wait(()=>b.sends[0]);
  writeFileSync(wire,JSON.stringify(msg("other-group","guest","n!","今天上午九点10分推送北京天气")));
  await new Promise(r=>setTimeout(r,180));
  assert.equal((await b.call("qq_group_cloud_jobs")).jobs.length,0);
  writeFileSync(wire,JSON.stringify(msg(group,"member","w!","今天上午九点10分推送北京天气")));
  const signal=await wait(()=>b.events[0]);
  assert.equal(signal.name,event);
  assert.equal(signal.data.text,"sync");
  const [job]=(await b.call("qq_group_cloud_jobs")).jobs;
  assert.equal(job.text,"推送北京天气");
  assert.equal(job.scheduledAt,"2026-12-04T01:10:00.000Z");
  const {id,token,scheduledAt}=job;
  const result={id,token,scheduledAt,text:"公开天气结果"};
  assert.equal((await b.call("qq_group_cloud_deliver",result)).status,"job_cancelled_or_unknown");
  const state={id,token,action:"created",automationId:"b".repeat(32)};
  assert.equal((await b.call("qq_group_cloud_commit",state)).status,"committed");
  assert.equal((await b.call("qq_group_cloud_commit",state)).status,"already_committed");
  assert.equal((await b.call("qq_group_cloud_deliver",result)).status,"invalid_or_expired_occurrence");
  const due=Date.parse(scheduledAt);
  writeFileSync(clock,String(due+10*60_000));
  const [missing]=(await b.call("qq_group_cloud_jobs")).recovery;
  assert.deepEqual(missing,{id,token,scheduledAt,text:"推送北京天气"});
  const sendsBeforeStaging=b.sends.length;
  writeFileSync(clock,String(due-30_000));
  assert.equal((await b.call("qq_group_cloud_deliver",result)).status,"queued_for_delivery");
  assert.equal((await b.call("qq_group_cloud_deliver",{...result,text:"不应替换原结果"})).status,"queued_for_delivery");
  assert.equal(b.sends.length,sendsBeforeStaging);
  await stop(b.proc);
  rmSync(wire,{force:true});
  writeFileSync(clock,String(start+30*60_000));
  b=launch();
  assert.equal((await b.call("qq_group_cloud_jobs")).jobs.length,0);
  assert.equal((await b.call("qq_group_cloud_deliver",{...result,token:"c".repeat(48)})).status,"job_cancelled_or_unknown");
  await wait(()=>b.events[0]); // subscribed, gateway ready, and no second due event from Mac
  assert.equal(b.events[0].name,event);
  assert.deepEqual(await wait(()=>b.sends[0]),{path:"/v2/groups/cloud-target/messages",hasMsgId:false});
  assert.equal((await b.call("qq_group_cloud_deliver",result)).status,"duplicate_suppressed");
  assert.deepEqual((await b.call("qq_group_cloud_jobs")).recovery,[]);
  writeFileSync(wire,JSON.stringify(msg(group,"other-member","x!","取消定时任务 "+id)));
  await wait(()=>b.sends[1]);
  assert.equal((await b.call("qq_group_cloud_jobs")).jobs.length,0);
  writeFileSync(wire,JSON.stringify(msg(group,"member","y!","取消定时任务 "+id)));
  await wait(()=>b.sends[2]);
  const [cancel]=(await b.call("qq_group_cloud_jobs")).jobs;
  assert.equal(cancel.action,"cancel");
  assert.equal((await b.call("qq_group_cloud_deliver",result)).status,"job_cancelled_or_unknown");
  assert.equal((await b.call("qq_group_cloud_commit",{...state,action:"cancelled"})).status,"committed");
  assert.equal((await b.call("qq_group_cloud_jobs")).jobs.length,0);
 } finally {
  for(const p of processes)await stop(p);
  rmSync(d,{recursive:true,force:true});
 }
});
