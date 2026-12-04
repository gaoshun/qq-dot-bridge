import test from "node:test";
import assert from "node:assert/strict";
import {spawn} from "node:child_process";
import {createInterface} from "node:readline";
import {mkdtempSync,writeFileSync,rmSync} from "node:fs";
import {tmpdir} from "node:os";
import path from "node:path";
import {DatabaseSync} from "node:sqlite";

test("managed callbacks retain reply scope across a restart and still expire", {timeout:14000}, async()=>{
 const d=mkdtempSync(path.join(tmpdir(),"qq-receipts-")), wire=path.join(d,"wire"), clock=path.join(d,"clock"), config=path.join(d,"config.json"), state=path.join(d,"state");
 const now=Date.now();
 writeFileSync(clock,String(now));
 writeFileSync(config,JSON.stringify({qq:{appId:"123456",appSecret:"fixture"},openai:{tunnelId:"tunnel_"+"1".repeat(32),apiKey:"fixture"},stateDir:state,managedNetwork:true}),{mode:0o600});
 const pids=[];
 function boot(){
  const p=spawn(process.execPath,["--import","./fixtures/offline-loader.mjs","bridge.mjs"],{env:{...process.env,QQ_DOT_CONFIG:config,QQ_DOT_PAIR_CODE:"a".repeat(32),QQ_TEST_EVENT_FILE:wire,QQ_TEST_CLOCK_FILE:clock},stdio:["pipe","pipe","pipe"]});
  const out=createInterface({input:p.stdout}),err=createInterface({input:p.stderr}),pending=new Map(),events=[],sends=[];
  pids.push(p);
  let n=0,callbackAck=false;
  out.on("line",l=>{const r=JSON.parse(l);pending.get(r.id)?.(r);pending.delete(r.id)});
  err.on("line",l=>{
   if(l.startsWith("OFFLINE_EVENT "))events.push(JSON.parse(l.slice(14)));
   if(l.startsWith("OFFLINE_SEND "))sends.push(JSON.parse(l.slice(13)));
   if(l==="QQ inbound accepted by ChatGPT.")callbackAck=true;
  });
  function rpc(method,params){return new Promise(resolve=>{const id=++n;pending.set(id,resolve);p.stdin.write(JSON.stringify({jsonrpc:"2.0",id,method,params})+"\n")})}
  return {p,rpc,events,sends,ack:()=>callbackAck};
 }
 const stop=p=>p.exitCode===null?new Promise(resolve=>{p.once("exit",resolve);p.stdin.end()}):undefined;
 const wait=async(fn)=>{for(let i=0;i<160;i++){const x=fn();if(x)return x;await new Promise(r=>setTimeout(r,25))}throw Error("offline fixture timed out")};
 const msg=(id,text)=>({rawEventType:"C2C_MESSAGE_CREATE",kind:"c2c",senderId:"owner",content:text,replyTarget:{scope:"c2c",targetId:"owner",msgId:id}});
 try {
  let b=boot();
  assert.ok((await b.rpc("events/subscribe",{name:"qq.message_received",arguments:{},delivery:{mode:"webhook",url:"https://connectors.api.openai.com/webhook/mcp-events/receipt_fixture",secret:"whsec_"+Buffer.alloc(32,1).toString("base64")}})).result.id);
  writeFileSync(wire,JSON.stringify(msg("bind!","绑定 "+"a".repeat(32))));
  await wait(()=>b.sends[0]);
  writeFileSync(wire,JSON.stringify(msg("ask!","internal message not to persist")));
  const event=await wait(()=>b.events[0]);
  assert.ok(await wait(b.ack));
  await stop(b.p);
  const db=new DatabaseSync(path.join(state,"bridge.db"),{readOnly:true});
  try {assert.ok(!db.prepare("SELECT data FROM bridge_reply_routes WHERE receipt=?").get(event.receipt).data.includes("internal message"))} finally {db.close()}
  b=boot();
  const reply=(receipt,text="reply")=>b.rpc("tools/call",{name:"reply_qq",arguments:{receipt,text,phase:"final"}});
  const status=r=>r.result.structuredContent.status;
  assert.equal(status(await reply("b".repeat(36))),"unknown_or_expired_receipt");
  assert.equal(status(await reply(event.receipt)),"accepted_by_qq");
  assert.equal(status(await reply(event.receipt)),"duplicate_suppressed");
  assert.deepEqual(await wait(()=>b.sends[0]),{path:"/v2/users/owner/messages",hasMsgId:true,seq:2});
  writeFileSync(clock,String(now+56*60_000));
  assert.equal(status(await reply(event.receipt)),"unknown_or_expired_receipt");
 } finally {
  for(const p of pids)await stop(p);
  rmSync(d,{recursive:true,force:true});
 }
});
