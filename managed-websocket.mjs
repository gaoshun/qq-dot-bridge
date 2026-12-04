// Used only on managed cloud hosts, whose native WebSocket follows the
// platform's egress proxy. The QQ SDK otherwise opens a direct socket.
import {EventEmitter} from "node:events";
const Native=globalThis.WebSocket;
export default class ManagedWebSocket extends EventEmitter {
 static OPEN=Native.OPEN; static CLOSED=Native.CLOSED;
 #ws; #timer; #retired=false;
 constructor(value,{handshakeTimeout=15000}={}){
  super();
  const url=new URL(value);
  if(url.protocol!=="wss:"||!url.hostname.endsWith(".qq.com")||url.username||url.password)throw Error("Unexpected QQ gateway URL");
  const w=this.#ws=new Native(url);w.binaryType="arraybuffer";
  this.#timer=setTimeout(()=>{if(!this.#retired&&w.readyState===Native.CONNECTING){this.emit("error",Error("QQ WebSocket handshake timed out"));this.terminate();}},handshakeTimeout);
  w.addEventListener("open",()=>{clearTimeout(this.#timer);if(!this.#retired)this.emit("open");});
  w.addEventListener("message",e=>{if(!this.#retired)this.emit("message",typeof e.data==="string"?e.data:Buffer.from(e.data));});
  w.addEventListener("error",()=>{clearTimeout(this.#timer);if(!this.#retired)this.emit("error",Error("QQ WebSocket transport error"));});
  w.addEventListener("close",e=>{clearTimeout(this.#timer);if(!this.#retired)this.emit("close",e.code,Buffer.from(e.reason));});
 }
 get readyState(){return this.#retired?Native.CLOSED:this.#ws.readyState}
 send(value){this.#ws.send(value)}
 close(code,reason){this.#ws.close(code,reason)}
 terminate(){
  this.#retired=true;clearTimeout(this.#timer);
  if(this.#ws.readyState===Native.CONNECTING||this.#ws.readyState===Native.OPEN)this.#ws.close();
 }
}
