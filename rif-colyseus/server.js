
// RIF Colyseus server, stage 1: server simulates raft + players.
// Loot/tiles/pause/weather still come from the room leader client (control messages).
const express=require('express'); const cors=require('cors'); const http=require('http');
const {Server,Room,matchMaker}=require('colyseus'); const {WebSocketTransport}=require('@colyseus/ws-transport');
const num=(v,d=0)=>{v=+v;return Number.isFinite(v)?v:d};
const clamp=(v,a,b)=>Math.max(a,Math.min(b,v));

class RifRoom extends Room{
 onCreate(options){
  this.maxClients=4;
  this.code=String(options.code||'').toUpperCase();
  this.version=options.version||null;
  this.setMetadata({code:this.code});
  this.leaderId=null;
  this.players=new Map(); // id -> {id,name,state,lastInputAt,clothing}
  this.raft={x:0,y:0,z:0,yaw:0,vx:0,vz:0,vyaw:0,tx:0,tz:0,tyaw:0,init:false};
  this.tiles=null; this.loot=[]; this.paused=false;
  this.weather='clear'; this.hour=10.4; this.autoplay=true; this.clothing={};
  this.time=0; this.snapAcc=0;
  this.onMessage('ready',(c)=>this.sendWelcome(c));
  this.onMessage('input',(c,m)=>this.onInput(c,m&&m.state));
  this.onMessage('control',(c,m)=>this.onControl(c,m||{}));
  this.onMessage('event',(c,m)=>{
    if(!m)return;
    if(m.kind==='ping'){c.send('event',{kind:'pong',t:m.t,from:c.sessionId});return}
    if(m.kind==='voice'){this.broadcast('event',{kind:'voice',line:m.line,seq:m.seq,who:c.sessionId,from:c.sessionId},{except:c})}
  });
  this.setSimulationInterval(dt=>this.tick(Math.min(dt/1000,0.05)),33);
 }
 playerList(){return [...this.players.values()].map(p=>({id:p.id,name:p.name,host:p.id===this.leaderId}))}
 sendWelcome(c){
  const p=this.players.get(c.sessionId); if(!p||p.welcomed)return; p.welcomed=true;
  c.send(p.created?'created':'joined',{id:c.sessionId,code:this.code,leader:c.sessionId===this.leaderId,players:this.playerList()});
  this.broadcast('players',{players:this.playerList()});
 }
 onJoin(c,options){
  if(this.version&&options.version&&options.version!==this.version)throw new Error('version_mismatch');
  if(!this.version)this.version=options.version||null;
  const created=this.players.size===0;
  if(created)this.leaderId=c.sessionId;
  this.players.set(c.sessionId,{id:c.sessionId,name:String(options.name||'Выживший').slice(0,24),
    created,welcomed:false,state:null,lastInputAt:0,
    clothing:{item:'shirt',variant:this.players.size%4}});
  this.broadcast('player_joined',{id:c.sessionId,name:this.players.get(c.sessionId).name},{except:c});
 }
 onLeave(c){
  const wasLeader=c.sessionId===this.leaderId;
  this.players.delete(c.sessionId);
  this.broadcast('player_left',{id:c.sessionId});
  if(wasLeader&&this.players.size){
    this.leaderId=[...this.players.keys()][0];
    this.broadcast('leader',{id:this.leaderId});
    this.broadcast('players',{players:this.playerList()});
  }
 }
 onControl(c,m){
  if(c.sessionId!==this.leaderId)return;
  if(typeof m.paused==='boolean')this.paused=m.paused;
  if(['clear','cloudy','rain'].includes(m.weather))this.weather=m.weather;
  if(Number.isFinite(+m.hour))this.hour=((+m.hour)%24+24)%24;
  if(typeof m.autoplay==='boolean')this.autoplay=m.autoplay;
  if(Array.isArray(m.tiles))this.tiles=m.tiles;
  if(Array.isArray(m.loot))this.loot=m.loot;
  if(m.clothing&&typeof m.clothing==='object')this.clothing=m.clothing;
  // first control from leader seeds raft spawn; after that server owns raft
  if(!this.raft.init&&m.raft){
    this.raft.x=num(m.raft.x);this.raft.z=num(m.raft.z);this.raft.y=num(m.raft.y);
    this.raft.yaw=num(m.raft.yaw);this.raft.init=true;
  }
 }
 onInput(c,st){
  const p=this.players.get(c.sessionId); if(!p||!st||typeof st!=='object')return;
  if(this.version&&st.version&&st.version!==this.version)return;
  const now=Date.now(),dt=p.lastInputAt?clamp((now-p.lastInputAt)/1000,0.005,0.5):0.05;
  p.lastInputAt=now;
  const prev=p.state;
  let x=num(st.x),y=num(st.y),z=num(st.z);
  if(st.onRaft&&st.raftLocal&&this.raft.init){
    // authoritative carry: world pos from raft transform + local offset
    const lx=clamp(num(st.raftLocal.x),-6,6),lz=clamp(num(st.raftLocal.z),-6,6);
    const cs=Math.cos(this.raft.yaw),sn=Math.sin(this.raft.yaw);
    x=this.raft.x+lx*cs+lz*sn; z=this.raft.z-lx*sn+lz*cs;
  }else if(prev){
    // clamp horizontal speed: run ~3.65 + raft speed + slack
    const maxD=(5.2+Math.hypot(this.raft.vx,this.raft.vz))*dt+0.4;
    const dx=x-prev.x,dz=z-prev.z,d=Math.hypot(dx,dz);
    if(d>maxD){x=prev.x+dx/d*maxD;z=prev.z+dz/d*maxD}
    y=clamp(y,prev.y-6*dt-0.4,prev.y+6*dt+0.4);
  }
  p.state={...st,x,y,z};
  // leader still applies loot/hook/tile actions locally (stage 1)
  if(this.leaderId&&c.sessionId!==this.leaderId){
    const leader=this.clients.find(cl=>cl.sessionId===this.leaderId);
    if(leader)leader.send('input',{from:c.sessionId,state:p.state});
  }
 }
 tick(dt){
  this.time+=dt;
  if(!this.paused)this.stepRaft(dt);
  this.snapAcc+=dt;
  if(this.snapAcc>=0.05){this.snapAcc=0;this.sendSnapshot()}
 }
 stepRaft(dt){
  const r=this.raft,now=Date.now();let tx=0,tz=0,tyaw=0;
  for(const p of this.players.values()){
    const row=p.state&&p.state.row;
    if(!row||!row.active||now-p.lastInputAt>900)continue;
    const dx=num(row.dx),dz=num(row.dz),d=Math.hypot(dx,dz);if(d<0.01)continue;
    tx+=dx/d*2.6;tz+=dz/d*2.6;
    const want=Math.atan2(dx,dz);
    const diff=Math.atan2(Math.sin(want-r.yaw),Math.cos(want-r.yaw));
    tyaw+=diff*0.55-(num(row.side))*0.22;
  }
  const tk=1-Math.exp(-dt*2.0);
  r.tx+=(tx-r.tx)*tk;r.tz+=(tz-r.tz)*tk;r.tyaw+=(tyaw-r.tyaw)*tk;
  r.vx+=r.tx*dt;r.vz+=r.tz*dt;r.vyaw+=r.tyaw*dt;
  const drag=Math.exp(-0.5*dt);r.vx*=drag;r.vz*=drag;r.vyaw*=Math.exp(-1.4*dt);
  const sp=Math.hypot(r.vx,r.vz);
  if(sp>2.3){r.vx*=2.3/sp;r.vz*=2.3/sp}
  if(sp<0.01&&tx===0&&tz===0){r.vx=0;r.vz=0}
  r.x+=r.vx*dt;r.z+=r.vz*dt;r.yaw+=r.vyaw*dt;
  // NOTE: no terrain collision on server yet (stage 2, with world on server)
 }
 sendSnapshot(){
  const players={};
  for(const p of this.players.values()){
    if(!p.state)continue;
    players[p.id]={...p.state,clothing:this.clothing[p.id]||p.clothing};
  }
  this.broadcast('snapshot',{version:this.version,paused:this.paused,weather:this.weather,
    hour:this.hour,autoplay:this.autoplay,hostTime:this.time,
    raft:{x:this.raft.x,y:this.raft.y,z:this.raft.z,roll:0,pitch:0,yaw:this.raft.yaw,tiles:this.tiles},
    loot:this.loot,players,t:Date.now()});
 }
}
const app=express();app.use(cors({origin:true,credentials:true}));app.options('*',cors({origin:true,credentials:true}));app.use(express.json());
app.get('/health',(req,res)=>res.json({ok:true,uptime:process.uptime()}));
app.get('/rooms',async(req,res)=>{
 try{const rooms=await matchMaker.query({name:'rif'});
  res.json(rooms.map(r=>({roomId:r.roomId,metadata:r.metadata,clients:r.clients,maxClients:r.maxClients})))}
 catch(e){console.error('rooms query failed',e);res.status(500).json([])}});
const server=http.createServer(app);
const gameServer=new Server({express:app,transport:new WebSocketTransport({server})});
gameServer.define('rif',RifRoom);
const port=process.env.PORT||2567;
server.listen(port,()=>console.log('RIF Colyseus stage1 on',port));
