
const express=require('express'); const cors=require('cors'); const http=require('http');
const {Server,Room}=require('colyseus'); const {WebSocketTransport}=require('@colyseus/ws-transport');
const {Schema,MapSchema,defineTypes}=require('@colyseus/schema');
class Player extends Schema{constructor(){super();this.x=0;this.y=1;this.z=0;this.yaw=0;this.tool='';this.seq=0}}
defineTypes(Player,{x:'number',y:'number',z:'number',yaw:'number',tool:'string',seq:'number'});
class Loot extends Schema{constructor(){super();this.kind='wood';this.x=0;this.y=0;this.z=0;this.vx=0;this.vy=0;this.vz=0;this.rot=0;this.count=1}}
defineTypes(Loot,{kind:'string',x:'number',y:'number',z:'number',vx:'number',vy:'number',vz:'number',rot:'number',count:'number'});
class Tile extends Schema{constructor(){super();this.gx=0;this.gz=0;this.kind='wood';this.rot=0}}
defineTypes(Tile,{gx:'number',gz:'number',kind:'string',rot:'number'});
class State extends Schema{constructor(){super();this.players=new MapSchema();this.loot=new MapSchema();this.tiles=new MapSchema();this.raftX=0;this.raftZ=0;this.raftYaw=0;this.tick=0}}
defineTypes(State,{players:{map:Player},loot:{map:Loot},tiles:{map:Tile},raftX:'number',raftZ:'number',raftYaw:'number',tick:'number'});
let lootId=1;
class RifRoom extends Room{
 onCreate(){
  this.maxClients=4; this.setState(new State()); this.setPatchRate(33);
  const t=new Tile(); this.state.tiles.set('0,0',t);
  for(let i=0;i<8;i++){const l=new Loot();l.x=Math.cos(i)*4;l.z=Math.sin(i)*4;l.y=0.2;this.state.loot.set(String(lootId++),l)}
  this.onMessage('move',(c,m)=>{const p=this.state.players.get(c.sessionId);if(!p)return;
    // intent only: clamp step so client cannot teleport
    const dx=Math.max(-0.5,Math.min(0.5,+m.dx||0)),dz=Math.max(-0.5,Math.min(0.5,+m.dz||0));
    p.x+=dx;p.z+=dz;p.yaw=+m.yaw||0;p.tool=String(m.tool||'');p.seq=+m.seq||0});
  this.onMessage('throw',(c,m)=>{const p=this.state.players.get(c.sessionId);if(!p)return;
    const l=new Loot();l.kind=String(m.kind||'wood');l.x=p.x;l.y=1.4;l.z=p.z;
    const sp=Math.min(12,Math.hypot(+m.vx||0,+m.vz||0)||1),s=sp/(Math.hypot(+m.vx||0,+m.vz||0)||1);
    l.vx=(+m.vx||0)*s;l.vz=(+m.vz||0)*s;l.vy=Math.max(0,Math.min(6,+m.vy||3));
    this.state.loot.set(String(lootId++),l)});
  this.onMessage('tile',(c,m)=>{const gx=m.gx|0,gz=m.gz|0,key=gx+','+gz;
    if(m.remove){if(!(gx===0&&gz===0))this.state.tiles.delete(key);return}
    if(this.state.tiles.has(key))return;
    const near=[...this.state.tiles.values()].some(t=>Math.abs(t.gx-gx)+Math.abs(t.gz-gz)===1);
    if(!near)return; const t=new Tile();t.gx=gx;t.gz=gz;t.kind=String(m.kind||'wood');t.rot=m.rot|0;
    this.state.tiles.set(key,t)});
  this.onMessage('row',(c,m)=>{const a=+m.angle||0;this.state.raftX+=Math.sin(a)*0.6;this.state.raftZ+=Math.cos(a)*0.6});
  this.onMessage('ping',(c,m)=>c.send('pong',m));
  this.setSimulationInterval(dt=>this.update(dt/1000),33);
 }
 update(dt){this.state.tick++;
  this.state.loot.forEach(l=>{if(Math.abs(l.vx)+Math.abs(l.vy)+Math.abs(l.vz)<0.01&&l.y<=0.2)return;
   l.vy-=9.8*dt;l.x+=l.vx*dt;l.y+=l.vy*dt;l.z+=l.vz*dt;l.rot+=dt*4;
   if(l.y<0.2){l.y=0.2;l.vy*=-0.35;l.vx*=0.7;l.vz*=0.7;if(Math.abs(l.vy)<0.4)l.vy=0}});
 }
 onJoin(c){const p=new Player();p.x=this.state.raftX;p.z=this.state.raftZ;this.state.players.set(c.sessionId,p);console.log('join',c.sessionId)}
 onLeave(c){this.state.players.delete(c.sessionId)}
}
const app=express();app.use(cors());app.use(express.json());
app.get('/health',(req,res)=>res.json({ok:true,uptime:process.uptime()}));
app.use(express.static('public'));
const server=http.createServer(app);
const gameServer=new Server({transport:new WebSocketTransport({server})});
gameServer.define('rif',RifRoom);
const port=process.env.PORT||2567;
server.listen(port,()=>console.log('RIF Colyseus on',port));
