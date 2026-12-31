
const express=require('express'); const cors=require('cors'); const http=require('http');
const {Server,Room}=require('colyseus'); const {WebSocketTransport}=require('@colyseus/ws-transport');
const {Schema,MapSchema,defineTypes}=require('@colyseus/schema');
class Player extends Schema{constructor(){super();this.x=0;this.y=1;this.z=0;this.yaw=0;this.tool='';this.seq=0}}
defineTypes(Player,{x:'number',y:'number',z:'number',yaw:'number',tool:'string',seq:'number'});
class Loot extends Schema{constructor(){super();this.kind='wood';this.x=0;this.y=0;this.z=0;this.vx=0;this.vy=0;this.vz=0;this.rot=0;this.count=1}}
defineTypes(Loot,{kind:'string',x:'number',y:'number',z:'number',vx:'number',vy:'number',vz:'number',rot:'number',count:'number'});
class Tile extends Schema{constructor(){super();this.gx=0;this.gz=0;this.kind='wood';this.rot=0}}
defineTypes(Tile,{gx:'number',gz:'number',kind:'string',rot:'number'});
class State extends Schema{constructor(){super();this.players=new MapSchema();this.loot=new MapSchema();this.tiles=new MapSchema();this.raftX=0;this.raftZ=0;this.raftYaw=0;this.tick=0;this.time=0}}
defineTypes(State,{players:{map:Player},loot:{map:Loot},tiles:{map:Tile},raftX:'number',raftZ:'number',raftYaw:'number',tick:'number',time:'float64'});

const c8={x:13,z:-4,rx:11,rz:8.5};
const clampN=(v,a,b)=>Math.min(b,Math.max(a,v));
const V8=(a,b,v)=>{let e=clampN((v-a)/(b-a),0,1);return e*e*(3-2*e)};
const fJ=(x,z)=>(Math.sin(x*1.7+z*0.6)*0.5+Math.sin(z*2.3-x*0.8)*0.35+Math.sin((x+z)*0.9)*0.45)/1.3;
function G8(x,z){let j=(x-c8.x)/c8.rx,e=(z-c8.z)/c8.rz,d=Math.hypot(j,e);
 return -1.85+Math.pow(Math.max(0,1-d*d),1.35)*4.4+1.5*Math.exp(-((x-15.5)**2+(z+6.5)**2)/16)
 +fJ(x*0.55,z*0.55)*0.55*V8(1,0.35,d)+2.5*Math.exp(-((x+19)**2+(z+15)**2)/20)}
function raftBlocked(r){if(!r||![r.x,r.z,r.yaw].every(Number.isFinite))return true;
 const tiles=Array.isArray(r.tiles)&&r.tiles.length?r.tiles:[{gx:-.5,gz:-.5}];
 const cs=Math.cos(r.yaw),sn=Math.sin(r.yaw);let sev=-99;
 for(const t of tiles){const cx=t.gx*1.47,cz=t.gz*1.47,h=1.47/2-0.08;
  for(const p of [[cx-h,cz-h],[cx+h,cz-h],[cx-h,cz+h],[cx+h,cz+h],[cx,cz-h],[cx,cz+h]])
   sev=Math.max(sev,G8(r.x+p[0]*cs+p[1]*sn,r.z-p[0]*sn+p[1]*cs));}
 return sev>-0.32}
let lootId=1;const roomRegistry=new Map();
class RifRoom extends Room{
 onCreate(options={}){
  this.maxClients=4;
  this.code=String(options.code||'').replace(/\D/g,'').slice(0,6)||String(Math.floor(100000+Math.random()*900000));
  this.hostId=null;this.names=new Map();this.lastRaft=null;this.latestInputs=new Map();this.world=null;this._loggedInput=false;this.version=null;
  this.setMetadata({code:this.code});roomRegistry.set(this.code,this);
  const playerList=()=>this.clients.map(c=>({id:c.sessionId,name:this.names.get(c.sessionId)||'Выживший',host:c.sessionId===this.hostId}));
  const sendMsg=(c,m)=>{try{c.send('msg',m)}catch(e){}};
  const broadcastMsg=(m,except)=>{for(const c of this.clients)if(c!==except)sendMsg(c,m)};
  this._playerList=playerList;this._broadcastMsg=broadcastMsg;
  const counters={};
  const relay=(client,m,channel)=>{
    if(!m||typeof m!=='object')return;
    const type=channel==='msg'?m.type:channel;
    counters[type]=(counters[type]||0)+1;
    if(type==='event'&&counters[type]<=5)console.log('event payload',JSON.stringify(m).slice(0,300));
    if(counters[type]===1||counters[type]%300===0)console.log('relay',type,'via',channel,'count',counters[type],'from',client.sessionId,'host',this.hostId);
    const sendTo=(c,payload)=>{try{c.send(channel,payload)}catch(e){}};
    if(type==='input'){
      const st=(m&&m.state&&typeof m.state==='object')?m.state:m;
      if(!this._loggedInput){this._loggedInput=true;console.log('input keys',Object.keys(m||{}),'state keys',Object.keys(st||{}),'raft',JSON.stringify((st&&st.raft)||m.raft||null))}
      const ver=(st&&st.version)||m.version;
      if(ver&&!this.version){this.version=ver;console.log('version',ver)}
      if(this.version&&st&&!st.version)st.version=this.version;
      this.latestInputs.set(client.sessionId,st);
      const p=this.state&&this.state.players.get(client.sessionId);
      if(p&&st){if(Number.isFinite(st.x))p.x=st.x;if(Number.isFinite(st.y))p.y=st.y;if(Number.isFinite(st.z))p.z=st.z;if(Number.isFinite(st.f))p.yaw=st.f;if(Number.isFinite(st.yaw))p.yaw=st.yaw}
      const raft=(st&&st.raft)||m.raft;
      if(raft&&client.sessionId===this.hostId&&Number.isFinite(raft.x)&&Number.isFinite(raft.z)){
        let r=raft;
        if(raftBlocked(r)&&this.lastRaft)r={...r,x:this.lastRaft.x,z:this.lastRaft.z,yaw:this.lastRaft.yaw};
        else this.lastRaft=r;
        this.world={...(this.world||{}),raft:r};
        if(counters[type]===1)console.log('raft from host input',JSON.stringify(r));
        if(this.state){this.state.raftX=r.x;this.state.raftZ=r.z;this.state.raftYaw=r.yaw||0}}
      for(const c of this.clients)if(c!==client)sendTo(c,{...m,from:client.sessionId});return}
    if(type==='snapshot'||type==='control'){
      if(client.sessionId===this.hostId&&(m.raft||m.loot)){
        let raft=m.raft;
        if(raft&&raftBlocked(raft)&&this.lastRaft)raft={...raft,x:this.lastRaft.x,z:this.lastRaft.z,yaw:this.lastRaft.yaw};
        else if(raft)this.lastRaft=raft;
        this.world={raft,loot:Array.isArray(m.loot)?m.loot:[],paused:m.paused,weather:m.weather,hour:m.hour,autoplay:m.autoplay,hostTime:m.hostTime};
        if(counters[type]===1)console.log('world from host raft',JSON.stringify(raft),'loot',this.world.loot.length);
      }
      return}
    if(type==='event'&&m.to){const t=this.clients.find(c=>c.sessionId===String(m.to));if(t)sendTo(t,{...m,from:client.sessionId});return}
    for(const c of this.clients)if(c!==client)sendTo(c,{...m,from:client.sessionId});
  };
  this.onMessage('ready',(client,m={})=>{
    if(m&&m.name)this.names.set(client.sessionId,String(m.name).slice(0,24));
    if(m&&m.code){const nc=String(m.code).replace(/\D/g,'').slice(0,6);if(nc&&nc!==this.code){roomRegistry.delete(this.code);this.code=nc;this.setMetadata({code:nc});roomRegistry.set(nc,this)}}
    const wantHost=!!(m&&(m.create||m.host||m.isHost));
    if(!this.hostId||wantHost&&this.clients.length===1)this.hostId=client.sessionId;
    const isHost=client.sessionId===this.hostId;
    const payload={id:client.sessionId,myId:client.sessionId,sessionId:client.sessionId,code:this.code,host:isHost,isHost,hostId:this.hostId,players:playerList()};
    client.send('ready',payload);
    client.send('welcome',payload);
    sendMsg(client,{type:isHost?'created':'joined',...payload});
    broadcastMsg({type:'player_joined',id:client.sessionId,name:this.names.get(client.sessionId)||'Выживший'},client);
    broadcastMsg({type:'players',players:playerList()});
    for(const c of this.clients){try{c.send('players',{players:playerList(),hostId:this.hostId})}catch(e){} if(c!==client)try{c.send('player_joined',{id:client.sessionId,name:this.names.get(client.sessionId)||'Выживший',players:playerList()})}catch(e){}}
    if(!isHost){const h=this.clients.find(c=>c.sessionId===this.hostId);if(h){try{h.send('snapshot_request',{from:client.sessionId})}catch(e){} sendMsg(h,{type:'snapshot_request',from:client.sessionId})}}
    console.log('ready',client.sessionId,'host',isHost,'code',this.code);
  });
  this.onMessage('msg',(client,m)=>relay(client,m,'msg'));
  for(const t of ['input','snapshot','event','voice','state','hand','hook','tileAct','control'])
    this.onMessage(t,(client,m)=>relay(client,m||{},t));
  this.onMessage('*',(client,type,m)=>relay(client,m||{},type));
 this.setState(new State()); this.setPatchRate(null); this.queues=new Map(); // патчи шлём сами после тика
  const t=new Tile(); this.state.tiles.set('0,0',t);
  for(let i=0;i<8;i++){const l=new Loot();l.x=Math.cos(i)*4;l.z=Math.sin(i)*4;l.y=0.2;this.state.loot.set(String(lootId++),l)}
  this.onMessage('move',(c,m)=>{if(!this.state.players.has(c.sessionId))return;
    let q=this.queues.get(c.sessionId);if(!q)this.queues.set(c.sessionId,q=[]);
    // intent only: clamp step so client cannot teleport
    const clamp=v=>Math.max(-0.5,Math.min(0.5,+v||0));
    q.push({dx:clamp(m.dx),dz:clamp(m.dz),yaw:+m.yaw||0,tool:String(m.tool||''),seq:+m.seq||0});
    if(q.length>10)q.shift()});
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
  this.queues.forEach((q,id)=>{const p=this.state.players.get(id);if(!p)return;
   if(!q.length){q.wait=true;return}
   if(q.wait){q.wait=false;return} // копим запас в один тик
   for(let n=q.length>3?2:1;n>0&&q.length;n--){const i=q.shift();
    p.x+=i.dx;p.z+=i.dz;p.yaw=i.yaw;p.tool=i.tool;p.seq=i.seq}});
  this.state.loot.forEach(l=>{if(Math.abs(l.vx)+Math.abs(l.vy)+Math.abs(l.vz)<0.01&&l.y<=0.2)return;
   l.vy-=9.8*dt;l.x+=l.vx*dt;l.y+=l.vy*dt;l.z+=l.vz*dt;l.rot+=dt*4;
   if(l.y<0.2){l.y=0.2;l.vy*=-0.35;l.vx*=0.7;l.vz*=0.7;if(Math.abs(l.vy)<0.4)l.vy=0}});
  this.state.time=performance.now();
  if(this.latestInputs&&this.latestInputs.size){
    const players={};this.latestInputs.forEach((st,id)=>players[id]={...st,id,name:this.names.get(id)||'Выживший',clothing:(st.clothing&&Number.isFinite(st.clothing.variant))?st.clothing:{item:'shirt',variant:id===this.hostId?0:1}});
    const hostSt=this.latestInputs.get(this.hostId)||{};
    const snap={type:'snapshot',version:this.version||hostSt.version||null,from:this.hostId,hostId:this.hostId,host:this.hostId,players,
      hostTime:(this.world&&typeof this.world.hostTime==='number')?this.world.hostTime:this.state.time/1000,
      raft:this.world?this.world.raft:undefined,loot:this.world?this.world.loot:undefined,
      paused:this.world?this.world.paused:undefined,weather:this.world?this.world.weather:undefined,
      hour:this.world?this.world.hour:undefined,autoplay:this.world?this.world.autoplay:undefined,
      t:Date.now(),tick:this.state.tick};
    this.broadcast('snapshot',snap);
  }
  this.broadcastPatch();
 }
 onDispose(){if(roomRegistry.get(this.code)===this)roomRegistry.delete(this.code)}
 onJoin(c,options={}){const ver=options&&typeof options.version==='string'?options.version:null;if(ver&&!this.version)this.version=ver;else if(this.version&&ver!==this.version)throw new Error('version_mismatch: host '+this.version+', guest '+(ver||'none'));if(options&&options.name)this.names.set(c.sessionId,String(options.name).slice(0,24));if(!this.hostId)this.hostId=c.sessionId;const p=new Player();p.x=this.state.raftX;p.z=this.state.raftZ;this.state.players.set(c.sessionId,p);console.log('join',c.sessionId)}
 onLeave(c){const wasHost=c.sessionId===this.hostId;this.state.players.delete(c.sessionId);this.queues.delete(c.sessionId);this.names.delete(c.sessionId);if(this.latestInputs)this.latestInputs.delete(c.sessionId);if(wasHost){this._broadcastMsg({type:'room_closed'});this.disconnect()}else{this._broadcastMsg({type:'player_left',id:c.sessionId});this._broadcastMsg({type:'players',players:this._playerList()})}}
}
const app=express();app.use(cors({origin:['https://imapo-dev.github.io','http://localhost:5173','http://127.0.0.1:5173'],credentials:true}));app.options('*',cors({origin:['https://imapo-dev.github.io','http://localhost:5173','http://127.0.0.1:5173'],credentials:true}));app.use(express.json());
app.get('/health',(req,res)=>res.json({ok:true,uptime:process.uptime()}));

const roomInfo=r=>({roomId:r.roomId,name:'rif',clients:r.clients.length,maxClients:r.maxClients,locked:false,private:false,metadata:{code:r.code},code:r.code});
app.get(['/matchmake/rooms/rif','/rooms/rif','/rooms'],(req,res)=>res.json([...roomRegistry.values()].map(roomInfo)));
app.get(['/room/:code','/find/:code','/lookup/:code','/rooms/code/:code'],(req,res)=>{
 const r=roomRegistry.get(String(req.params.code).replace(/\D/g,''));
 if(!r)return res.status(404).json({error:'room_not_found'});
 res.json(roomInfo(r))});
app.use(express.static('public'));
const server=http.createServer(app);
const gameServer=new Server({transport:new WebSocketTransport({server})});
gameServer.define('rif',RifRoom);
const port=process.env.PORT||2567;
server.listen(port,()=>console.log('RIF Colyseus on',port));
