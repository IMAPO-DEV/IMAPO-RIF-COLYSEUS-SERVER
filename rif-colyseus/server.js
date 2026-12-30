
const http=require('http');const {WebSocketServer}=require('ws');
const c8={x:13,z:-4,rx:11,rz:8.5};
const clamp=(v,a,b)=>Math.min(b,Math.max(a,v));
const V8=(a,b,v)=>{let e=clamp((v-a)/(b-a),0,1);return e*e*(3-2*e)};
const fJ=(x,z)=>(Math.sin(x*1.7+z*0.6)*0.5+Math.sin(z*2.3-x*0.8)*0.35+Math.sin((x+z)*0.9)*0.45)/1.3;
function G8(x,z){let j=(x-c8.x)/c8.rx,e=(z-c8.z)/c8.rz,d=Math.hypot(j,e);
 return -1.85+Math.pow(Math.max(0,1-d*d),1.35)*4.4+1.5*Math.exp(-((x-15.5)**2+(z+6.5)**2)/16)
 +fJ(x*0.55,z*0.55)*0.55*V8(1,0.35,d)+2.5*Math.exp(-((x+19)**2+(z+15)**2)/20)}
const TILE=1.47;
function raftBlocked(r){
 if(!r||![r.x,r.z,r.yaw].every(Number.isFinite))return true;
 const tiles=Array.isArray(r.tiles)&&r.tiles.length?r.tiles:[{gx:-.5,gz:-.5}];
 const cs=Math.cos(r.yaw),sn=Math.sin(r.yaw);let sev=-99;
 for(const t of tiles){const cx=t.gx*TILE,cz=t.gz*TILE,h=TILE/2-0.08;
  for(const p of [[cx-h,cz-h],[cx+h,cz-h],[cx-h,cz+h],[cx+h,cz+h],[cx,cz-h],[cx,cz+h]]){
   sev=Math.max(sev,G8(r.x+p[0]*cs+p[1]*sn,r.z-p[0]*sn+p[1]*cs));}}
 return sev>-0.32;
}
const rooms=new Map();let nextId=1;
const code=()=>{let c;do{c=String(Math.floor(1000+Math.random()*9000))}while(rooms.has(c));return c};
const send=(ws,o)=>{if(ws.readyState===1)ws.send(JSON.stringify(o))};
const players=r=>[...r.clients.values()].map(c=>({id:c.id,name:c.name,host:c===r.host}));
function broadcast(r,o,except){for(const c of r.clients.values())if(c.ws!==except)send(c.ws,o)}
const srv=http.createServer((req,res)=>{res.writeHead(200,{'Content-Type':'application/json','Access-Control-Allow-Origin':'*'});
 res.end(JSON.stringify({ok:true,rooms:rooms.size,terrain:G8(13,-4)}))});
const wss=new WebSocketServer({server:srv,path:'/rif'});
wss.on('connection',ws=>{
 const me={id:String(nextId++),name:'Выживший',ws,room:null};
 ws.on('message',raw=>{let m;try{m=JSON.parse(raw)}catch{return}
  if(m.type==='create'||m.type==='join'){
   me.name=String(m.name||'Выживший').slice(0,24);
   if(m.type==='create'){const r={code:code(),host:me,clients:new Map(),raft:null};rooms.set(r.code,r);me.room=r;r.clients.set(me.id,me);
    send(ws,{type:'created',id:me.id,code:r.code,players:players(r)});return}
   const r=rooms.get(String(m.code||''));
   if(!r)return send(ws,{type:'error',error:'room_not_found'});
   if(r.clients.size>=4)return send(ws,{type:'error',error:'room_full'});
   me.room=r;r.clients.set(me.id,me);
   send(ws,{type:'joined',id:me.id,code:r.code,players:players(r)});
   broadcast(r,{type:'player_joined',id:me.id,name:me.name},ws);
   broadcast(r,{type:'players',players:players(r)});return;
  }
  const r=me.room;if(!r)return;
  if(m.type==='input'&&me!==r.host){send(r.host.ws,{...m,from:me.id});return}
  if(m.type==='snapshot'&&me===r.host){
   if(m.raft&&!raftBlocked(m.raft))r.raft=m.raft;
   else if(m.raft&&r.raft)m={...m,raft:{...m.raft,x:r.raft.x,z:r.raft.z,yaw:r.raft.yaw}};
   broadcast(r,m,ws);return;
  }
  if(m.type==='event'){
   if(m.to){const t=r.clients.get(String(m.to));if(t)send(t.ws,{...m,from:me.id})}
   else broadcast(r,{...m,from:me.id},ws);
  }
 });
 ws.on('close',()=>{const r=me.room;if(!r)return;r.clients.delete(me.id);
  if(me===r.host){broadcast(r,{type:'room_closed'});rooms.delete(r.code)}
  else{broadcast(r,{type:'player_left',id:me.id});broadcast(r,{type:'players',players:players(r)})}});
});
srv.listen(process.env.PORT||3000,()=>console.log('RIF relay on',process.env.PORT||3000,'G8 center',G8(13,-4)));
