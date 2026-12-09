const http=require('http'),fs=require('fs'),path=require('path'),zlib=require('zlib');
const {WebSocketServer}=require('ws');
const PORT=process.env.PORT||3000,MAXROOM=+process.env.MAX_ROOM||12,TICK=100;
const f1=path.join(__dirname,'index.html'),html=fs.readFileSync(fs.existsSync(f1)?f1:path.join(__dirname,'public','index.html')),gz=zlib.gzipSync(html);
const EV=new Set(['chat','plot','build','claim','sync','tick']);
const rooms=new Map();let nid=1;

const server=http.createServer((req,res)=>{
  const u=req.url.split('?')[0];
  if(u=='/healthz'){res.end('ok');return}
  if(u=='/'||u=='/index.html'){
    const h={'Content-Type':'text/html; charset=utf-8','Cache-Control':'no-cache'};
    if(/\bgzip\b/.test(req.headers['accept-encoding']||'')){h['Content-Encoding']='gzip';res.writeHead(200,h);res.end(gz)}
    else{res.writeHead(200,h);res.end(html)}
    return;
  }
  res.writeHead(404);res.end('404');
});

const wss=new WebSocketServer({server,path:'/ws',maxPayload:32768});
const snap=(r,j)=>JSON.stringify({t:'peers',p:[...r.peers.values()].map(c=>({id:c.id,pr:c.pr})),j});

wss.on('connection',(ws,req)=>{
  const q=new URL(req.url,'http://x').searchParams;
  const code=String(q.get('r')||'umum').toLowerCase().replace(/[^a-z0-9-]/g,'').slice(0,20)||'umum';
  let room=rooms.get(code);
  if(!room){room={peers:new Map(),joined:[],dirty:false};rooms.set(code,room)}
  if(room.peers.size>=MAXROOM){ws.send(JSON.stringify({t:'full'}));ws.close();return}
  const id='p'+(nid++).toString(36),c={ws,id,pr:{},ps:'',alive:true,w:0,n:0};
  room.peers.set(id,c);room.joined.push(id);room.dirty=true;
  ws.send(JSON.stringify({t:'hi',id}));
  ws.send(snap(room,[]));

  ws.on('message',(raw,isBin)=>{
    if(isBin)return;
    const now=Date.now();if(now-c.w>1000){c.w=now;c.n=0}if(++c.n>80)return;
    let m;try{m=JSON.parse(raw)}catch{return}
    if(!m||typeof m!='object')return;
    if(m.t=='pr'){
      const d=m.d;if(!d||typeof d!='object'||Array.isArray(d))return;
      const s=JSON.stringify(d);
      if(s.length<2000&&s!==c.ps){c.ps=s;c.pr=d;room.dirty=true}
    }else if(m.t=='ev'&&EV.has(m.tp)){
      const out=JSON.stringify({t:'ev',tp:m.tp,id,d:m.d});
      if(out.length>20000)return;
      for(const o of room.peers.values())if(o!==c&&o.ws.readyState==1)o.ws.send(out);
    }
  });
  ws.on('pong',()=>{c.alive=true});
  ws.on('error',()=>{});
  ws.on('close',()=>{room.peers.delete(id);room.dirty=true;if(!room.peers.size&&rooms.get(code)===room)rooms.delete(code)});
});

setInterval(()=>{
  for(const r of rooms.values()){
    if(!r.dirty)continue;r.dirty=false;
    const s=snap(r,r.joined);r.joined=[];
    for(const c of r.peers.values())if(c.ws.readyState==1)c.ws.send(s);
  }
},TICK);
setInterval(()=>{
  for(const r of rooms.values())for(const c of r.peers.values()){
    if(!c.alive){c.ws.terminate();continue}
    c.alive=false;c.ws.ping();
  }
},25000);

server.listen(PORT,()=>console.log('Kampung Simulator server: port '+PORT));
