const http = require('http');
const WebSocket = require('ws');
const crypto = require('crypto');
const PORT = process.env.PORT || 10000;
const server = http.createServer((req,res)=>{
  res.writeHead(200,{'content-type':'text/plain; charset=utf-8'});
  res.end('Raider Coop WebSocket server is running');
});
const wss = new WebSocket.Server({server});
const rooms = new Map();
function code(){let s;do{s=crypto.randomBytes(3).toString('hex').toUpperCase().slice(0,6);}while(rooms.has(s));return s;}
function send(ws,obj){if(ws&&ws.readyState===WebSocket.OPEN)ws.send(JSON.stringify(obj));}
function remove(ws){const room=rooms.get(ws.room);if(!room)return;
  if(ws.role==='host'){
    for(const [id,peer] of room.peers){send(peer,{type:'error',message:'Хост отключился.'});peer.room=null;peer.role=null;}
    rooms.delete(ws.room);
  }else if(ws.role==='peer'){
    room.peers.delete(ws.playerId);send(room.host,{type:'peer_left',id:ws.playerId});
  }
  ws.room=null;ws.role=null;ws.playerId=null;
}
wss.on('connection',ws=>{
  ws.on('message',raw=>{
    let m;try{m=JSON.parse(raw.toString());}catch(_){return;}
    if(m.type==='create'){
      if(ws.room)remove(ws);
      const c=code();rooms.set(c,{host:ws,peers:new Map()});ws.room=c;ws.role='host';send(ws,{type:'created',code:c});return;
    }
    if(m.type==='join'){
      const c=String(m.code||'').toUpperCase(),room=rooms.get(c);
      if(!room){send(ws,{type:'error',message:'Комната не найдена. Проверь код.'});return;}
      if(room.peers.size>=3){send(ws,{type:'error',message:'Комната заполнена (максимум 4 игрока вместе с хостом).'});return;}
      if(ws.room)remove(ws);
      let id=1;while(room.peers.has(id))id++;
      room.peers.set(id,ws);ws.room=c;ws.role='peer';ws.playerId=id;
      send(ws,{type:'joined',id});send(room.host,{type:'peer_joined',id});return;
    }
    if(m.type==='leave'){remove(ws);return;}
    if(m.type==='data'&&ws.room){
      const room=rooms.get(ws.room);if(!room)return;
      if(ws.role==='host')send(room.peers.get(Number(m.to)),{type:'data',from:0,data:m.data});
      else if(ws.role==='peer'&&m.to==='host')send(room.host,{type:'data',from:ws.playerId,data:m.data});
    }
  });
  ws.on('close',()=>remove(ws));ws.on('error',()=>remove(ws));
});
server.listen(PORT,'0.0.0.0',()=>console.log('Raider Coop server listening on '+PORT));
