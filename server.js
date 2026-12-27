import path from 'path';
import { fileURLToPath } from 'url';
const __dirname = path.dirname(fileURLToPath(import.meta.url));
import express from 'express';import http from 'http';import crypto from 'crypto';
import {WebSocketServer} from 'ws';import {DatabaseSync} from 'node:sqlite';
const E=process.env;
const db=new DatabaseSync(E.DB_FILE||'/tmp/krikbuzz.db');
db.exec('PRAGMA journal_mode=WAL;PRAGMA busy_timeout=5000');
db.exec(`CREATE TABLE IF NOT EXISTS users(id INTEGER PRIMARY KEY,email TEXT UNIQUE,name TEXT,hash TEXT,role TEXT);
CREATE TABLE IF NOT EXISTS balls(seq INTEGER PRIMARY KEY,game INT,innings INT,data TEXT);
CREATE TABLE IF NOT EXISTS preds(user INT,game INT,innings INT,over INT,bucket TEXT,points INT,PRIMARY KEY(user,game,innings,over));
CREATE TABLE IF NOT EXISTS chat(id INTEGER PRIMARY KEY,name TEXT,text TEXT);
CREATE INDEX IF NOT EXISTS balls_game ON balls(game,innings)`);
try{db.exec('ALTER TABLE chat ADD COLUMN user INT')}catch{} // older databases: remember who wrote each message
const q=(s,...a)=>db.prepare(s).all(...a),run=(s,...a)=>db.prepare(s).run(...a);
// keep the same secret after restarts, so users stay logged in
db.exec('CREATE TABLE IF NOT EXISTS config(k TEXT PRIMARY KEY,v TEXT)');
run("INSERT OR IGNORE INTO config VALUES('secret',?)",crypto.randomBytes(32).toString('hex'));
const SECRET=E.SECRET||q("SELECT v FROM config WHERE k='secret'")[0].v;

// ---- auth
const hash=(p,s=crypto.randomBytes(16).toString('hex'))=>s+':'+crypto.scryptSync(p,s,32).toString('hex');
const sign=d=>crypto.createHmac('sha256',SECRET).update(d).digest('base64url');
const session=u=>{const d=Buffer.from(JSON.stringify({id:u.id,exp:Date.now()+6048e5})).toString('base64url');
 return{token:d+'.'+sign(d),user:{id:u.id,email:u.email,name:u.name,role:u.role}}};
const addUser=(email,pw,name,role)=>run('INSERT INTO users(email,name,hash,role) VALUES(?,?,?,?)',email,name,hash(pw),role);
if(E.ADMIN_EMAIL&&E.ADMIN_PASSWORD){const m=E.ADMIN_EMAIL.toLowerCase();
 if(!q('SELECT 1 FROM users WHERE email=?',m)[0])addUser(m,E.ADMIN_PASSWORD,'Admin','admin');
 else run("UPDATE users SET role='admin',hash=? WHERE email=?",hash(E.ADMIN_PASSWORD),m)}
function auth(req,res,next){const[d,s]=(req.headers.authorization||'').slice(7).split('.');
 if(d&&s===sign(d)){const p=JSON.parse(Buffer.from(d,'base64url'));
  if(p.exp>Date.now()&&(req.user=q('SELECT * FROM users WHERE id=?',p.id)[0]))return next()}
 res.status(401).json({error:'Log in first'})}

// ---- LLM (optional, OpenAI-compatible: Groq, OpenRouter, Gemini)
async function llm(system,text){if(!E.LLM_KEY)return null;
 try{const r=await fetch(E.LLM_URL||'https://api.groq.com/openai/v1/chat/completions',{method:'POST',signal:AbortSignal.timeout(4000),
  headers:{'content-type':'application/json',authorization:'Bearer '+E.LLM_KEY},
  body:JSON.stringify({model:E.LLM_MODEL,messages:[{role:'system',content:system},{role:'user',content:text}]})});
  return r.ok?(await r.json()).choices[0].message.content.trim():null}catch{return null}}

// ---- simulator
const T=[{n:'Jaipur Jaguars',p:['Aarav Mehta','Rohan Sharma','Vivaan Singh','Kabir Rao','Ishaan Verma','Dev Nair','Arjun Das','Yash Gupta','Manav Jain','Omkar Jadhav','Ravi Kumar']},
 {n:'Pune Panthers',p:['Nikhil Patil','Aditya Kapoor','Sahil Shah','Varun Iyer','Karan Malhotra','Neel Desai','Parth Kulkarni','Siddharth Joshi','Harsh Vyas','Tanmay More','Ajay Pawar']}];
const OVERS=5;let seq=q('SELECT MAX(seq) m FROM balls')[0].m||0,game=(q('SELECT MAX(game) m FROM balls')[0].m||0)+1,S,target=0;
const fresh=i=>({i,runs:0,wk:0,legal:0,st:0,ns:1,next:2,over:0});S=fresh(1);
const bucket=r=>r<=5?0:r<=10?1:2,B=['0-5','6-10','11+'];
function score(over){const r=q('SELECT data FROM balls WHERE game=? AND innings=?',game,S.i).map(x=>JSON.parse(x.data)).filter(b=>b.over===over).reduce((a,b)=>a+b.runs,0);
 for(const p of q('SELECT rowid id,bucket FROM preds WHERE game=? AND innings=? AND over=?',game,S.i,over)){
  const d=Math.abs(B.indexOf(p.bucket)-bucket(r));run('UPDATE preds SET points=? WHERE rowid=?',d===0?10:d===1?3:0,p.id)}
 send({type:'leaderboard'})}
// ---- fan-out: with REDIS_URL, two instances share balls and chat (G1)
const clients=new Set(),CH='krik:events',ID=crypto.randomUUID();let state={game,i:1,over:0},pub=null,leader=!E.REDIS_URL;
function deliver(m){if(m.type==='bowling')state={game:m.game,i:m.innings,over:m.over};
 const s=JSON.stringify(m);for(const c of clients){if(m.type==='ball'){if(m.seq<=c.last)continue;c.last=m.seq}
  if(c.bufferedAmount>1e6)c.terminate();else if(c.readyState===1)c.send(s)}}
const send=m=>pub?pub.publish(CH,JSON.stringify(m)).catch(console.error):deliver(m);
function ball(){if(!announced)announce();announced=false;const bat=T[S.i-1],bowl=T[2-S.i],over=Math.floor(S.legal/6)+1;S.over=over;
 const batter=bat.p[S.st],nonStriker=bat.p[S.ns],bowler=bowl.p[10-(over-1)%5];
 let x=Math.random(),extra=null,wicket=false,off=0,runs;
 if(x<.04){extra=x<.025?'wide':'noball';runs=1}else{x=Math.random();wicket=x<.07;off=wicket?0:x<.38?0:x<.68?1:x<.77?2:x<.79?3:x<.92?4:6;runs=off;S.legal++}
 S.runs+=runs;if(wicket)S.wk++;
 const what=wicket?'OUT':extra||(off===0?'no run':off+(off===1?' run':' runs'));
 const commentary=wicket?`${bowler} strikes! ${batter} has to go.`:extra?`${bowler} strays, one extra.`:off>=4?`${batter} finds the boundary for ${off}!`:off?`${batter} works it for ${what}.`:`${batter} defends, no run.`;
 const left=OVERS*6-S.legal;
 const b={type:'ball',seq:++seq,game,innings:S.i,over,label:`${over-1}.${S.legal-(over-1)*6}`,batter,nonStriker,bowler,runs,off,extra,wicket,what,commentary,
  score:{team:bat.n,runs:S.runs,wickets:S.wk,overs:`${Math.floor(S.legal/6)}.${S.legal%6}`,runRate:S.legal?+(S.runs*6/S.legal).toFixed(2):0,
  target:target||null,need:target?Math.max(0,target-S.runs):null,left}};
 run('INSERT INTO balls VALUES(?,?,?,?)',b.seq,game,S.i,JSON.stringify(b));send(b);
 llm('Write one short cricket commentary line using only the facts given. Do not write any digits.',JSON.stringify({batter,bowler,result:what}))
  .then(t=>{if(!t||/\d/.test(t))return;b.commentary=t.slice(0,160);run('UPDATE balls SET data=? WHERE seq=?',JSON.stringify(b),b.seq);send({type:'commentary',seq:b.seq,text:b.commentary})});
 if(wicket)S.st=S.next++;else if(off%2)[S.st,S.ns]=[S.ns,S.st];
 const end=left===0||S.wk===10||(target&&S.runs>=target),overEnd=!extra&&S.legal%6===0;
 if(overEnd&&!end)[S.st,S.ns]=[S.ns,S.st];
 if(overEnd||end)score(over);
 if(end){if(S.i===1){target=S.runs+1;S=fresh(2)}else{game++;target=0;S=fresh(1)}}}

// ---- answers computed only from stored balls
function stats(g,i){const all=q('SELECT data FROM balls WHERE game=? AND innings=? ORDER BY seq',g,i).map(x=>JSON.parse(x.data)),bat={},bw={};
 for(const b of all){const p=bat[b.batter]??={n:b.batter,r:0,b:0};p.r+=b.off;if(b.extra!=='wide')p.b++;
  const w=bw[b.bowler]??={n:b.bowler,w:0,r:0};w.r+=b.runs;if(b.wicket)w.w++}
 return{all,top:Object.values(bat).sort((a,b)=>b.r-a.r)[0],best:Object.values(bw).sort((a,b)=>b.w-a.w||a.r-b.r)[0],
  fours:all.filter(b=>b.off===4).length,sixes:all.filter(b=>b.off===6).length}}
async function ask(text){const no="I can't answer that from this match's data. Try the score, top scorer, best bowler, run rate, target, fours, sixes, or a player's runs or wickets.";
 const last=q('SELECT data FROM balls ORDER BY seq DESC LIMIT 1')[0];if(!last)return'No balls yet.';
 const l=JSON.parse(last.data),s=stats(l.game,l.innings),c=l.score;
 let t=text.toLowerCase().replace(/['’]s\b/g,'').replace(/[^a-z0-9 ]/g,' ').replace(/\b(the|this|innings|match|so far|now|current|please)\b/g,' ').replace(/\s+/g,' ').trim();
 let name=null;for(const n of T.flatMap(x=>x.p))for(const part of[n,...n.split(' ')]){const r=new RegExp('\\b'+part.toLowerCase()+'\\b');if(!name&&r.test(t)){name=n;t=t.replace(r,'@')}}
 const faced=s.all.filter(b=>b.batter===name),bowled=s.all.filter(b=>b.bowler===name),none=`${name} has not batted in this innings.`;
 const sum=(a,f)=>a.reduce((x,b)=>x+f(b),0);
 const A={top:s.top&&`${s.top.n} is the top scorer this innings with ${s.top.r} off ${s.top.b} balls.`,bowler:s.best&&`${s.best.n} is the best bowler this innings: ${s.best.w} wickets for ${s.best.r} runs.`,
  score:`${c.team} are ${c.runs}/${c.wickets} after ${c.overs} overs.`,rate:`The run rate is ${c.runRate}.`,target:c.target?`Target ${c.target}; ${c.need} needed off ${c.left} balls.`:'There is no target in the first innings.',
  fours:`${s.fours} fours this innings.`,sixes:`${s.sixes} sixes this innings.`};
 const P={runs:faced.length?`${name} has ${sum(faced,b=>b.off)} runs off ${faced.filter(b=>b.extra!=='wide').length} balls.`:none,
  pfours:faced.length?`${name} has hit ${faced.filter(b=>b.off===4).length} fours.`:none,psixes:faced.length?`${name} has hit ${faced.filter(b=>b.off===6).length} sixes.`:none,
  wickets:bowled.length?`${name} has ${sum(bowled,b=>+b.wicket)} wickets for ${sum(bowled,b=>b.runs)} runs.`:`${name} has not bowled in this innings.`};
 const rules=name?[['runs',/^(how many runs (has|did) @( score| scored| made| make)?|what is @ score|@ score|@ runs)$/],['pfours',/^how many fours (has|did) @( hit)?$/],['psixes',/^how many sixes (has|did) @( hit)?$/],['wickets',/^(how many wickets (has|did) @( take| taken| got)?|@ wickets)$/]]
  :[['top',/^(who is )?(top scorer|top score r|highest scorer)$|^who (has )?scored most runs$/],['bowler',/^(who is )?best bowler$|^who (has )?(took|taken) most wickets$/],['score',/^(what is )?score$/],['rate',/^(what is )?run ?rate$/],
   ['target',/^(what is )?target$|^how many runs (do they|they) need( to win)?$/],['fours',/^how many fours( are there| were hit)?$/],['sixes',/^how many sixes( are there| were hit)?$/]];
 const set=name?P:A;let k=rules.find(x=>x[1].test(t))?.[0];
 k??=(await llm(`Classify a question about ONLY the current innings${name?' about one player written as @':' about the whole team'}. Reply with one word: ${Object.keys(set).join(', ')}, or none if it asks about anything else, another match, the future, or an unknown person.`,t))?.toLowerCase();
 return Object.hasOwn(set,k)&&set[k]||no}

// AI innings summary (G2): the model only rewords facts, and numbers are checked
const summaries=new Map();
async function aiLines(facts){const out=await llm('Rewrite each of these 3 cricket facts as a lively highlight. Keep every number unchanged and add none. Reply only with a JSON array of 3 strings.',JSON.stringify(facts));
 try{const a=JSON.parse(out.replace(/```json|```/g,'')),nums=x=>(x.match(/\d+/g)||[]).sort().join();
  return a.length===3&&a.every((x,i)=>nums(x)===nums(facts[i]))?a:facts}catch{return facts}}

// ---- API
const app=express();
app.use(express.json({limit:'10kb'}));
app.use(express.static(path.join(__dirname,'public')));
app.get('/',(req,res)=>res.sendFile(path.join(__dirname,'public','index.html')));
const h=f=>(req,res,next)=>Promise.resolve(f(req,res)).catch(next);
const bad=(res,c,error)=>res.status(c).json({error});
app.get('/api/health',(q_,res)=>res.json({status:'ok'}));
app.post('/api/auth/signup',(req,res)=>{const{email,password,name}=req.body||{};
 if(!/^\S+@\S+\.\S+$/.test(email)||String(password||'').length<6||!name?.trim?.())return bad(res,400,'Valid email, name and 6+ character password needed');
 try{addUser(email.toLowerCase(),String(password),name.trim().slice(0,30),'fan')}catch{return bad(res,409,'Email already registered')}
 res.status(201).json(session(q('SELECT * FROM users WHERE email=?',email.toLowerCase())[0]))});
app.post('/api/auth/login',(req,res)=>{const{email,password}=req.body||{},u=q('SELECT * FROM users WHERE email=?',String(email).toLowerCase())[0];
 if(!u||hash(String(password),u.hash.split(':')[0])!==u.hash)return bad(res,401,'Wrong email or password');res.json(session(u))});
app.get('/api/auth/me',auth,(req,res)=>res.json({user:{id:req.user.id,email:req.user.email,name:req.user.name,role:req.user.role}}));
app.get('/api/matches',(r,res)=>res.json({matches:[{id:'demo',title:'Jaipur Jaguars vs Pune Panthers (Live Demo)',status:'live',lastSeq:q('SELECT MAX(seq) m FROM balls')[0].m||0}]}));
app.use('/api/matches/:id',(req,res,next)=>req.params.id==='demo'?next():bad(res,404,'No such match'));
const since=n=>q('SELECT data FROM balls WHERE seq>? ORDER BY seq',Number(n)||0).map(x=>JSON.parse(x.data));
app.get('/api/matches/:id/balls',(req,res)=>res.json({balls:since(req.query.since)}));
app.post('/api/matches/:id/predictions',auth,(req,res)=>{const{innings,over,bucket:b}=req.body||{};
 if(![1,2].includes(innings)||!Number.isInteger(over)||over<1||over>OVERS||!B.includes(b))return bad(res,400,'Invalid prediction');
 // locked once the over has been announced as started; later overs (and the next match) stay open
 const g=innings===state.i?(over>state.over?state.game:null):innings>state.i?state.game:state.game+1;
 if(g===null)return bad(res,409,'Locked: that over has already started');
 try{run('INSERT INTO preds VALUES(?,?,?,?,?,NULL)',req.user.id,g,innings,over,b)}catch{return bad(res,409,'You already predicted this over')}
 res.status(201).json({ok:true,game:g,innings,over,bucket:b})});
app.get('/api/matches/:id/predictions/mine',auth,(req,res)=>res.json({open:nextOpen(state.game,state.i,state.over),
 predictions:q('SELECT game,innings,over,bucket,points FROM preds WHERE user=? ORDER BY game DESC,innings DESC,over DESC LIMIT 12',req.user.id)}));
app.get('/api/matches/:id/leaderboard',(r,res)=>res.json({leaderboard:q('SELECT name,SUM(points) points FROM preds JOIN users ON users.id=user WHERE points IS NOT NULL GROUP BY user ORDER BY points DESC LIMIT 20')}));
app.get('/api/matches/:id/summary',h(async(r,res)=>{const l=q('SELECT game,innings FROM balls ORDER BY seq DESC LIMIT 1')[0];if(!l)return res.json({summary:null});
 const g=l.innings===2?l.game:l.game-1,i=l.innings===2?1:2,s=stats(g,i);if(!s.all.length)return res.json({summary:null});const c=s.all.at(-1).score;
 const key=g+'-'+i,facts=[`${s.top.n} top-scored with ${s.top.r} off ${s.top.b} balls.`,`${s.best.n} was the pick of the bowlers with ${s.best.w} for ${s.best.r}.`,`The innings had ${s.fours} fours and ${s.sixes} sixes.`];
 if(!summaries.has(key))summaries.set(key,aiLines(facts));
 res.json({summary:{title:`${c.team} finish on ${c.runs}/${c.wickets} after ${c.overs} overs`,highlights:await summaries.get(key)}})}));
const hits=new Map();
async function limited(id){const now=Date.now();
 if(pub){const k='krik:rate:'+id;await pub.zRemRangeByScore(k,0,now-1e4);if(await pub.zCard(k)>=5)return true;
  await pub.zAdd(k,{score:now,value:crypto.randomUUID()});await pub.expire(k,10);return false}
 const a=(hits.get(id)||[]).filter(t=>now-t<1e4);if(a.length>=5)return true;hits.set(id,[...a,now]);return false}
app.get('/api/matches/:id/chat',(r,res)=>res.json({messages:q('SELECT * FROM chat ORDER BY id DESC LIMIT 50').reverse()}));
app.post('/api/matches/:id/chat',auth,h(async(req,res)=>{const text=String(req.body?.text||'').trim();
 if(!text||text.length>300)return bad(res,400,'Write 1 to 300 characters');
 if(await limited(req.user.id))return bad(res,429,'Slow down: 5 messages per 10 seconds');
 if(/\b(idiot|stupid|moron|bastard|fuck\w*|shit\w*|bitch\w*|asshole|chutiya|madarchod|bhenchod|bsdk)\b/i.test(text)||
  /^yes/i.test(await llm('You moderate sports chat in English and Indian languages. Reply only yes if the message is abusive or hateful, else no.',text)||''))return bad(res,422,'Message blocked as abusive');
 const m={name:req.user.name,text,user:req.user.id};m.id=Number(run('INSERT INTO chat(name,text,user) VALUES(?,?,?)',m.name,text,m.user).lastInsertRowid);send({type:'chat',...m});res.status(201).json(m)}));
// permanent delete: authors remove their own messages, admins can remove any (or clear the whole chat)
app.delete('/api/matches/:id/chat/:msg',auth,(req,res)=>{const m=q('SELECT * FROM chat WHERE id=?',Number(req.params.msg))[0];
 if(!m)return bad(res,404,'Message not found');
 if(m.user!==req.user.id&&req.user.role!=='admin')return bad(res,403,'You can only delete your own messages');
 run('DELETE FROM chat WHERE id=?',m.id);send({type:'chat_deleted',id:m.id});res.json({ok:true})});
app.delete('/api/matches/:id/chat',auth,(req,res)=>{if(req.user.role!=='admin')return bad(res,403,'Admin only');
 run('DELETE FROM chat');send({type:'chat_cleared'});res.json({ok:true})});
app.post('/api/matches/:id/ask',h(async(req,res)=>{const t=String(req.body?.question||'').trim();if(!t||t.length>200)return bad(res,400,'Ask a question under 200 characters');res.json({answer:await ask(t)})}));
app.post('/api/matches/:id/simulate',auth,(req,res)=>{if(req.user.role!=='admin')return bad(res,403,'Admin only');
 const n=Math.min(Math.max(Number(req.body?.balls)||1,1),30);if(leader)for(let i=0;i<n;i++)ball();else pub.publish('krik:sim',String(n));res.json({ok:true})});
app.use((e,r,res,n)=>bad(res,e.status||500,'Request failed'));

const server=http.createServer(app);
const wss=new WebSocketServer({server,path:'/ws',maxPayload:1024});
// drop dead phone connections
setInterval(()=>{for(const c of wss.clients){if(!c.alive)c.terminate();else{c.alive=false;c.ping()}}},15000);
wss.on('connection',(ws,req)=>{const p=new URL(req.url,'http://x').searchParams;
 ws.alive=true;ws.on('pong',()=>ws.alive=true);ws.on('error',()=>ws.terminate());
 if(p.get('matchId')!=='demo')return ws.close(1008);
 // synchronous: backlog is fully queued before any new live ball
 ws.last=Number(p.get('since'))||0;for(const b of since(ws.last)){ws.send(JSON.stringify(b));ws.last=b.seq}clients.add(ws);ws.on('close',()=>clients.delete(ws))});
const BALL_MS=Number(E.BALL_MS)||2800; // requirement: at least one ball every 3 seconds
// the over that fans may still predict, given the over being bowled now
const nextOpen=(g,i,o)=>o<OVERS?{game:g,innings:i,over:o+1}:i===1?{game:g,innings:2,over:1}:{game:g+1,innings:1,over:1};
let announced=false;
function announce(){const over=Math.floor(S.legal/6)+1;S.over=over;
 send({type:'bowling',game,innings:S.i,over,bowler:T[2-S.i].p[10-(over-1)%5],batter:T[S.i-1].p[S.st],open:nextOpen(game,S.i,over)});announced=true}
function nextBall(){announce();setTimeout(ball,BALL_MS*0.6)}
// only one instance (the leader) runs the simulator
function takeOver(){seq=q('SELECT MAX(seq) m FROM balls')[0].m||0;game=(q('SELECT MAX(game) m FROM balls')[0].m||0)+1;target=0;S=fresh(1)}
if(E.REDIS_URL){const{createClient}=await import('redis');pub=createClient({url:E.REDIS_URL});const sub=pub.duplicate();
 pub.on('error',console.error);sub.on('error',console.error);await pub.connect();await sub.connect();
 await sub.subscribe(CH,m=>deliver(JSON.parse(m)));
 await sub.subscribe('krik:sim',n=>{if(leader)for(let i=0;i<Number(n);i++)ball()});
 const elect=async()=>{const got=await pub.set('krik:leader',ID,{NX:true,PX:8000});
  if(got){takeOver();leader=true}else if(await pub.get('krik:leader')===ID)await pub.pExpire('krik:leader',8000);else leader=false};
 await elect();setInterval(()=>elect().catch(console.error),2000)}
setInterval(()=>{if(leader)nextBall()},BALL_MS);if(leader)nextBall();
server.listen(E.PORT||3000,()=>console.log('Krikbuzz on',E.PORT||3000));
if(!E.VERCEL){
  server.listen(E.PORT||3000,()=>console.log('Krikbuzz on',E.PORT||3000));
}
export default app;
