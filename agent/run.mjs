// AXON paper-trading agents — server runner (GitHub Actions). Paper money only, no exchange keys.
import fs from 'node:fs';
import {execFileSync} from 'node:child_process';
const SYMS=['BTC','ETH','SOL','BNB','XRP','DOGE'];
const STATE=process.argv[2]||'state/state.json';
const CMDDIR=process.env.CMD_DIR||'';            // clone of branch "cmd" (may be empty)
const RUN_SECS=+(process.env.RUN_SECS||270), TICK=+(process.env.TICK_SECS||30);
const START_EQ=10000;
const LIMD={pos:15,expo:50,maxn:3,dayloss:3,dd:10,stop:4,trail:6,minconf:55,fee:10,slip:5,fresh:10,xs:30};
const ROLES=['orchestrator','scanner','signal','risk','execution','portfolio'];
const J=u=>fetch(u,{headers:{'user-agent':'axon-agents'},signal:AbortSignal.timeout(10000)}).then(r=>{if(!r.ok)throw new Error(r.status+' '+u.split('?')[0]);return r.json()});
function ema(a,n){const k=2/(n+1),o=[];let e=null;for(let i=0;i<a.length;i++){e=e===null?a[i]:a[i]*k+e*(1-k);o.push(i<n-1?null:e)}return o}
function rsi(a,n){const o=Array(a.length).fill(null);if(a.length<=n)return o;let g=0,l=0;for(let i=1;i<=n;i++){const d=a[i]-a[i-1];d>0?g+=d:l-=d}g/=n;l/=n;o[n]=l===0?100:100-100/(1+g/l);for(let i=n+1;i<a.length;i++){const d=a[i]-a[i-1];g=(g*(n-1)+Math.max(d,0))/n;l=(l*(n-1)+Math.max(-d,0))/n;o[i]=l===0?100:100-100/(1+g/l)}return o}
const fmt=x=>x>=100?x.toFixed(2):x>=1?x.toFixed(4):x.toFixed(6);
/* ---------- state ---------- */
function fresh(){return{v:1,on:true,mode:'auto',halt:null,lim:{...LIMD},cand:{},lastBar:{},cmdSeen:0,lastRun:0,
  stats:Object.fromEntries(ROLES.map(r=>[r,{n:0,v:0,last:'—',t:0}])),
  ps:{cash:START_EQ,pos:{},peak:START_EQ,day:{d:null,eq:START_EQ},trades:[],decs:[],pend:[],resolved:[],oid:0,done:[],eqh:[]}}}
let S=fresh();
try{const j=JSON.parse(fs.readFileSync(STATE,'utf8'));if(j&&j.ps)S=Object.assign(fresh(),j)}catch(e){}
const PS=()=>S.ps;
function save(){S.lastRun=Date.now();fs.mkdirSync(STATE.replace(/[^/]*$/,'')||'.',{recursive:true});fs.writeFileSync(STATE,JSON.stringify(S))}
async function tg(text){const t=process.env.TG_TOKEN,c=process.env.TG_CHAT;if(!t||!c)return;try{await fetch('https://api.telegram.org/bot'+t+'/sendMessage',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({chat_id:c,text:text})})}catch(e){}}
const tgq=[];
function dec(agent,sym,action,conf,reason,inputs){
  const p=PS(),d={id:++p.oid,t:Date.now(),agent,sym:sym||'',action,conf:conf==null?null:Math.round(conf*100),reason,inputs:inputs||{}};
  p.decs.unshift(d);if(p.decs.length>500)p.decs.pop();
  const a=S.stats[agent];a.n++;a.last=action+(sym?' '+sym:'');a.t=d.t;if(/VETO|REJECT|ABORT/.test(action))a.v++;
  if(/KILL|HALT/.test(action))tgq.push('AXON agents: '+action+' — '+reason);
  console.log('['+agent+'] '+action+(sym?' '+sym:'')+' — '+reason);return d}
/* ---------- market data (works from US-hosted runners: Binance public mirror, Coinbase, Bybit) ---------- */
const CB={BTC:'BTC-USD',ETH:'ETH-USD',SOL:'SOL-USD',XRP:'XRP-USD',DOGE:'DOGE-USD',BNB:'BNB-USD'};
let PX={},BARS={};
async function loadBars(){
  for(const s of SYMS){
    const tries=[
      async()=>{const j=await J('https://data-api.binance.vision/api/v3/klines?symbol='+s+'USDT&interval=1h&limit=120');return j.map(k=>({t:k[0],c:+k[4],v:+k[5]}))},
      async()=>{const j=await J('https://api.exchange.coinbase.com/products/'+CB[s]+'/candles?granularity=3600');return j.map(k=>({t:k[0]*1000,c:+k[4],v:+k[5]})).sort((a,b)=>a.t-b.t).slice(-120)},
      async()=>{const j=await J('https://api.bybit.com/v5/market/kline?category=spot&symbol='+s+'USDT&interval=60&limit=120');return j.result.list.map(k=>({t:+k[0],c:+k[4],v:+k[5]})).sort((a,b)=>a.t-b.t)}];
    let ok=null,err=[];
    for(const f of tries){try{const b=await f();if(Array.isArray(b)&&b.length>=60){ok=b;break}}catch(e){err.push(String(e.message||e))}}
    if(ok)BARS[s]=ok.slice(0,-1);else{delete BARS[s];dec('orchestrator',s,'DATA ERROR',null,'1h candles unavailable: '+err.join(' | '))}}}
async function loadPrices(){
  const out={};SYMS.forEach(s=>out[s]={});const now=Date.now();
  await Promise.all([
    (async()=>{try{const j=await J('https://data-api.binance.vision/api/v3/ticker/price?symbols='+encodeURIComponent(JSON.stringify(SYMS.map(s=>s+'USDT'))));for(const r of j){const s=r.symbol.replace('USDT','');if(out[s])out[s].binance={p:+r.price,t:now}}}catch(e){}})(),
    (async()=>{try{const j=await J('https://api.bybit.com/v5/market/tickers?category=spot');for(const r of j.result.list){const s=r.symbol.replace('USDT','');if(r.symbol.endsWith('USDT')&&out[s])out[s].bybit={p:+r.lastPrice,t:now}}}catch(e){}})(),
    ...SYMS.map(s=>(async()=>{try{const j=await J('https://api.exchange.coinbase.com/products/'+CB[s]+'/ticker');out[s].coinbase={p:+j.price,t:now}}catch(e){}})())]);
  PX=out}
function aprice(sym){const o=PX[sym]||{},now=Date.now(),f=S.lim.fresh*1000;for(const k of ['coinbase','binance','bybit'])if(o[k]&&now-o[k].t<f)return{p:o[k].p,src:k,age:now-o[k].t};return null}
const lastPx=s=>{const q=aprice(s),p=PS().pos[s];return q?q.p:(p?(p.last||p.entry):0)};
const equity=()=>{let e=PS().cash;for(const s in PS().pos)e+=PS().pos[s].qty*lastPx(s);return e};
const exposure=()=>{let v=0;for(const s in PS().pos)v+=PS().pos[s].qty*lastPx(s);return v};
function feats(sym){
  const bars=BARS[sym];if(!bars||bars.length<60)return null;
  const cl=bars.map(b=>b.c),e20=ema(cl,20),e50=ema(cl,50),r=rsi(cl,14),i=cl.length-1;
  if(e20[i]==null||e50[i]==null||r[i]==null)return null;
  const q=aprice(sym),o=PX[sym]||{},now=Date.now(),b=o.binance,c=o.coinbase;
  const xs=b&&c&&now-b.t<10000&&now-c.t<10000?(b.p/c.p-1)*1e4:null;
  const vs=bars.slice(-21,-1).map(x=>x.v),avg=vs.reduce((a,x)=>a+x,0)/Math.max(1,vs.length);
  return{sym,px:q?q.p:null,e20:e20[i],e50:e50[i],gap:e20[i]/e50[i]-1,rsi:r[i],barT:bars[i].t,xs,volx:avg>0?bars[i].v/avg:null,fund:null}}
/* ---------- risk agent ---------- */
function riskCheck(prop){
  const L=S.lim,eq=equity(),q=aprice(prop.sym),ck=[],add=(n,ok,d)=>ck.push({n,ok,d});
  add('trading not halted',!S.halt,S.halt?S.halt.reason:'ok');
  add('price data fresh (<'+L.fresh+'s)',!!q,q?q.src+' '+q.age+'ms':'no fresh tick');
  const f=feats(prop.sym),xs=f?f.xs:null;
  add('cross-exchange spread ≤'+L.xs+' bps',xs==null||Math.abs(xs)<=L.xs,xs==null?'single source':xs.toFixed(1)+' bps');
  add('critical alerts / funding (not monitored on server)',true,'n/a — browser surveillance only');
  const open=Object.keys(PS().pos).length;
  add('open positions < '+L.maxn+' (correlation proxy)',open<L.maxn,open+' open');
  let n=Math.min(prop.notional,eq*L.pos/100,eq*L.expo/100-exposure(),PS().cash/(1+L.fee/1e4));
  add('size within limits (≤'+L.pos+'% per asset, ≤'+L.expo+'% total)',n>=eq*0.01,'allowed $'+Math.max(0,Math.round(n)));
  return{ok:ck.every(c=>c.ok),n:Math.max(0,n),checks:ck}}
function riskAndRoute(prop){
  const r=riskCheck(prop);
  if(!r.ok){dec('risk',prop.sym,'VETO',prop.conf,'failed: '+r.checks.filter(c=>!c.ok).map(c=>c.n+' ('+c.d+')').join('; '),{checks:r.checks});return}
  dec('risk',prop.sym,'APPROVE',prop.conf,'all checks passed, size $'+Math.round(r.n),{checks:r.checks});prop.n=r.n;
  if(S.mode==='auto')execBuy(prop);
  else{PS().pend.push({id:prop.id,sym:prop.sym,conf:prop.conf,n:r.n,why:prop.why,t:Date.now(),exp:Date.now()+3600000});
    dec('orchestrator',prop.sym,'AWAITING APPROVAL',prop.conf,'human approval mode: waiting (expires in 60 min)')}}
/* ---------- execution agent (paper) ---------- */
function execBuy(prop){
  const p=PS();
  if(p.done.includes(prop.id)){dec('execution',prop.sym,'ORDER ABORTED',prop.conf,'duplicate order id '+prop.id+' ignored (idempotent)');return}
  p.done.push(prop.id);if(p.done.length>300)p.done.shift();
  const q=aprice(prop.sym);if(!q){dec('execution',prop.sym,'ORDER ABORTED',prop.conf,'no fresh price at execution time');return}
  const L=S.lim,n=prop.n,fill=q.p*(1+L.slip/1e4),fee=n*L.fee/1e4,qty=n/fill;
  p.cash-=n+fee;p.pos[prop.sym]={qty,entry:fill,peak:fill,t:Date.now(),last:q.p,fee};
  dec('execution',prop.sym,'FILLED BUY',prop.conf,'paper fill '+qty.toPrecision(6)+' @ '+fmt(fill)+' · fee $'+fee.toFixed(2),{orderId:prop.id,price:q.p,fill,qty,notional:n,fee,source:q.src})}
function execSell(sym,why){
  const P=PS(),p=P.pos[sym];if(!p)return;const q=aprice(sym),L=S.lim,price=q?q.p:(p.last||p.entry);
  const fill=price*(1-L.slip/1e4),proceeds=p.qty*fill,fee=proceeds*L.fee/1e4,cost=p.qty*p.entry+p.fee,pnl=proceeds-fee-cost;
  P.cash+=proceeds-fee;P.trades.unshift({sym,t0:p.t,t1:Date.now(),entry:p.entry,exit:fill,qty:p.qty,pnl,pct:pnl/cost,why});if(P.trades.length>300)P.trades.pop();
  delete P.pos[sym];
  dec('execution',sym,'FILLED SELL',null,'paper fill @ '+fmt(fill)+' · P&L '+(pnl>=0?'+':'')+'$'+pnl.toFixed(2)+' ('+(pnl/cost*100).toFixed(2)+'%) · '+why+(q?'':' · STALE PRICE used'),{price,fill,fee,pnl,reason:why})}
const flattenAll=why=>Object.keys(PS().pos).forEach(s=>execSell(s,why));
function haltAll(kind,reason){flattenAll(reason);S.halt={kind,reason};dec('risk','','HALT',null,reason+' — all positions flattened, new entries blocked until cleared')}
function killSwitch(){
  flattenAll('kill switch');PS().pend.forEach(x=>dec('orchestrator',x.sym,'REJECTED',x.conf,'cancelled by kill switch'));PS().pend=[];
  S.halt={kind:'kill',reason:'kill switch pressed'};S.on=false;
  dec('risk','','KILL SWITCH',null,'all positions closed, agents stopped, pending approvals cancelled')}
/* ---------- commands (from the control workflow) ---------- */
function approve(id){const P=PS(),i=P.pend.findIndex(x=>x.id===id);if(i<0)return;const x=P.pend.splice(i,1)[0];
  const prop={id:x.id,sym:x.sym,conf:x.conf,why:x.why,notional:x.n},r=riskCheck(prop);
  if(!r.ok){dec('risk',x.sym,'VETO',x.conf,'re-check at approval time failed: '+r.checks.filter(c=>!c.ok).map(c=>c.n).join('; '),{checks:r.checks});P.resolved.unshift({sym:x.sym,t:Date.now(),res:'vetoed at approval'});return}
  dec('orchestrator',x.sym,'APPROVED',x.conf,'approved by user, risk re-check passed');prop.n=r.n;execBuy(prop);P.resolved.unshift({sym:x.sym,t:Date.now(),res:'approved'})}
function reject(id){const P=PS(),i=P.pend.findIndex(x=>x.id===id);if(i<0)return;const x=P.pend.splice(i,1)[0];dec('orchestrator',x.sym,'REJECTED',x.conf,'rejected by user');P.resolved.unshift({sym:x.sym,t:Date.now(),res:'rejected'})}
function applyCmd(c){
  const a=c.action,g=String(c.arg||'');
  if(a==='kill')killSwitch();
  else if(a==='stop'){S.on=false;dec('orchestrator','','STOP',null,'agents stopped by user (open paper positions stay open)')}
  else if(a==='start'){if(S.halt&&S.halt.kind!=='day'){dec('orchestrator','','ERROR',null,'start refused: clear the halt first');return}S.on=true;dec('orchestrator','','START',null,'agents started in '+(S.mode==='auto'?'paper autonomous':'paper human-approval')+' mode')}
  else if(a==='clear_halt'){if(S.halt){const k=S.halt.kind;S.halt=null;dec('risk','','HALT CLEARED',null,'halt ('+k+') cleared by user')}}
  else if(a==='mode'&&(g==='auto'||g==='approval')){S.mode=g;dec('orchestrator','','MODE',null,'mode set to '+(g==='auto'?'paper autonomous':'paper human approval'))}
  else if(a==='approve')approve(g);else if(a==='reject')reject(g);
  else if(a==='limit'){const m=g.match(/^(\w+)=([\d.]+)$/);if(m&&m[1] in LIMD&&+m[2]>0){S.lim[m[1]]=+m[2];dec('risk','','LIMIT CHANGED',null,m[1]+' set to '+m[2])}}
  else if(a==='reset'){const keep=S.cmdSeen,lim=S.lim;S=fresh();S.cmdSeen=keep;S.lim=lim;dec('orchestrator','','RESET',null,'paper account reset to $'+START_EQ)}
}
function readCmds(){
  if(!CMDDIR)return;
  try{execFileSync('git',['-C',CMDDIR,'fetch','--depth','1','origin','cmd'],{stdio:'ignore'});
    const raw=execFileSync('git',['-C',CMDDIR,'show','FETCH_HEAD:cmd.json'],{encoding:'utf8',stdio:['ignore','pipe','ignore']});
    const list=JSON.parse(raw);for(const c of list.filter(c=>c.id>S.cmdSeen).sort((a,b)=>a.id-b.id)){S.cmdSeen=c.id;applyCmd(c)}}catch(e){}}
/* ---------- one cycle ---------- */
function cycle(){
  const now=Date.now(),P=PS();
  const dk=new Date(now).toISOString().slice(0,10);
  if(P.day.d!==dk){P.day={d:dk,eq:equity()};if(S.halt&&S.halt.kind==='day'){S.halt=null;dec('risk','','RESUME',null,'new UTC day: daily loss halt cleared')}}
  const eq=equity();if(eq>P.peak)P.peak=eq;
  if(!S.on){return}
  if(!S.halt){
    const dd=(P.peak-eq)/P.peak*100;
    if(dd>=S.lim.dd)haltAll('dd','max drawdown '+dd.toFixed(1)+'% ≥ limit '+S.lim.dd+'%');
    else{const dl=(P.day.eq-eq)/P.day.eq*100;if(dl>=S.lim.dayloss){S.halt={kind:'day',reason:'daily loss '+dl.toFixed(1)+'% ≥ limit '+S.lim.dayloss+'%'};dec('risk','','HALT',null,S.halt.reason+' — new entries blocked until next UTC day',{equity:eq,dayStart:P.day.eq})}}}
  const F={};
  for(const s of SYMS){
    const f=feats(s);if(f)F[s]=f;
    const cand=!!f&&f.px!=null&&f.e20>f.e50&&f.px>f.e20&&f.rsi<75;
    if(cand!==!!S.cand[s]){S.cand[s]=cand;if(f)dec('scanner',s,cand?'CANDIDATE':'DROPPED',null,cand?'1h EMA20>EMA50, price above EMA20, RSI '+f.rsi.toFixed(0)+' < 75':'trend/RSI condition no longer met',f)}}
  for(const s of Object.keys(P.pos)){
    const p=P.pos[s],q=aprice(s);if(!q)continue;p.last=q.p;if(q.p>p.peak)p.peak=q.p;
    const hard=p.entry*(1-S.lim.stop/100),trail=p.peak*(1-S.lim.trail/100),f=F[s];let why=null;
    if(q.p<=hard)why='hard stop −'+S.lim.stop+'% from entry';else if(q.p<=trail)why='trailing stop −'+S.lim.trail+'% from peak';else if(f&&f.e20<f.e50)why='1h trend reversal (EMA20<EMA50)';
    if(why){dec('portfolio',s,'EXIT SIGNAL',null,why,{price:q.p,entry:p.entry,peak:p.peak});execSell(s,why)}}
  for(const s of SYMS){
    const f=F[s];if(!f||P.pos[s]||!S.cand[s]||S.lastBar[s]===f.barT||P.pend.some(x=>x.sym===s))continue;
    S.lastBar[s]=f.barT;
    let conf=0.4;const why=['1h EMA20>EMA50 (gap '+(f.gap*100).toFixed(2)+'%)','price above EMA20','RSI '+f.rsi.toFixed(0)];
    conf+=0.2*Math.min(1,f.gap/0.01);
    if(f.volx!=null&&f.volx>1.5){conf+=0.15;why.push('last 1h volume '+f.volx.toFixed(1)+'× 20-bar average')}
    conf+=0.15;why.push('funding not monitored on server');
    if(f.rsi>=45&&f.rsi<=65){conf+=0.1;why.push('RSI in 45–65 zone')}
    conf=Math.min(0.95,conf);
    if(conf*100<S.lim.minconf){dec('signal',s,'NO TRADE',conf,'confidence '+Math.round(conf*100)+'% below minimum '+S.lim.minconf+'%',f);continue}
    const prop={id:'P'+(++P.oid),sym:s,conf,why,notional:eq*S.lim.pos/100*conf};
    dec('signal',s,'PROPOSE BUY',conf,why.join('; '),{notional:Math.round(prop.notional),features:f});riskAndRoute(prop)}
  P.pend=P.pend.filter(x=>{if(now>x.exp){dec('orchestrator',x.sym,'EXPIRED',x.conf,'approval not given within 60 minutes');P.resolved.unshift({sym:x.sym,t:now,res:'expired'});return false}return true});
  S.stats.orchestrator.t=now}
function snapshot(){const P=PS(),now=Date.now();if(!P.eqh.length||now-P.eqh[P.eqh.length-1][0]>240000){P.eqh.push([now,equity()]);if(P.eqh.length>300)P.eqh.shift()}}
/* ---------- main ---------- */
export async function main(){
  const t0=Date.now();
  console.log('AXON agents start · state '+STATE);
  try{await loadBars()}catch(e){dec('orchestrator','','ERROR',null,'bars: '+e.message)}
  while(true){
    try{readCmds();await loadPrices();cycle();snapshot();save()}catch(e){dec('orchestrator','','ERROR',null,String(e&&e.message||e));save()}
    for(const m of tgq.splice(0))await tg(m);
    if(Date.now()-t0+TICK*1000>RUN_SECS*1000)break;
    await new Promise(r=>setTimeout(r,TICK*1000))}
  console.log('done · equity $'+equity().toFixed(2)+' · open '+Object.keys(PS().pos).length)}
export const _t={S:()=>S,setPX:p=>{PX=p},setBars:b=>{BARS=b},cycle,applyCmd,equity,aprice,riskCheck};
if(process.argv[1]&&process.argv[1].endsWith('run.mjs')&&!process.env.AXON_TEST)main();
