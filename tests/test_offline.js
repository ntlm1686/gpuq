const fs=require('fs'),assert=require('assert');
const src=fs.readFileSync('gpuq/app.js','utf8');
function element(){
 return {style:{},options:[1],children:[],append(...items){this.children.push(...items)},
  replaceChildren(...items){this.children=items;this.textContent=''}};
}
const els={};
const document={createElement:element,getElementById(id){return els[id]??=element()}};
const state={owners:{a:[0,1]},workers:{a:{online:true,lend:'auto',idle_minutes:30,long_minutes:360,
 availability:'available',lendable:[0,1],can_lend:true}},user:'a',jobs:[],hours:{a:0},cards:[],now:1,
 requests:[{id:'12345678',name:'long',user:'b',minutes:480}]};
let online=true;
async function fetch(url,params){
 const {op}=JSON.parse(params.body);
 if(!online||op==='logs')throw Error('offline');
 return {json:async()=>({data:state})};
}
const refresh=Function('document','fetch','location','sessionStorage',
 src.slice(0,src.indexOf("$('sharing').oninput"))+'return refresh;')(document,fetch,{}, {getItem(){}});
(async()=>{
 await refresh();
 assert.strictEqual(els.requests.children.length,1);
 online=false;await refresh();
 await els.tabs.children[1].onclick();
 assert(els.notice.textContent.includes('连接异常'));
 assert.strictEqual(els.approvalPanel.hidden,true);
 assert.strictEqual(els.requests.children.length,0);
 assert.strictEqual(els.sharingStatus.textContent,'共享状态未知');
 online=true;els.logs.open=true;
 await refresh();
 assert.strictEqual(els.notice.textContent,'');
 assert.strictEqual(els.approvalPanel.hidden,false);
 assert(els.logText.textContent.includes('日志读取失败'));
 state.workers.a.low_space=true;await refresh();
 assert(els.notice.textContent.includes('存储空间'));
 console.log('Disconnect, tab switch, reconnect, log error and low storage passed');
})().catch(e=>{console.error(e);process.exitCode=1});
