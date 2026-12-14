'use strict';
const $=id=>document.getElementById(id);
const remote=location.protocol==='https:';
if(!remote&&location.hash){sessionStorage.setItem('key',location.hash.slice(1));history.replaceState(null,'','/')}
async function api(op,params={}){
 const response=await fetch('/api',{method:'POST',headers:{Authorization:'Bearer '+sessionStorage.getItem('key'),'Content-Type':'application/json'},body:JSON.stringify({op,...params})});
 if(remote&&response.status===403)signOut();
 const result=await response.json();if(result.error)throw Error(result.error);return result.data;
}
const node=(tag,text='',cls='')=>{const el=document.createElement(tag);el.textContent=text;el.className=cls;return el};
function row(...items){let r=node('div','','row');r.append(...items);return r}
function bar(percent){let b=node('div','','bar'),i=node('i');i.style.width=Math.min(100,percent)+'%';b.append(i);return b}
const date=t=>new Date(t*1000).toLocaleString('zh-CN',{month:'numeric',day:'numeric',hour:'2-digit',minute:'2-digit'});
let tab=0,data,logID,loading=false;
const tabs=['运行与排队','预约','历史'];
const labels={waiting:'等待前置',skipped:'已跳过',queued:'排队',running:'运行中',reserved:'预约',done:'完成',failed:'失败',cancelled:'已取消',stopped:'已中断'};
const reasons={'Predecessor did not succeed':'前置任务未成功','Rechecking GPUs':'重新检查设备','Waiting for lending or capacity':'等待借用授权或空闲卡','Worker offline':'用户端离线','Waiting for own GPUs':'等待自有卡','Ready':'可启动','Owner request':'卡主请求归还','Owner demand':'卡主有任务','Owner reservation':'卡主预约','Owner disabled lending':'已关闭外借','Time limit':'达到时限','Cancelled':'取消任务'};
function button(text,fn){
 let b=node('button',text);b.onclick=async()=>{try{b.disabled=true;await fn()}catch(e){alert(e.message)}finally{b.disabled=false}};return b
}
function render(){
 const {owners,workers,now,jobs,user,cards,error}=data;
 $('me').textContent=user+'  ·  GPU '+owners[user].join(' / ');
 $('notice').textContent=error?'监控异常，暂停调度 · '+error:'';
 $('stamp').textContent='更新于 '+new Date(now*1000).toLocaleTimeString()+'　·　物理 GPU 编号';
 $('cards').replaceChildren();
 for(const c of cards){
  const owner=Object.keys(owners).find(u=>owners[u].includes(c.id));
  const job=jobs.find(j=>j.state==='running'&&j.cards.includes(c.id));
  const reserved=jobs.some(j=>j.state==='reserved'&&j.start<=now&&j.end>now&&j.cards.includes(c.id));
  const status=error?'状态未知':job?(job.stop?'归还中':owner===job.user?'自用':'借用'):c.busy?'队列外占用':reserved?'已预约':'空闲';
  let el=node('article');
  el.append(row(node('b','GPU '+c.id),node('span',status,'tag '+(error||job?.stop||job?.borrowed.includes(c.id)?'warn':!job?'neutral':''))),
    node('small',c.name.replace('NVIDIA ','')),node('p','卡主 · '+owner),
    node('p',job?job.user+' / '+job.name:c.busy?'检测到外部进程或负载':'—','dim'),
    row(node('strong',c.util+'%'),node('small',c.temp+' °C')),bar(c.used/c.total*100),
    node('small',(c.used/1024).toFixed(1)+' / '+(c.total/1024).toFixed(1)+' GiB 显存'));
  $('cards').append(el);
 }
 $('tabs').replaceChildren(...tabs.map((t,i)=>{let b=button(t,()=>{tab=i;render()});b.className=i===tab?'selected':'';return b}));
 const active=jobs.filter(j=>['waiting','queued','running'].includes(j.state));
 const list=tab===0?active.sort((a,b)=>Number(b.state==='running')-Number(a.state==='running')):tab===1?jobs.filter(j=>j.state==='reserved'&&j.end>now):jobs.filter(j=>j.ended||j.state==='reserved'&&j.end<=now).reverse();
 $('summary').textContent=list.length+' 项';
 $('jobs').replaceChildren();
 for(const j of list){
  const tr=node('tr');
  const cell=(s='')=>{let td=node('td',s);tr.append(td);return td};
  cell(j.name).append(node('div',j.id.slice(0,8)+' · '+({owned:'保护',spare:'空闲',borrow:'可借卡'}[j.mode]||'预约'),'dim'));
  cell(j.user);cell(j.cards.length?j.cards.join(', '):'申请 '+(j.minimum<j.count?j.minimum+'–':'')+j.count+' 张');
  const state=cell(j.stop&&!j.ended?'等待停止':j.state==='reserved'&&j.end<=now?'已结束':labels[j.state]);
  state.append(node('div',(j.state==='waiting'?'前置 '+j.after.slice(0,8):reasons[j.reason])||(j.state==='failed'?'退出码 '+j.code:''),'dim'));
  cell(j.ended?date(j.ended):j.stop?'归还 '+date(Math.min(j.stop,j.end)):['waiting','queued'].includes(j.state)?j.minutes+' 分钟':j.state==='reserved'?date(j.start)+' – '+date(j.end):'截止 '+date(Math.min(j.end,j.stop??Infinity)));
  const action=cell();
  if(j.user===user&&j.mode&&j.start)action.append(button('日志',async()=>{logID=j.id;$('logText').textContent=await api('logs',{id:j.id});$('logs').showModal()}));
  if(j.user===user&&tab!==2)action.append(button('取消',()=>change('cancel',j.id,'取消该任务或预约？运行中的任务将整组终止。')));
  if(j.state==='running'&&j.borrowed.some(i=>owners[user].includes(i)))action.append(button('归还',()=>change('recall',j.id,'请求归还？借用任务将整组停止。')));
  $('jobs').append(tr);
 }
 $('hint').textContent=list.length?'任务按运行状态和提交时间展示，实际启动顺序取决于归属、预约和空闲卡。':'暂无记录';
 let hours=Object.keys(owners).map(u=>[u,jobs.filter(j=>j.user===u&&j.mode&&j.start).reduce((n,j)=>n+Math.max(0,(j.ended||now)-Math.max(j.start,now-7*86400))*j.count/3600,0)]);
 $('hours').replaceChildren();
 for(const [u,h] of hours){
  const w=workers[u];
  $('hours').append(row(node('p',u+' · '+(w.online?(w.lend?'在线，外借开启':'在线，仅自用'):'离线')),node('b',h>0&&h<0.01?Math.round(h*3600)+' GPU 秒':h.toFixed(2)+' GPUh')),bar(h/Math.max(.001,...hours.map(x=>x[1]))*100));
 }
 $('policy').textContent='借卡上限 '+data.limit+' 分钟，卡主召回宽限 '+data.grace/60+' 分钟。空闲任务无宽限。';
 for(const k of ['lend','borrow'])$(k).checked=!!workers[user][k];
 if(!$('ids').options.length){
  let ids=owners[user];for(let arr of [ids,...ids.map(i=>[i])])$('ids').add(new Option(arr.join(', '),arr.join(',')));
 }
}
async function change(op,id,msg){if(!confirm(msg))return;await api(op,{id});await refresh()}
async function refresh(){
 if(remote&&!sessionStorage.getItem('key'))return;
 if(loading)return;loading=true;
 try{data=await api('status');render();if($('logs').open)$('logText').textContent=await api('logs',{id:logID})}
 catch(e){$('notice').textContent='连接异常 · '+e.message}finally{loading=false}
}
for(const k of ['lend','borrow'])$(k).onchange=async()=>{
 const enabled=$(k).checked;
 if(!confirm('确认'+(enabled?'开启':'关闭')+(k==='lend'?'空闲外借？关闭时会召回已借出的卡。':'借卡权限？'))){$(k).checked=!enabled;return}
 try{await api('sharing',{[k]:enabled});setTimeout(refresh,3500)}catch(e){alert(e.message)}
};
$('reserveBtn').onclick=()=>$('reserve').showModal();
$('submitBtn').onclick=()=>{
 $('jobForm').querySelector('details').open=false;
 const select=$('after');
 select.replaceChildren(new Option('无，立即排队',''));
 for(const j of (data?.jobs||[]).slice().reverse()){
  if(j.user===data.user&&j.mode&&['waiting','queued','running','done'].includes(j.state))
   select.add(new Option(j.id.slice(0,8)+' · '+j.name+' · '+labels[j.state],j.id));
 }
 $('submit').showModal();
};
document.querySelectorAll('[data-close]').forEach(b=>b.onclick=()=>b.closest('dialog').close());
for(const [id,op] of [['jobForm','submit'],['resForm','reserve']])$(id).onsubmit=async e=>{
 e.preventDefault();let f=e.target,a=Object.fromEntries(new FormData(f));a.minutes=Number(a.minutes);
 if(op==='submit'){a.count=Number(a.count);a.minimum=Number(a.minimum)||a.count;if(a.mode!=='owned'&&!confirm('接受借卡被收回时整组任务终止？'))return}
 else{a.cards=a.ids.split(',').map(Number);delete a.ids;a.start=Date.parse(a.start)/1000}
 let btn=f.querySelector('.primary');btn.disabled=true;
 try{await api(op,a);f.closest('dialog').close();f.querySelector('.error').textContent='';tab=op==='submit'?0:1;await refresh()}
 catch(e){f.querySelector('.error').textContent=e.message}finally{btn.disabled=false}
};
function showAccess(){
 const logged=!remote||!!sessionStorage.getItem('key');
 document.querySelector('main').hidden=!logged;
 $('access').hidden=logged;
 $('logout').hidden=!remote||!logged;
 if(!logged)$('me').textContent='未登录';
}
function signOut(){
 sessionStorage.removeItem('key');
 document.querySelectorAll('dialog[open]').forEach(d=>d.close());
 $('logText').textContent='';
 showAccess();
}
$('login').onsubmit=async e=>{
 e.preventDefault();
 try{
  const resp=await fetch('/login',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({code:$('code').value.trim()})});
  const body=await resp.json();
  if(!body.key)throw Error(body.error||'登录失败');
  sessionStorage.setItem('key',body.key);$('loginError').textContent='';
  showAccess();await refresh();
 }catch(err){$('loginError').textContent=err.message}
 finally{$('code').value=''}
};
$('logout').onclick=async()=>{
 try{await fetch('/logout',{method:'POST',headers:{Authorization:'Bearer '+sessionStorage.getItem('key')}})}
 finally{signOut();location.reload()}
};
showAccess();refresh();setInterval(refresh,4000);
