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
let editing=false,baseline={},saving=false,revision=0,historyPage=0;
const span=s=>s<60?s.toFixed(1)+' 秒':(s>=3600?Math.floor(s/3600)+' 小时 ':'')+Math.floor(s%3600/60)+' 分 '+Math.floor(s%60)+' 秒';
let tab=0,data,logID,loading=false,disconnected='';
const tabs=['运行与排队','预约','历史'];
const labels={waiting:'等待前置',skipped:'已跳过',queued:'排队',running:'运行中',reserved:'预约',done:'完成',failed:'失败',cancelled:'已取消',stopped:'已中断'};
const reasons={'Launch retry delayed':'本地启动失败，两分钟后重试','Invalid launch spec':'启动文件无效，已跳过','Reservation conflict':'预计运行时间与预约冲突','Waiting for telemetry':'等待监控恢复','Exited before cancellation':'取消生效前已退出','Check supervisor':'监督进程异常，请人工核查','Borrowing disabled':'借入已关闭','Launch spec missing':'缺少启动文件，已跳过调度','Pending launch':'等待启动确认','Launching':'正在启动','Awaiting owner approval':'等待长任务借卡同意','Predecessor did not succeed':'前置任务未成功','Rechecking GPUs':'重新检查设备','Waiting for lending or capacity':'等待借用授权或空闲卡','Worker offline':'用户端离线','Waiting for own GPUs':'等待自有卡','Ready':'可启动','Owner request':'卡主请求归还','Owner demand':'卡主有任务','Owner reservation':'卡主预约','Owner disabled lending':'已关闭外借','Time limit':'达到时限','Cancelled':'取消任务'};
function button(text,fn){
 let b=node('button',text);b.onclick=async()=>{try{b.disabled=true;await fn()}catch(e){alert(e.message)}finally{b.disabled=false}};return b
}
function sharingStatus({workers,owners,cards,jobs,now,error},u){
 const w=workers[u],ids=owners[u];
 const running=jobs.filter(j=>j.state==='running');
 const remaining=Math.max(0,w.idle_minutes*60-w.idle_seconds);
 const states={unknown:'监控异常',offline:'离线，暂停外借',blocked:'禁止借出',busy:'未满足整组空闲',
  reserved:'预约限制外借',allocated:'已安排任务',cooldown:'卡主还需闲置 '+span(remaining),
  available:'可整组外借 '+(w.lendable||[]).length+' 张'};
 const status=states[w.availability]||'等待调度确认';
 const policy=w.lend==='auto'?'自动外借 · 卡主未使用满 '+w.idle_minutes+' 分钟后开放':w.lend?'整组空闲即外借':'已关闭外借';
 const detail=w.settings_error?'共享设置异常，已暂停借入和外借':w.online?policy+(w.next_reservation?' · 下次预约 '+date(w.next_reservation):'')+' · 借入'+(w.borrow?'开启':'关闭'):'Worker 未连接，无法确认共享设置';
 const loans=running.filter(j=>j.borrowed.some(i=>ids.includes(i))).map(j=>
    'GPU '+j.borrowed.filter(i=>ids.includes(i)).join(', ')+' 借给 '+j.user+(j.return_requested?'（已请求归还）':''));
 return {status,detail,loans,open:!error&&w.can_lend&&w.lendable?.length>0};
}
function offline(message){
 disconnected=message;
 $('notice').textContent='连接异常，已暂停显示旧状态 · '+message;
 $('sharingStatus').textContent='共享状态未知';
 $('approvalPanel').hidden=true;
 for(const k of ['cards','requests','jobs','hours','summary','hint','stamp'])$(k).replaceChildren();
}
function render(){
 if(disconnected)return offline(disconnected);
 const {owners,workers,now,jobs,user,cards,error}=data;
 $('me').textContent=user+'  ·  GPU '+owners[user].join(' / ');
 const warnings=Object.entries(workers).filter(([,w])=>w.online&&w.low_space).map(([u])=>u+' 的队列存储空间或可用文件数不足');
 if(error)warnings.unshift('暂停调度 · '+error);
 $('notice').textContent=warnings.join(' · ');
 $('stamp').textContent='更新于 '+new Date(now*1000).toLocaleTimeString()+'　·　物理 GPU 编号';
 $('cards').replaceChildren();
 for(const c of cards){
  const owner=Object.keys(owners).find(u=>owners[u].includes(c.id));
  const job=jobs.find(j=>j.state==='running'&&j.cards.includes(c.id));
  const reserved=jobs.some(j=>j.state==='reserved'&&j.start<=now&&j.end>now&&j.cards.includes(c.id));
  const status=error?'状态未知':job?(job.return_requested&&job.borrowed.includes(c.id)?'请求归还':owner===job.user?'自用':'借用'):c.busy?'队列外占用':reserved?'已预约':'空闲';
  let el=node('article');
  el.append(row(node('b','GPU '+c.id),node('span',status,'tag '+(error||job?.borrowed.includes(c.id)?'warn':!job?'neutral':''))),
    node('small',c.name.replace('NVIDIA ','')),node('p','卡主 · '+owner),
    node('p',job?job.user+' / '+job.name:c.busy?'检测到外部进程或负载':'—','dim'),
    row(node('strong',c.util+'%'),node('small',c.temp+' °C')),bar(c.used/c.total*100),
    node('small',(c.used/1024).toFixed(1)+' / '+(c.total/1024).toFixed(1)+' GiB 显存'));
  $('cards').append(el);
 }
 $('sharingStatus').replaceChildren();
 for(const u of Object.keys(owners)){
  const {status,detail,loans,open}=sharingStatus(data,u);
  const panel=node('section');
  panel.append(row(node('b',u+(u===user?'（我）':'')+' · GPU '+owners[u].join(' / ')),
    node('span',status,'tag '+(open?'':loans.length?'warn':'neutral'))),node('p',detail,'dim'));
  if(loans.length)panel.append(node('p',loans.join(' · ')));
  $('sharingStatus').append(panel);
 }
 $('tabs').replaceChildren(...tabs.map((t,i)=>{let b=button(t,()=>{tab=i;render()});b.className=i===tab?'selected':'';return b}));
 const active=jobs.filter(j=>['waiting','queued','running'].includes(j.state));
 const list=tab===0?active.sort((a,b)=>Number(b.state==='running')-Number(a.state==='running')):tab===1?jobs.filter(j=>j.state==='reserved'&&j.end>now):jobs.filter(j=>j.ended||j.state==='reserved'&&j.end<=now).reverse();
 $('summary').textContent=list.length+' 项';
 if(tab===2){
  const pages=Math.max(1,Math.ceil(data.history_count/100));
  const back=button('上一页',async()=>{historyPage=Math.max(0,data.page-1);await refresh()});
  const next=button('下一页',async()=>{historyPage=data.page+1;await refresh()});
  back.disabled=data.page===0;next.disabled=data.page+1>=pages;
  $('summary').replaceChildren(back,'　'+(data.page+1)+' / '+pages+'　',next);
 }
 $('jobs').replaceChildren();
 for(const j of list){
  const tr=node('tr');
  const cell=(s='')=>{let td=node('td',s);tr.append(td);return td};
  cell(j.name).append(node('div',j.id.slice(0,8)+' · '+({owned:'保护',spare:'空闲',borrow:'可借卡'}[j.mode]||'预约'),'dim'));
  cell(j.user);cell(j.cards.length?j.cards.join(', '):'申请 '+(j.minimum<j.count?j.minimum+'–':'')+j.count+' 张');
  const phase={pending:'待确认',launching:'启动中',uncertain:'需人工核查'}[j.phase];
  const state=cell(j.state==='running'&&phase?phase:j.cancel_requested&&!j.ended?'取消中':j.state==='reserved'&&j.end<=now?'已结束':labels[j.state]);
  state.append(node('div',j.state==='failed'?'退出码 '+j.code:
    (j.state==='waiting'?'前置 '+j.after.slice(0,8):reasons[j.reason])||'','dim'));
  if(!j.mode)cell(date(j.start)+' – '+date(j.end));
  else{
   const live=j.state==='running'&&j.started_at;
   const actual=j.actual_seconds??(live?Math.max(0,now-j.started_at):null);
   const t=cell((j.estimated_seconds?'预计 ':'旧时限 ')+span(j.minutes*60));
   if(actual!==null)t.append(node('div',(live?'已运行 ':'实际 ')+span(actual)+(actual>j.minutes*60?' · 超出预估':'')));
   else if(j.ended&&j.start&&j.code!=null&&!j.estimated_seconds)t.append(node('div','约 '+span(j.ended-j.start)));
   if(j.ended)t.append(node('small',date(j.finished_at||j.ended)));
  }
  const action=cell();
  if(j.user===user&&j.mode&&j.start)action.append(button('日志',async()=>{logID=j.id;$('logText').textContent=await api('logs',{id:j.id});$('logs').showModal()}));
  if(j.user===user&&tab!==2&&j.phase!=='uncertain')action.append(button('取消',()=>change('cancel',j.id,j.state==='running'?'确认人工终止运行中的整组进程？此操作无法撤销。':'取消该排队任务或预约？',j.state==='running')));
  if(j.state==='running'&&j.borrowed.some(i=>owners[user].includes(i)))action.append(button('请求归还',()=>change('recall',j.id,'发送归还请求？运行中的任务会继续。')));
  $('jobs').append(tr);
 }
 $('hint').textContent=list.length?'任务按运行状态和提交时间展示，实际启动顺序取决于归属、预约和空闲卡。':'暂无记录';
 const hours=Object.entries(data.hours);
 $('hours').replaceChildren();
 for(const [u,h] of hours){
  $('hours').append(row(node('p',u),node('b',h>0&&h<0.01?Math.round(h*3600)+' GPU 秒':h.toFixed(2)+' GPUh')),bar(h/Math.max(.001,...hours.map(x=>x[1]))*100));
 }
 const w=workers[user];
 $('policy').textContent='卡主优先。仅整组借出，单卡任务只用自有卡。超出门槛需逐项同意。禁止借出会阻止所有新借用，运行中的任务继续执行。';
 if(!editing&&!saving)showSettings(data.settings||w);
 if(w.settings_error||data.settings?.settings_error)$('saved').textContent=' 共享配置损坏，借入和外借已暂停，请检查配置文件';
 $('approvalPanel').hidden=!data.requests.length;
 $('requests').replaceChildren();
 for(const j of data.requests){
  $('requests').append(row(node('p',j.user+' · '+j.name+' · '+j.id.slice(0,8)+' · 借入 '+owners[user].length+' 张 · '+span(j.minutes*60)),
    button('同意本次借卡',()=>change('approve',j.id,'确认同意 '+j.name+' ('+j.id.slice(0,8)+') 借卡？'))));
 }
 if(!$('ids').options.length){
  let ids=owners[user];for(let arr of [ids,...ids.map(i=>[i])])$('ids').add(new Option(arr.join(', '),arr.join(',')));
 }
}
async function change(op,id,msg,confirm_running=false){if(disconnected||!confirm(msg))return;await api(op,{id,confirm_running});await refresh()}
async function refresh(){
 if(remote&&!sessionStorage.getItem('key'))return;
 if(loading)return;loading=true;
 const before=revision;
 try{const result=await api('status',{page:historyPage});
  if(before!==revision)return;
  disconnected='';
  data=result;render();
  if($('logs').open){
   try{$('logText').textContent=await api('logs',{id:logID})}
   catch(e){$('logText').textContent='日志读取失败 · '+e.message}
  }
 }catch(e){offline(e.message||'无法连接')}
 finally{loading=false}
}
function showSettings(w){
 baseline={lend:w.lend,borrow:!!w.borrow,idle_minutes:w.idle_minutes??data.workers[data.user].idle_minutes,
   long_minutes:w.long_minutes??data.workers[data.user].long_minutes};
 $('lend').value=w.lend==='auto'?'auto':w.lend?'on':'off';
 $('borrow').checked=!!w.borrow;
 for(const k of ['idle_minutes','long_minutes'])$(k).value=baseline[k];
}
$('sharing').oninput=()=>{editing=true;$('saved').textContent='未保存'};
$('sharing').onsubmit=async e=>{
 e.preventDefault();
 if(saving||!data)return;
 const v=$('lend').value;
 const form={lend:v==='auto'?v:v==='on',borrow:$('borrow').checked,
   idle_minutes:Number($('idle_minutes').value),long_minutes:Number($('long_minutes').value)};
 const patch=Object.fromEntries(Object.entries(form).filter(([k,x])=>x!==baseline[k]));
 if(!Object.keys(patch).length){editing=false;$('saved').textContent=' 没有更改';return}
 const controls=Array.from($('sharing').elements);
 saving=true;revision++;controls.forEach(el=>el.disabled=true);
 try{
  const saved=await api('sharing',{...patch,expected:baseline});
  data.settings=saved;
  showSettings(saved);
  $('saved').textContent=' 已保存，下次心跳生效';editing=false;
 }catch(err){alert(err.message)}
 finally{saving=false;revision++;controls.forEach(el=>el.disabled=false)}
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
 if(op==='submit'){a.count=Number(a.count);a.minimum=Number(a.minimum)||a.count}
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
