const fs=require('fs'),assert=require('assert');
const src=fs.readFileSync('gpuq/app.js','utf8');
const els={sharing:{elements:[{}]},saved:{},lend:{},borrow:{},idle_minutes:{},long_minutes:{}};
const initial={lend:false,borrow:false,idle_minutes:30,long_minutes:360};
let persisted={...initial},calls=0;
async function api(op,{expected,...patch}){
 assert.deepStrictEqual(expected,persisted);
 persisted={...persisted,...patch};calls++;
 return persisted;
}
const bind=Function('$','api','alert','initial',
 'let editing=false,baseline={},saving=false,revision=0,data={};'+
 src.slice(src.indexOf('function showSettings'),src.indexOf("$('reserveBtn').onclick"))+'showSettings(initial);');
bind(k=>els[k],api,e=>{throw Error(e)},initial);
(async()=>{
 for(const v of ['on','off','off']){
  els.lend.value=v;els.sharing.oninput();
  const pending=els.sharing.onsubmit({preventDefault(){}});
  await els.sharing.onsubmit({preventDefault(){}});
  await pending;
  assert.strictEqual(persisted.lend,v==='on');
 }
 assert.strictEqual(calls,2);
 console.log('Rapid changes, double submit and unchanged form passed');
})().catch(e=>{console.error(e);process.exitCode=1});
