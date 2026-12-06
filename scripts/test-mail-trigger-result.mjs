import assert from 'node:assert/strict';
import fs from 'node:fs';
const adapter=fs.readFileSync(new URL('./mail-trigger-result.js',import.meta.url),'utf8');
const parse=new Function('result',adapter+'\nreturn JSON.parse(output);');
const event={fire:false,state:{cursor:{last_uid:114,uidvalidity:'1787300657'}}};
const ok={status:'completed',exitCode:0,aggregated:JSON.stringify(event)};
for (const r of [ok,{details:ok},{result:{details:ok}},{result:ok}]) assert.deepEqual(parse(r),event);
// A synthetic fired event must retain the batch and state untouched for the
// external summarizer; this does not claim to execute the live payload.
const fired={fire:true,batch:{batch_id:'synthetic-batch',topics:[{route_id:'synthetic'}]},state:{cursor:{last_uid:115,uidvalidity:'1787300657'}}};
const firedOk={status:'completed',exitCode:0,aggregated:JSON.stringify(fired)};
for (const r of [firedOk,{details:firedOk},{result:{details:firedOk}},{result:firedOk}]) assert.deepEqual(parse(r),fired);
for (const [value,expected] of [
 [{...ok,exitCode:7},/exit_7/],
 [{status:'failed',exitCode:null,timedOut:true,failureKind:'overall-timeout'},/exec_timeout/],
 [{status:'failed',exitCode:null,noOutputTimedOut:true},/exec_timeout/],
 [{status:'failed',exitCode:null,failureKind:'signal'},/exec_failed/],
 [{status:'running',sessionId:'test'},/exec_incomplete/],
 [{status:'completed',aggregated:ok.aggregated},/exit_missing/],
 [{...ok,exitCode:null},/exit_missing/],
 [{...ok,exitCode:'0'},/exit_missing/],
 [{...ok,isError:true},/exec_failed/],
 [{...ok,exitSignal:'SIGTERM'},/exec_failed/],
 [{...ok,aggregated:null},/output_missing/],
 [null,/contract_missing/],
]) assert.throws(()=>parse(value),expected);
console.log('20 adapter cases PASS (8 success envelopes, 12 fail-closed cases)');
