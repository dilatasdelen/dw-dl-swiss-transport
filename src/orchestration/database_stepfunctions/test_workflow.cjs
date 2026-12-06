// Local ASL simulation with real JSONata expressions. No AWS requests.
const fs = require('fs');
const assert = require('assert');
const jsonata = require('jsonata');
const path = require('path');
const template = JSON.parse(fs.readFileSync(path.join(__dirname, 'definition.template.json'), 'utf8'));
function compileAll(value) {
  if (typeof value === 'string' && value.startsWith('{%')) jsonata(value.slice(2,-2).trim());
  else if (Array.isArray(value)) value.forEach(compileAll);
  else if (value && typeof value === 'object') Object.values(value).forEach(compileAll);
}
compileAll(template);
async function evaluate(value, variables, states) {
  if (typeof value === 'string' && value.startsWith('{%')) {
    const result = await jsonata(value.slice(2,-2).trim()).evaluate({}, {...variables, states});
    if (result === undefined) throw new Error('Undefined expression: '+value);
    return result;
  }
  if (Array.isArray(value)) return Promise.all(value.map(v=>evaluate(v,variables,states)));
  if (value && typeof value === 'object') {
    const result={};
    for(const [k,v] of Object.entries(value)) result[k]=await evaluate(v,variables,states);
    return result;
  }
  return value;
}
async function simulate(scenario={}) {
  const definition=JSON.parse(JSON.stringify(template));
  definition.States.Initialise.Assign.expectedEtag='"abc"';
  const variables={};const started=[];const stopped=[];const polls={};
  let stateName=definition.StartAt;
  for(let step=0;step<10000;step++) {
    const state=definition.States[stateName];assert(state,'Missing '+stateName);
    const input={start_bucket:scenario.start===undefined?2:scenario.start};
    let context={input,context:{State:{EnteredTime:new Date().toISOString()}}};
    let result;
    if(state.Type==='Task') {
      const args=await evaluate(state.Arguments,variables,context);
      try {
        const operation=state.Resource.split(':').slice(-2).join(':');
        if(operation==='glue:getJob') result={Job:{Command:{ScriptLocation:'s3://datavault-v2/scripts/postgresql/glue_load_persistence_bucket_v2.py'},GlueVersion:'5.0',NumberOfWorkers:scenario.changedWorkers?10:2,WorkerType:'G.1X',Timeout:20,MaxRetries:0,ExecutionProperty:{MaxConcurrentRuns:1},Connections:{Connections:['datavault-gold-postgres']},DefaultArguments:{'--CONNECTION_NAME':'datavault-gold-postgres','--BUCKET_ID':'0','--conf':'spark.sql.catalog.glue_catalog.glue.skip-name-validation=true','--enable-job-insights':'true'}}};
        else if(operation==='s3:headObject') result={ETag:scenario.changedScript?'"other"':'"abc"'};
        else if(operation==='glue:getJobRuns') result={JobRuns:scenario.otherRun?[{JobRunState:'RUNNING'}]:[]};
        else if(operation==='cloudwatch:getMetricData') {
          let free=16*1024**3;
          if(scenario.lowBefore) free=5.5*1024**3;
          if(scenario.lowRunning && variables.active) free=4*1024**3;
          const timestamp=new Date(Date.now()-(scenario.staleRunning && variables.active?1200000:0)).toISOString();
          result={MetricDataResults:[{Values:[free],Timestamps:[timestamp]}]};
        } else if(operation==='glue:startJobRun') {
          const bucket=Number(args.Arguments['--BUCKET_ID']);started.push(bucket);polls[bucket]=0;
          result={JobRunId:'jr_'+bucket};
        } else if(operation==='glue:getJobRun') {
          const bucket=Number(args.RunId.slice(3));polls[bucket]++;
          if(scenario.readError) throw Error('monitor API failed');
          const status=scenario.failureBucket===bucket?'FAILED':polls[bucket]===1?'RUNNING':'SUCCEEDED';
          result={JobRun:{JobRunState:status,ExecutionTime:scenario.slow?1200:200,
            CompletedOn:scenario.numericTimestamp?(Date.now()-180000)/1000:new Date(Date.now()-180000).toISOString()}};
        } else if(operation==='glue:batchStopJobRun') {stopped.push(...args.JobRunIds);result={};}
        else throw Error('Unexpected operation '+operation);
      } catch(error) {
        assert(state.Catch && state.Catch.length);
        const handler=state.Catch[0];
        if(handler.Assign) Object.assign(variables,await evaluate(handler.Assign,variables,{...context,errorOutput:{Error:error.message}}));
        stateName=handler.Next;continue;
      }
      context={...context,result};
    }
    if(state.Type==='Fail') return {state:stateName,started,stopped,variables};
    if(state.Type==='Choice') {
      let chosen=state.Default;
      for(const choice of state.Choices) {
        if(await evaluate(choice.Condition,variables,context)) {chosen=choice.Next;break;}
      }
      stateName=chosen;continue;
    }
    if(state.Assign) Object.assign(variables,await evaluate(state.Assign,variables,context));
    if(state.End) return {state:stateName,started,stopped,variables,output:await evaluate(state.Output,variables,context)};
    stateName=state.Next;
  }
  throw Error('Unbounded state loop');
}
(async()=>{
  const cases=[];
  let r=await simulate();assert.equal(r.state,'FinishedPendingSQL');assert.deepEqual(r.started,Array.from({length:30},(_,i)=>i+2));assert.equal(r.output.published_to_tableau,false);cases.push('normal 02..31 sequence');
  r=await simulate({failureBucket:3});assert.deepEqual(r.started,[2,3]);assert.equal(r.state,'StoppedForReview');cases.push('failure stops without retry');
  r=await simulate({lowBefore:true});assert.equal(r.started.length,0);cases.push('low storage prevents launch');
  r=await simulate({lowRunning:true});assert.deepEqual(r.stopped,['jr_2']);cases.push('low storage stops owned active job');
  r=await simulate({staleRunning:true});assert.deepEqual(r.stopped,['jr_2']);cases.push('stale telemetry stops active job');
  r=await simulate({readError:true});assert.deepEqual(r.stopped,['jr_2']);cases.push('monitor failure stops active job');
  r=await simulate({changedWorkers:true});assert.equal(r.started.length,0);cases.push('changed workers rejected');
  r=await simulate({changedScript:true});assert.equal(r.started.length,0);cases.push('changed script rejected');
  r=await simulate({otherRun:true});assert.equal(r.started.length,0);cases.push('other active job prevents launch');
  r=await simulate({start:1});assert.equal(r.started.length,0);cases.push('completed buckets protected');
  r=await simulate({slow:true});assert.equal(r.state,'BudgetReached');assert.equal(r.started.length,16);cases.push('runtime allowance stops sequence');
  r=await simulate({start:31,numericTimestamp:true});assert.equal(r.state,'FinishedPendingSQL');assert.deepEqual(r.started,[31]);cases.push('numeric SDK timestamp and explicit resume');
  console.log('Passed '+cases.length+' workflow simulations: '+cases.join('; '));
})().catch(error=>{console.error(error);process.exit(1)});
