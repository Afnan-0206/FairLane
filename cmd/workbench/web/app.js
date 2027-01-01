"use strict";
const $ = id => document.getElementById(id);
const form = $("experiment-form");
const status = $("status");
const content = $("result-content");
const presets = {
  noisy: { a:[20,128,32,50], b:[60,1024,128,12], kv:4096, batch:16, admission:"break" },
  balanced: { a:[30,128,32,30], b:[30,128,32,30], kv:4096, batch:16, admission:"break" },
  mixed: { a:[40,128,64,25], b:[20,2048,128,100], kv:8192, batch:16, admission:"skip" }
};
const names = {
  fifo:["FIFO","Arrival order; no tenant-aware turn allocation."],
  "round-robin-upstream":["Round-robin · on pick","Turn advances when a tenant is selected."],
  "round-robin-idealized":["Round-robin · on dispatch","Turn advances only after successful admission."],
  vtc:["VTC","Virtual token counter; prompt ×1 and decode ×2 by default."]
};
let latest = null;
let running = false;

function elt(tag, text, className){
  const node = document.createElement(tag);
  if(text !== null && text !== undefined) node.textContent = String(text);
  if(className) node.className = className;
  return node;
}
const fmt = (n,digits=1) => Number.isFinite(n) ? n.toLocaleString(undefined,{maximumFractionDigits:digits}) : "—";
function tenant(id){return {requests:$(`${id}-requests`).valueAsNumber,prompt:$(`${id}-prompt`).valueAsNumber,decode:$(`${id}-decode`).valueAsNumber,interval_ms:$(`${id}-interval`).valueAsNumber};}
function config(){return {seed:$("seed").valueAsNumber,admission:$("admission").value,arrival:$("arrival").value,kv:$("kv").valueAsNumber,batch:$("batch").valueAsNumber,a:tenant("a"),b:tenant("b")};}
function clearPreset(){document.querySelectorAll(".preset").forEach(b=>{b.classList.remove("active");b.setAttribute("aria-pressed","false");});}
function markChanged(){if(latest){status.textContent="Configuration changed. Displayed results are from the previous run; run again to compare the new setup.";}}
form.addEventListener("input",()=>{clearPreset();$("form-error").hidden=true;markChanged();});
document.querySelectorAll(".preset").forEach(button=>button.addEventListener("click",()=>{
  if(running)return;
  const p=presets[button.dataset.preset];
  clearPreset();
  button.classList.add("active");button.setAttribute("aria-pressed","true");
  for(const id of ["a","b"]){["requests","prompt","decode","interval"].forEach((key,i)=>{$(`${id}-${key}`).value=p[id][i];});}
  $("kv").value=p.kv;$("batch").value=p.batch;$("admission").value=p.admission;$("arrival").value="poisson";
  $("form-error").hidden=true;markChanged();
}));

function policyLabel(p){return names[p.policy] || [p.policy,"Token-aware scheduling policy."];}
function appendMetric(grid,label,value){
  const item=elt("div",null,"run-metric");item.append(elt("span",label),elt("strong",value));grid.append(item);
}
function render(data){
  const policies=data.policies;
  if(!Array.isArray(policies)||policies.length!==4)throw Error("Comparison returned an unexpected policy list.");
  const cfg=data.experiment;
  $("run-summary").textContent=`SEED ${cfg.seed} · ${cfg.arrival.toUpperCase()} · ${cfg.admission.toUpperCase()} · KV ${cfg.kv} · BATCH ${cfg.batch}`;
  const chart=$("chart");chart.replaceChildren();const grid=$("policy-grid");grid.replaceChildren();
  const maxP95=Math.max(1,...policies.flatMap(p=>p.tenants.map(t=>Number.isFinite(t.ttft_p95_ms)?t.ttft_p95_ms:0)));
  for(const p of policies){
    const [label,description]=policyLabel(p);
    const row=elt("div",null,"chart-row");
    row.append(elt("strong",label));const pair=elt("div",null,"bar-pair");
    for(const t of p.tenants){
      const line=elt("div",null,`bar ${t.tenant==="A"?"a":"b"}-bar`);line.append(elt("span",t.tenant));
      if(Number.isFinite(t.ttft_p95_ms)){
        const meter=elt("meter");meter.min=0;meter.max=maxP95;meter.value=t.ttft_p95_ms;
        meter.setAttribute("aria-label",`${label}: tenant ${t.tenant} TTFT p95 ${fmt(t.ttft_p95_ms)} ms`);line.append(meter);
      }else{line.append(elt("span","Unavailable"));}
      line.append(elt("strong",Number.isFinite(t.ttft_p95_ms)?fmt(t.ttft_p95_ms)+" ms":"—"));pair.append(line);
    }
    row.append(pair);chart.append(row);
    const card=elt("article",null,"policy-card");
    const heading=elt("header",null,"policy-heading");heading.append(elt("h3",label),elt("p",description));card.append(heading);
    const metrics=elt("div",null,"run-metrics");
    appendMetric(metrics,"Completed / submitted",`${p.completed} / ${cfg.a.requests+cfg.b.requests}`);
    appendMetric(metrics,"Goodput (tokens/s)",fmt(p.goodput_tokens_sec));
    appendMetric(metrics,"Sliding Jain",fmt(p.sliding_jain,3));
    appendMetric(metrics,"Sliding max-min",p.ratio_unbounded?"Unbounded":fmt(p.sliding_ratio,2));
    card.append(metrics);
    const wrap=elt("div",null,"table-wrap");wrap.setAttribute("tabindex","0");wrap.setAttribute("role","region");wrap.setAttribute("aria-label",label+" tenant metrics");
    const table=elt("table");const th=elt("thead");const h=elt("tr");
    for(const label of ["Tenant","TTFT mean","TTFT p95","Latency mean","Raw tokens","Weighted","Weighted share"]){const cell=elt("th",label);cell.scope="col";h.append(cell);}
    th.append(h);const tb=elt("tbody");
    const weightedTotal=p.tenants.reduce((n,t)=>n+t.weighted_tokens,0);
    for(const t of p.tenants){const tr=elt("tr");const head=elt("th",t.tenant);head.scope="row";tr.append(head);
      for(const v of [t.ttft_mean_ms,t.ttft_p95_ms,t.latency_mean_ms])tr.append(elt("td",Number.isFinite(v)?fmt(v)+" ms":"—"));
      tr.append(elt("td",fmt(t.raw_tokens,0)),elt("td",fmt(t.weighted_tokens,0)),elt("td",weightedTotal>0?fmt(t.weighted_tokens/weightedTotal*100,1)+"%":"—"));tb.append(tr);
    }
    table.append(th,tb);wrap.append(table);card.append(wrap);
    card.append(elt("p",`Virtual time ${fmt(p.virtual_seconds,3)} s · ${p.rejected} rejected · ${fmt(p.raw_tokens,0)} completed raw tokens. — = unavailable.`,"caption"));
    grid.append(card);
  }
  content.hidden=false;
}
function browserRun(cfg,signal){
  return new Promise((resolve,reject)=>{
    let worker;
    try { worker=new Worker(new URL("./worker.js",document.baseURI)); }
    catch(err){reject(Error("WebAssembly worker unavailable: "+err.message));return;}
    const cleanup=()=>{signal.removeEventListener("abort",abort);worker.terminate();};
    const abort=()=>{cleanup();reject(new DOMException("Timed out","AbortError"));};
    if(signal.aborted){abort();return;}
    signal.addEventListener("abort",abort,{once:true});
    worker.onmessage=event=>{cleanup();event.data?.error?reject(Error(event.data.error)):resolve(event.data);};
    worker.onerror=()=>{cleanup();reject(Error("Unable to load the browser simulator. Refresh and retry."));};
    worker.postMessage(cfg);
  });
}
async function runExperiment(cfg,signal){
  if(document.documentElement.dataset.runtime==="wasm")return browserRun(cfg,signal);
  const response=await fetch("/api/compare",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify(cfg),signal});
  const data=await response.json();
  if(!response.ok)throw Error(data.error||"Comparison failed.");
  return data;
}
form.addEventListener("submit",async event=>{
  event.preventDefault();
  if(running||!form.reportValidity())return;
  const cfg=config();const error=$("form-error");
  error.hidden=true;
  for(const id of ["a","b"]){if(cfg[id].prompt+cfg[id].decode>cfg.kv){error.textContent=`Tenant ${id.toUpperCase()}: prompt and decode tokens must fit selected KV capacity.`;error.hidden=false;return;}}
  latest=null;content.hidden=true;running=true;$("run").disabled=true;
  const controls=form.querySelectorAll("input,select,.preset");controls.forEach(c=>c.disabled=true);
  status.classList.remove("error");status.textContent="Running the same trace through four policies…";
  const controller=new AbortController();const timeout=setTimeout(()=>controller.abort(),60000);
  try {
    const data=await runExperiment(cfg,controller.signal);
    render(data);latest=data;status.textContent="Comparison complete. These are single-seed simulator results, not GPU measurements.";
  } catch(err) {
    status.classList.add("error");status.textContent=err.name==="AbortError"?"The simulation timed out. Try a smaller workload.":("Unable to run comparison: "+err.message);
  } finally {clearTimeout(timeout);running=false;$("run").disabled=false;controls.forEach(c=>c.disabled=false);}
});
$("download").addEventListener("click",()=>{
  if(!latest)return;
  const link=elt("a");const url=URL.createObjectURL(new Blob([JSON.stringify(latest,null,2)+"\n"],{type:"application/json"}));link.href=url;link.download=`fairlane-seed-${latest.experiment.seed}.json`;link.click();setTimeout(()=>URL.revokeObjectURL(url),1000);
});
