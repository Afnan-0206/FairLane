"use strict";
let goReady;
const ready = new Promise(resolve => { goReady = resolve; });
self.fairlaneReady = goReady;
async function init(){
  importScripts("./wasm_exec.js");
  const go = new Go();
  const response = await fetch("./fairlane.wasm");
  if(!response.ok) throw Error("Simulator download failed (" + response.status + ").");
  const buffer = await response.arrayBuffer();
  const {instance} = await WebAssembly.instantiate(buffer,go.importObject);
  go.run(instance).catch(err => self.postMessage({error:"Simulator runtime stopped: " + err.message}));
  await ready;
}
const initialized = init();
self.onmessage = async event => {
  try {
    await initialized;
    const data=JSON.parse(self.fairlaneCompare(JSON.stringify(event.data)));
    self.postMessage(data);
  } catch(err) {
    self.postMessage({error:"Browser simulator could not run: " + err.message});
  }
};
