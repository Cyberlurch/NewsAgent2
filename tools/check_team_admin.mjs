// Exercise the script and authenticated local file round-trip without a browser.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { createHash, webcrypto } from "node:crypto";
import vm from "node:vm";

const html = readFileSync(process.argv[2], "utf8");
const js = html.match(/<script>([\s\S]*?)<\/script>/)[1];
const style = html.match(/<style>([\s\S]*?)<\/style>/)[1];
for(const content of [js,style]){
  const hash = createHash("sha256").update(content).digest("base64");
  assert(html.includes("'sha256-"+hash+"'"));
}
assert(!/localStorage|sessionStorage|fetch\(|XMLHttpRequest|sendBeacon|indexedDB|mailto:|https?:\/\/(?!github\.com)/i.test(html));
assert(html.includes("connect-src 'none'")&&html.includes("form-action 'none'"));
const nodes = {};
const radio = {value:"weekly"};
const area = {value:"resp"};
function el(id){
  return nodes[id] ||= {value:"",innerHTML:"",checked:false,hidden:false,textContent:"",
    querySelectorAll:selector=>selector==="input:checked"?[area]:[],focus(){},replaceChildren(){}};
}
const context=vm.createContext({
 document:{getElementById:el,querySelectorAll:()=>[radio],querySelector:()=>radio},
 window:{addEventListener(){}},confirm:()=>true,crypto:webcrypto,TextEncoder,TextDecoder,
 btoa,atob,setTimeout(){},clearTimeout(){}
});
const run=code=>vm.runInContext(code,context,{timeout:3000});
run(js);
assert(!el("confirmed").checked&&!el("enabled").checked&&el("enabled").disabled);
assert.equal(run("Object.keys(names).length"),22);
assert.equal(run("pack(roster)"),'{"version":2,"recipients":[]}');
assert(el("tree").innerHTML.includes("Elimination / Dialys"));
const submit=()=>el("profile").onsubmit({preventDefault(){}});
el("mail").value="sample@example.test";
submit();
assert.equal(run("roster.length"),1);
assert(!run("roster[0].enabled"));
run("edit(0)");
el("confirmed").checked=true;
el("profile").oninput({target:el("confirmed")});
assert(!el("enabled").disabled);
el("enabled").checked=true;
submit();
assert.equal(el("active").textContent,1);
el("list").onclick({target:{closest:()=>({dataset:{toggle:"0"}})}});
assert.equal(el("active").textContent,0);
run("edit(0)");
assert(el("confirmed").checked);
el("mail").value="another@example.test";
el("profile").oninput({target:el("mail")});
assert(!el("confirmed").checked&&el("enabled").disabled);
submit();
const packed=run("pack(roster)");
assert(!run("roster[0].confirmed"));
const obj=JSON.parse(packed), profile=obj.recipients[0];
function reject(value){
  context.input=value;
  assert.throws(()=>run("loadConfig(input)"));
}
reject(packed.replace('"version":2','"version":2,"version":2'));
reject(packed.replace('"version":2','"version":2.0'));
reject(packed.replace('"confirmed":false','"confirmed":false,"confirmed":true'));
reject(JSON.stringify({...obj,recipients:[profile,profile]}));
for(const invalid of [{email:"mailbox"},{areas:["unknown"]},{enabled:"true"},{confirmed:1},
                      {extra:"field"},{areas:[]},{cadence:"yearly"}]){
  reject(JSON.stringify({...obj,recipients:[{...profile,...invalid}]}));
}
const cipher=await run("seal(roster,'sample-only-passphrase')");
assert(!cipher.includes("example.test"));
context.cipher=cipher;
assert.equal(await run("unseal(cipher,'sample-only-passphrase').then(pack)"),packed);
await assert.rejects(run("unseal(cipher,'different-passphrase')"));
const damaged=JSON.parse(cipher);
damaged.data=(damaged.data[0]==="A"?"B":"A")+damaged.data.slice(1);
context.damaged=JSON.stringify(damaged);
await assert.rejects(run("unseal(damaged,'sample-only-passphrase')"));
run("edit(0)");
el('remove').onclick();
assert.equal(run("roster.length"),0);
console.log("Passed local roster, consent, validation, CSP and encrypted file checks.");
