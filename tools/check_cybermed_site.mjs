// Offline logic and HTML-generation checks. No browser, network or local account required.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import vm from "node:vm";

const html = readFileSync(process.argv[2], "utf8");
const payload = html.match(/<script id="data" type="application\/json">([\s\S]*?)<\/script>/)[1];
const code = html.match(/<script>([\s\S]*?)<\/script>/)[1];
const isPublic = process.argv[3] === "--public";
if (isPublic) {
  assert(html.includes('href="/">← Democrit AB</a>'));
  assert.doesNotMatch(code, /recipient|data-page="mail"|data-act="import"|OPIVA|Nyhetsbrev/i);
  assert.match(code, /credentials:'omit'/);
  assert.match(code, /cybermed-reader\/archive\.json/);
  assert.match(html, /Content-Security-Policy/);
  assert(!html.includes("TEAM_SUBSCRIPTIONS_JSON")&&!html.includes('mailto:'));
  assert.match(code,/fetch\('\.\/subscriptions\.php'/);
  assert.match(html,/connect-src 'self' https:\/\/raw\.githubusercontent\.com/);
  assert.match(html,/data-act="team">Prenumerera/);
}
const listener = {}, nodes = {}, saved = {};
function element(key) {
  return nodes[key] ||= {
    textContent: key === "#data" ? payload : "", value: "", innerHTML: "",
    open: false, showModal(){ this.open = true; }, close(){ this.open = false; },
    classList:{toggle(){},remove(){}},
    addEventListener(type, cb){ listener[key+type]=cb; }
  };
}
const context = vm.createContext({
  document: {
    body:element('body'), querySelector:element, querySelectorAll:()=>[],
    addEventListener(type, cb){listener[type]=cb}
  },
  window:{scrollTo(){}}, location:{protocol:"file:"},
  localStorage:{getItem:k=>saved[k], setItem:(k,v)=>saved[k]=v},
  setTimeout(){}, clearTimeout(){}, FormData:class { getAll(){return ['renal','resp']} get(key){return key==='pace'?'monthly':null} }
});
const evaluate = src=>vm.runInContext(src, context, {timeout:5000});
evaluate(code);
const click = dataset=>listener.click({target:{closest:()=>({dataset})},preventDefault(){}});
const results = ()=>element("#content").innerHTML;
const dialog = ()=>element("#dialog").innerHTML;
const pmid = "43198583";
const count = evaluate("all.length");
assert.equal(count,evaluate("byId.size"));
assert(count>0);
if(evaluate("byId.get('43198583')?.summary")){
 click({read:pmid});
 assert.match(dialog(),/sciencedirect\.com/);
 assert.match(dialog(),/BMJ/);
 click({act:"close"});
 click({save:pmid});
 click({page:"saved"});
 assert.match(results(),/Oseltamivir/);
 click({save:pmid});
 assert.match(results(),/Inga sparade/);
}
assert(evaluate("matchesQuery({title:'Acute kidney injury',areas:[]},'njursvikt')"));
assert(evaluate("matchesQuery({title:'Continuous renal replacement therapy',areas:[]},'crrt')"));
assert(!evaluate("matchesQuery({title:'Taking samples',areas:[]},'aki')"));
assert(evaluate("matchesQuery({id:'12345678'},'https://pubmed.ncbi.nlm.nih.gov/12345678/')"));
assert(evaluate("matchesQuery({id:'1',related:['12345678']},'pmid: 12345678')"));
assert(evaluate("matchesQuery({doi:'10.1016/ab.cd'},'https://doi.org/10.1016/AB.CD')"));
assert.equal(evaluate("paperURL({id:'12345678'})"),'https://democrit.org/cybermed/#paper/12345678');
evaluate("location.protocol='https:';location.hash='#guidelines';globalThis.history={replaceState(a,b,url){location.hash=''}};followLink()");
assert(evaluate("location.hash==='#guidelines'&&tab==='guideline'"));
click({page:"home"});
assert(evaluate("!location.hash&&page==='home'"));
assert.equal(element("#searchBox").hidden,true);
assert.equal((element("#nav").innerHTML.match(/<button/g)||[]).length,3);
assert.match(element("#nav").innerHTML,/data-short="club"/);
assert.match(element("#footer").innerHTML,/data-page="sources"/);
assert.match(element("#footer").innerHTML,/data-act="admin"/);
assert.doesNotMatch(results(),/areaFilter|typeFilter|freeOnly|weekOnly|id="sort"/);
assert.match(results(),/Top picks/);
assert.equal((results().match(/class="entry"/g)||[]).length,3);
assert(!results().includes('data-read="'+evaluate("selectCovers()[0]?.id")+'"'));
click({short:"top"});
assert.equal(element("#searchBox").hidden,false);
assert.match(results(),/id="areaFilter"/);
assert(evaluate("tab==='top'"));
await listener.change({target:{id:"typeFilter",value:"review",dataset:{}}});
await listener.change({target:{id:"areaFilter",value:"renal",dataset:{}}});
assert(evaluate("area==='renal'&&tab==='review'"));
click({page:"home"});
evaluate("location.protocol='file:'");
click({short:"club"});
assert.match(results(),/Journal club/);
if(evaluate("weekly?.id")){
 assert.match(results(), /Veckans journal club/);
 assert.equal((results().match(/data-agenda=/g)||[]).length,1);
 assert.match(results(), /Practice changing\?/);
 assert(evaluate("agenda().includes(weekly.discussion)&&agenda().includes(paperURL(weekly.paper))"));
 assert(!results().includes('data-read="'+evaluate("weekly.id")+'" lang="en">'+evaluate("title(weekly.paper)")+'</button></h3>'));
}
click({act:'team'});
assert.match(dialog(),/democrit.org\/cybermed\/#team/);
assert.doesNotMatch(dialog(),/type="email"/);
click({act:'close'});
const requests=[],email='reader@example.test',token='1'.repeat(64),revision='123test';
const subscription={email,areas:['renal','resp'],full:['monthly'],cadence:'weekly',revision};
let reply={ok:true};
context.fetch=async (url,options)=>{
 assert.equal(url,'./subscriptions.php');
 assert.equal(options.credentials,'same-origin');
 assert.equal(options.referrerPolicy,'same-origin');
 assert.equal(options.method,'POST');
 assert.equal(options.mode,'same-origin');
 assert.equal(options.cache,'no-store');
 assert.equal(options.redirect,'error');
 assert.equal(options.headers['Content-Type'],'application/json');
 const body=JSON.parse(options.body);
 requests.push(body);
 const output=reply.ok&&body.action==='admin_list'?{ok:true,profiles:[subscription]}:reply;
 return {ok:!output.error,json:async()=>output};
};
context.AbortSignal=AbortSignal;
const route=hash=>{
 context.location.protocol='https:';
 context.location.hash=hash;
 return evaluate('followLink()');
};
const sendSelection=values=>evaluate('submitSubscription')({get:key=>values[key],getAll:key=>values[key]||[]});
await route('#team');
assert.match(dialog(),/Skicka bekräftelselänk/);
assert.match(dialog(),/value="full" checked/);
assert.match(dialog(),/name="full" value="weekly" checked/);
assert.match(dialog(),/id="topicOptions" hidden/);
assert.equal((dialog().match(/<details/g)||[]).length,3);
assert.equal((dialog().match(/name="area"/g)||[]).length,evaluate("Object.keys(names).length"));
click({act:'close'});
assert.equal(evaluate("location.hash"),'');
evaluate("teamDialog(new Set(['renal','resp']))");
assert.match(dialog(),/value="topics" checked/);
assert.match(dialog(),/value="renal" checked/);
assert.match(dialog(),/Varje fredag/);
await sendSelection({email,edition:'topics',area:[]});
assert.equal(requests.length,0);
const signup=sendSelection({email,edition:'topics',pace:'monthly',area:['renal','resp'],full:['weekly']});
await sendSelection({email,edition:'full',full:['weekly']}); // duplicate while request is in flight
await signup;
assert.equal(requests.length,1);
assert.deepEqual(requests.at(-1),{action:'request',email,full:[],areas:['renal','resp'],cadence:'monthly'});
assert.match(dialog(),/Kontrollera din inkorg/);
await route('#team');
await sendSelection({email,edition:'full',full:['daily','weekly'],area:['renal']});
assert.deepEqual(requests.at(-1),{action:'request',email,full:['daily','weekly'],areas:[],cadence:'weekly'});
await route('#confirm/'+token);
assert.equal(context.location.hash,'');
assert.equal(requests.length,2);
assert(!dialog().includes(token));
await click({sub:'activate'});
assert.deepEqual(requests.at(-1),{action:'confirm',token});
assert.match(dialog(),/Prenumerationen är aktiv/);
await route('#manage');
await sendSelection({email});
assert.deepEqual(requests.at(-1),{action:'manage',email});
reply={ok:true,profile:subscription,revision};
await route('#manage/'+token);
assert.deepEqual(requests.at(-1),{action:'open',token});
assert.match(dialog(),/value="both" checked/);
assert.match(dialog(),/value="monthly" checked/);
await sendSelection({edition:'both',full:['daily'],area:['resp'],pace:'monthly'});
assert.deepEqual(requests.at(-1),{action:'save',token,revision,full:['daily'],areas:['resp'],cadence:'monthly'});
await route('#manage/'+token);
click({sub:'stop'});
assert.match(dialog(),/Ja, avsluta/);
assert.equal(requests.at(-1).action,'open');
await click({sub:'stopNow'});
assert.deepEqual(requests.at(-1),{action:'stop',revision,token});
reply={ok:false,error:'expired'};
await route('#admin');
assert.match(dialog(),/Skicka inloggningslänk/);
assert(!dialog().includes(email));
reply={ok:true};
await click({sub:'login'});
assert.deepEqual(requests.at(-1),{action:'admin_request'});
await route('#admin/'+token);
assert.equal(context.location.hash,'');
assert.equal(requests.at(-1).action,'admin_request');
await click({sub:'login'});
assert.deepEqual(requests.at(-2),{action:'admin_login',token});
assert.deepEqual(requests.at(-1),{action:'admin_list'});
assert.match(dialog(),/Prenumeranter · 1/);
assert(dialog().includes(email));
click({sub:'add'});
const draft={edition:'topics',email:'another@example.test',pace:'monthly',area:['renal']};
await sendSelection(draft);
assert.equal(requests.at(-1).action,'admin_list');
await sendSelection({...draft,verified:'on'});
assert.deepEqual(requests.at(-2),{action:'admin_save',email:draft.email,areas:['renal'],full:[],cadence:'monthly',revision:''});
click({sub:'edit0'});
reply={ok:false,error:'conflict'};
await sendSelection({...draft,verified:'on'});
assert.deepEqual(requests.at(-1),{action:'admin_save',email,areas:['renal'],full:[],cadence:'monthly',revision});
assert.match(element('#subError').textContent,/ändrats/);
reply={ok:true};
click({sub:'stop'});
await click({sub:'stopNow'});
assert.deepEqual(requests.at(-2),{action:'admin_stop',email,revision});
await click({sub:'logout'});
assert.deepEqual(requests.at(-1),{action:'admin_logout'});
assert(!dialog().includes(email));
assert(!JSON.stringify(saved).includes("example.test"));
assert(!JSON.stringify(saved).includes(token));
const pending=route('#admin');
click({act:'close'});
listener['#dialogclose']();
await pending;
assert(!dialog().includes(email));
assert.equal(evaluate('subView'),null);
evaluate("location.protocol='file:'");
click({short:"guideline"});
assert(evaluate("tab==='guideline'"));
await listener.change({target:{id:"freeOnly",checked:true,dataset:{}}});
assert(evaluate("freeOnly&&tab==='guideline'"));
click({short:"week"});
assert(evaluate("!freeOnly&&weekOnly"));
click({area:"renal"});
assert.equal(element("#pageTitle").textContent,"Elimination / Dialys");
click({page:"archive"});
element("#query").value="42873070";
listener["#queryinput"]();
if(evaluate("byId.has('42873070')"))assert.match(results(),/ICRAKI/);
evaluate("article({id:'123456789',title:'Test',journal:'Test',kind:'other',areas:[],added:'2026-01-01'})");
assert.match(dialog(),/europepmc\.org\/article\/MED\/123456789/);
click({act:'close'});
assert(evaluate("Object.keys(names).every(k=>bundle.sources.some(s=>s.areas.includes(k)))"));
click({page:"sources"});
assert.match(results(),/ESICM/);
click({act:"profile"});
listener.submit({target:{id:"personal"},preventDefault(){}});
assert.equal(element("#pageTitle").textContent,"Mitt urval");
assert.match(dialog(),/Tidsperiod/);
assert.equal(evaluate("periodStart('2027-01-03',[1,'weeks'])"),'2026-12-28');
assert.equal(evaluate("periodStart('2028-03-31',[1,'months'])"),'2028-03-01');
assert.equal(evaluate("periodStart('2028-02-29',[1,'years'])"),'2027-03-01');
assert.equal(evaluate("periodStart('2026-12-27',[3,'months'])"),'2026-09-28');
assert(evaluate("!periodValue([0,'years']).length&&!periodValue([1,'__proto__']).length&&!periodValue([1.5,'weeks']).length"));
click({page:"home"});
assert.match(element("#feature").innerHTML,/Senaste veckan/);
click({act:'profile'});
element('#amount').value='2';
element('#unit').value='weeks';
listener.input({target:elementWithId('amount')});
function elementWithId(id){return Object.assign(element('#'+id),{id})}
assert(element('#recentTime').checked);
listener.submit({target:{id:"personal"},preventDefault(){}});
assert.equal(saved["cybermed.period"],'[2,"weeks"]');
assert.match(results(),/Senaste 2 veckor/);
assert.equal(element("#feature").innerHTML,"");
evaluate("applyArchive(archive)");
assert.equal(element("#feature").innerHTML,"");
assert.match(results(),/Senaste 2 veckor/);
assert.doesNotMatch(results(),/id="weekOnly"/);
assert(evaluate("profileMatch('2026-12-27')({areas:['renal'],added:'2026-12-14'})"));
assert(!evaluate("profileMatch('2026-12-27')({areas:['renal'],added:'2026-12-13'})"));
assert(!evaluate("profileMatch('2026-12-27')({areas:['obs'],added:'2026-12-14'})"));
assert(evaluate("profileMatch('2026-12-27')({areas:['renal']})")); // sources are undated
evaluate("profile=new Set()");
assert(evaluate("hasSelection()&&profileMatch('2026-12-27')({areas:[],added:'2026-12-27'})"));
assert(!evaluate("profileMatch('2026-12-28')({areas:[],added:'2026-12-14'})"));
element('#recentTime').checked=false;
listener.submit({target:{id:"personal"},preventDefault(){}});
assert.equal(saved['cybermed.period'],'[]');
if(!isPublic){
  click({page:"mail"});
  click({act:"new"});
  element('#email').value='example@example.test';
  element('#interval').value='monthly';
  element('#enabled').checked=false;
  listener.submit({target:{id:"recipient"},preventDefault(){}});
  assert.match(results(),/Pausad/);
  assert(!JSON.stringify(saved).includes("example.test"));
  click({preview:"0"});
  assert.match(dialog(),/Inget skickas/);
  click({act:"close"});
  click({remove:"0"});
  assert.doesNotMatch(results(),/example\.test/);
}
click({page:"archive"});
assert.throws(()=>evaluate("applyArchive({...archive,asOf:'1900-01-01'})"));
assert.throws(()=>evaluate("applyArchive({...archive,papers:[{...archive.papers[0],free:'javascript:bad'}]})"));
if(!isPublic){
  evaluate("preview({cadence:'daily',areas:Object.keys(names),enabled:false})");
  assert(dialog().includes(evaluate("fmt(archive.asOf)")));
  if(evaluate("archive.papers.some(p=>p.added===archive.asOf&&p.areas.length&&byId.has(p.id))"))
   assert.match(dialog(),/<article/);
  click({act:"close"});
}
assert.throws(()=>evaluate("applyArchive({...archive,blockedPmids:'x'})"));
evaluate("const tomorrow=new Date(Date.parse(allDates())+86400000).toISOString().slice(0,10);applyArchive({...archive,asOf:tomorrow,papers:[...archive.papers,{...archive.papers[0],id:'9000000001',kind:'rct',added:tomorrow,top:true,doi:'',title:'New priority'}]})");
// Daily entries join the index immediately, the cover stays put until the next issue.
assert(evaluate("byId.has('9000000001') && !selectCovers().some(p=>p.id==='9000000001')"));
assert.equal(evaluate("coverWeek('2026-12-28')"),"V. 53 · 2026");
assert.equal(evaluate("coverWeek('2027-01-04')"),"V. 1 · 2027");
assert.equal(evaluate("coverWeek('2029-12-31')"),"V. 1 · 2030");
for (const [title,topic] of Object.entries({'Influenza':'virus','Dialysis':'filter','Sepsis':'microbes','Cardiac arrest':'pulse','ARDS':'lungs','Isoflurane':'mask','Neurocritical':'neurons','Reading':'evidence'})) {
 const art=evaluate('coverArt({title:'+JSON.stringify(title+' <script>unsafe')+'})');
 assert(art.includes('data-theme="'+topic+'"'));
 assert(!/(unsafe|NaN|undefined|<script|onload=|href=)/i.test(art));
}
evaluate("const mockCover={monday:'2026-12-28',ids:['9000000001','43198583','42873070'],archived:['42873070']};applyArchive({...archive,edition:{...archive.edition,cover:mockCover}})");
assert.equal(evaluate("selectCovers()[0]?.id"),"9000000001");
click({page:"home"});
assert.match(element("#feature").innerHTML,/New priority/);
assert.match(element("#feature").innerHTML,/V. 53 · 2026/);
click({turn:'-1'});
assert.match(element("#feature").innerHTML,/Ur arkivet/);
assert.match(element("#feature").innerHTML,/data-theme="filter"/);
click({turn:'1'});
assert.match(element("#feature").innerHTML,/1 \/ 3/);
click({turn:'1'});
assert.match(element("#feature").innerHTML,/data-theme="virus"/);
assert.match(element("#feature").innerHTML,/2 \/ 3/);
evaluate("applyArchive({...archive,edition:{cover:{...mockCover,ids:['<script>unsafe']}}})");
assert(!element("#feature").innerHTML.includes('unsafe'));
assert.equal(evaluate("coverEdition()"),null);
evaluate("applyArchive({...archive,edition:{...bundle.archive.edition,cover:mockCover}})");
click({page:"archive"});
evaluate("applyArchive({...archive,blockedPmids:[...(archive.blockedPmids||[]),'43198583'],blockedDois:[...(archive.blockedDois||[]),bundle.picks.find(p=>p.id==='42873070').doi]})");
assert(!evaluate("byId.has('43198583')||byId.has('42873070')"));
assert.equal(evaluate("selectCovers().map(p=>p.id).join(',')"),'9000000001');
assert(!evaluate("weekly&&['43198583','42873070'].includes(weekly.id)"));
evaluate("applyArchive({...archive,blockedPmids:[],papers:[{...archive.papers[0],kind:'notice',id:'11111222',related:['43198583'],title:'<b>notice</b>'}]})");
assert(!evaluate("byId.get('43198583')?.summary"));
assert.match(results(),/&lt;b&gt;notice/);
console.log("Passed archive merge, navigation, filters, source links, local profile, notice precedence and escaping.", isPublic ? "Public reader." : "Recipient preview.", count,"distinct records.");
