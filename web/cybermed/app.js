'use strict';
const $=s=>document.querySelector(s), $$=s=>Array.from(document.querySelectorAll(s));
// Email links use URL fragments only. Clear them before rendering or requesting the archive.
function subscriptionLink(){
 const hash=location.hash||'';
 if(!/^#(?:confirm|manage|admin|avsluta)\//.test(hash))return '';
 history.replaceState(null,'',location.pathname);
 return hash;
}
let initialLink=subscriptionLink();
const bundle=JSON.parse($('#data').textContent);
const names={'general-icu':'Allmän intensivvård',cns:'CNS / Smärta',resp:'Respiration',circ:'Cirkulation',renal:'Elimination / Dialys',nutrition:'Nutrition',access:'Kärlaccess',ethics:'Etik',donation:'Donation',infection:'Infektion / Koagulation','general-op':'Allmän anestesi',nora:'Uteanestesi',surgery:'Kirurgi / Urologi',obs:'Gyn / Obstetrik',ent:'ÖNH / Tand',ortho:'Ortopedi / Blockader',paeds:'Barn',transport:'Transport / Katastrof / Beredskap',acute:'Akutsjukvård',education:'Utbildning',research:'Forskning',documentation:'Dokumentation / Cosmic'};
const groups=[['IVA / UVE','pulse',Object.keys(names).slice(0,10)],['Operation','cross',Object.keys(names).slice(10,17)],['Klinikgemensamt','book',Object.keys(names).slice(17)]];
const kinds={rct:'RCT',guideline:'Riktlinje',review:'Översikt',consensus:'Konsensus',notice:'Publikationsnotis',other:'Artikel'};
const pages={home:'Översikt',archive:'Litteraturarkiv',sources:'Källor',saved:'Sparat'/* offline */,mail:'Nyhetsbrev'/* end offline */};
const paths={search:'M20 20l-5-5 M17 10a7 7 0 1 1-14 0 7 7 0 1 1 14 0',menu:'M3 5h18M3 12h18M3 19h18',down:'M6 9l6 6 6-6',close:'M5 5l14 14M19 5L5 19',book:'M12 6Q8 3 2 5v14q6-2 10 1 4-3 10-1V5q-6-2-10 1v14',cross:'M9 3h6v6h6v6h-6v6H9v-6H3V9h6z',pulse:'M2 12h5l3-9 4 18 3-9h5',bookmark:'M6 3h12a1 1 0 0 1 1 1v17l-7-5-7 5V4a1 1 0 0 1 1-1z',profile:'M3 7h3m4 0h11M3 17h11m4 0h3M10 7a2 2 0 1 1-4 0 2 2 0 1 1 4 0m8 10a2 2 0 1 1-4 0 2 2 0 1 1 4 0',grid:'M3 3h7v7H3zM14 3h7v7h-7zM3 14h7v7H3zM14 14h7v7h-7z'/* offline */,mail:'M2 5h20v14H2zM2 5l10 8L22 5'/* end offline */,star:'M12 2l3 6.4 7 1-5 5 1.2 7-6.2-3.3-6.2 3.3 1.2-7-5-5 7-1z',open:'M7 10V7a5 5 0 0 1 10 0M5 10h14v11H5zM12 14v3',check:'M4 13l5 5L20 6'};
const icon=k=>`<svg class="icon" viewBox="0 0 24 24" aria-hidden="true"><path d="${paths[k]}"/></svg>`;
const esc=v=>String(v??'').replace(/[<>"'&]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
function read(k){try{let v=JSON.parse(localStorage.getItem('cybermed.'+k));return Array.isArray(v)?v:[]}catch{return []}}
function persist(k,values){try{localStorage.setItem('cybermed.'+k,JSON.stringify([...values]));return true}catch{return false}}
let saved=new Set(read('saved')),profile=new Set(read('profile').filter(k=>Object.hasOwn(names,k)));
let page='home',area='',tab='',limit=16,order='recent',onlyMine=false,archive=bundle.archive,all=[],byId=new Map()/* offline */,recipients=[],edit=-1/* end offline */,timer;
const sid=p=>/^\d+$/.test(p.id)?'https://pubmed.ncbi.nlm.nih.gov/'+p.id+'/':p.free;
const fmt=d=>!d?'Datum saknas':d.length===4?d:new Date(d+'T12:00:00Z').toLocaleDateString('sv-SE',{day:'numeric',month:'short',year:'numeric',timeZone:'UTC'});
const link=(url,txt,cls='textlink')=>`<a href="${esc(url)}" target="_blank" rel="noopener noreferrer" class="${cls}">${txt}</a>`;
const norm=v=>String(v).normalize('NFD').replace(/\p{Diacritic}/gu,'').toLowerCase();
function notify(msg){const o=$('#toast');o.textContent=msg;o.hidden=false;clearTimeout(timer);timer=setTimeout(()=>o.hidden=true,3200)}
// Public links encode only published IDs. Keep profiles and queries local.
const portalURL='https://democrit.org/cybermed/';
const paperURL=p=>portalURL+'#paper/'+p.id;
const allDates=()=>archive.asOf>bundle.updated?archive.asOf:bundle.updated;
const age=(a,b)=>(Date.parse(a)-Date.parse(b))/86400000;
const inWeek=p=>age(allDates(),p.added)>=0&&age(allDates(),p.added)<7;
const units={weeks:['vecka','veckor'],months:['månad','månader'],years:['år','år']};
function periodValue([n,unit]){
 return Number.isInteger(n)&&n>=1&&n<=999&&typeof unit==='string'&&Object.hasOwn(units,unit)?[n,unit]:[];
}
let period=periodValue(read('period'));
const hasSelection=()=>profile.size>0||period.length>0;
// Compare civil dates, not elapsed local hours. The previous anniversary
// is exclusive. Clamp it to the last day of a shorter month first.
function periodStart(end,[n,unit]){
 const d=new Date(end+'T00:00:00Z');
 if(unit==='weeks')d.setUTCDate(d.getUTCDate()-7*n);
 else{
  const day=d.getUTCDate();
  d.setUTCMonth(d.getUTCMonth()-n*(unit==='years'?12:1),1);
  const last=new Date(Date.UTC(d.getUTCFullYear(),d.getUTCMonth()+1,0)).getUTCDate();
  d.setUTCDate(Math.min(day,last));
 }
 d.setUTCDate(d.getUTCDate()+1);
 return d.toISOString().slice(0,10);
}
function profileMatch(end=allDates()){
 const start=period.length?periodStart(end,period):'';
 return p=>(!profile.size||p.areas.some(k=>profile.has(k)))&&
  (!start||!p.added||(p.added>=start&&p.added<=end));
}
function periodLabel([n,unit]){
 return 'Senaste '+n+' '+units[unit][n===1?0:1];
}
const isGuide=p=>['guideline','consensus'].includes(p.kind);
const discussed=p=>p.refs?.length>=2||new Set(p.mentions||[]).size>=2;
let freeOnly=false,weekOnly=false,focusIndex=0,opened='';
function resolveID(id){
 return byId.get(id)||all.find(p=>p.related?.includes(id));
}
function openPaper(id,route=true){
 let p=resolveID(id);
 if(!p)return;
 opened=p.id;
 if(route&&location.protocol==='https:')history.replaceState(null,'','#paper/'+p.id);
 article(p);
}
function clearPaper(){
 if(location.protocol==='https:'&&(['#team','#admin','#manage','#avsluta'].includes(location.hash)||(opened&&location.hash.startsWith('#paper/'))))history.replaceState(null,'',location.pathname);
 opened='';
}
function followLink(){
 const hash=initialLink||subscriptionLink()||location.hash||'';
 initialLink='';
 if(/^#(?:confirm|manage|admin|avsluta)(?:\/|$)/.test(hash))return subscriptionRoute(hash);
 if(subView){$('#dialog').close();clearSubscription()}
 const id=hash.match(/^#paper\/([1-9]\d{0,9}|WHO-\d+)$/)?.[1];
 if(id){
  if(resolveID(id))openPaper(id,false);
  else if(/^[1-9]\d*$/.test(id)){
   opened=id;
   const blocked=archive.blockedPmids?.includes(id);
   modal('<h2 id="modalTitle">'+(blocked?'Publikationsstatus ändrad':'Artikeln finns inte i aktuellt arkiv')+'</h2><p>Kontrollera status och eventuella rättelser hos PubMed.</p><br>'+link('https://pubmed.ncbi.nlm.nih.gov/'+id+'/','PubMed · '+id),'article');
  }
  return;
 }
 if(hash==='#team'){teamDialog();return}
 if(hash==='#guidelines'||hash==='#week'||hash==='#archive'||hash==='#club'){
  visit('archive',true);weekOnly=hash==='#week';tab=hash==='#guidelines'?'guideline':hash==='#club'?'club':'';
  render();
 }
}
async function copyText(value,button){
 try{await navigator.clipboard.writeText(value);notify('Kopierat')}
 catch{
  const area=document.createElement('textarea');
  area.readOnly=true;area.value=value;area.className='field';
  area.setAttribute('aria-label','Kopiera manuellt');
  button.parentNode.after(area);area.select();
 }
}
// Use the last published issue, even if a browser has a different local date.
function coverEdition(){
 const c=archive.edition?.cover;
 if(!c||typeof c.monday!=='string'||!/^\d{4}-\d\d-\d\d$/.test(c.monday)||
   new Date(c.monday).getUTCDay()!==1||!Array.isArray(c.ids)||c.ids.length>3||
   !Array.isArray(c.archived)||c.archived.length>3||new Set(c.ids).size!==c.ids.length||
   !c.ids.every(k=>typeof k==='string'&&/^(?:[1-9]\d{0,9}|WHO-9789240127418)$/.test(k))||
   !c.archived.every(k=>c.ids.includes(k)))return null;
 return c;
}
function coverWeek(monday){
 const thursday=new Date(Date.parse(monday)+3*86400000);
 const year=thursday.getUTCFullYear();
 const week=Math.floor((thursday-Date.UTC(year,0,1))/604800000)+1;
 return 'V. '+week+' · '+year;
}
function selectCovers(){
 const c=coverEdition();
 if(c)return c.ids.map(k=>byId.get(k)).filter(p=>p?.top&&p.kind!=='notice');
 // Older portable indices predate the weekly edition.
 return all.filter(p=>p.top&&p.kind!=='notice'&&p.added<=allDates())
  .sort((a,b)=>b.added.localeCompare(a.added)||Number(!!b.cover)-Number(!!a.cover)||
               Number(discussed(b))-Number(discussed(a))||b.date.localeCompare(a.date)).slice(0,3);
}
// Match an entire identifier or an AND search of Swedish/English concepts.
const concepts=[
 ['njursvikt','njurskada','aki','acute kidney injury','kidney failure','renal failure'],
 ['crrt','ckrt','cvvh','cvvhdf','continuous renal replacement','continuous kidney replacement','kontinuerlig dialys'],
 ['hjartstopp','cardiac arrest','ohca','ihca'],['hlr','cpr','cardiopulmonary resuscitation'],
 ['andningssvikt','respiratory failure'],['sepsis','septic shock','septisk chock'],
 ['vatska','fluid','fluids','vatskebehandling'],['luftvag','airway'],
 ['intubation','intubering','intubated'],['avvanjning','weaning','extubation'],
 ['respirator','ventilator','ventilation','ventilated'],['blodning','bleeding','haemorrhage','hemorrhage'],
 ['sedering','sedation'],['delirium','konfusion'],['smarta','pain'],['anestesi','anaesthesia','anesthesia'],
 ['barn','children','child','paediatric','pediatric'],['chock','shock'],['nutrition','feeding'],
 ['iva','icu','intensive care','critical care','intensivvard'],['antibiotika','antibiotics','antibiotic'],
 ['transfusion','transfusions'],['dodsfall','mortalitet','mortality','death'],['riktlinjer','riktlinje','guideline','guidelines']
];
const aliases=new Map(concepts.flatMap(g=>g.map(term=>[term,g])));
const plain=v=>norm(v).replace(/[^a-z0-9]+/g,' ').trim();
const index=new WeakMap();
function searchable(p){
 if(!index.has(p)){
  const full=[p.title,p.trial,p.journal,p.doi,p.id,p.summary,p.name,p.desc,kinds[p.kind],...(p.related||[]), ...p.areas.map(k=>names[k])].join(' ');
  index.set(p,{raw:norm(full),words:' '+plain(full)+' '});
 }
 return index.get(p);
}
function matchesQuery(p,q){
 const id=q.match(/^(?:https?:\/\/pubmed\.ncbi\.nlm\.nih\.gov\/|pmid\s*:?\s*)?([1-9]\d{4,9})\/?(?:[?#].*)?$/i);
 if(id)return p.id===id[1]||p.related?.includes(id[1]);
 const doi=q.match(/^(?:https?:\/\/(?:dx\.)?doi\.org\/|doi\s*:?\s*)?(10\.\d{4,9}\/\S+)$/i);
 if(doi){
  try{return norm(p.doi||'')===norm(decodeURIComponent(doi[1]))}catch{return false}
 }
 const {raw,words}=searchable(p);
 return q.split(/\s+/).every(w=>{
  const group=aliases.get(w);
  if(!group)return raw.includes(w)||!!plain(w)&&words.includes(' '+plain(w)+' ');
  return group.some(term=>words.includes(' '+term+' '));
 });
}
const practiceLabels={guidance:'Jämför med lokalt PM',trial:'Granska studien',review:'Jämför underlagen',context:'För diskussion'};
let weekly=null;
function prepareEditorial(blocked){
 weekly=null;
 const ed=archive.edition||bundle.archive.edition;
 if(!ed||!ed.notes)return;
 const valid=s=>typeof s==='string'&&s.length>0&&s.length<=460&&!/[<>@\\\r\n]/.test(s);
 for(const p of all){
  if(p.kind==='notice'||!p.top)continue;
  const n=ed.notes[p.id];
  if(!n||typeof n.code!=='string'||!Object.hasOwn(practiceLabels,n.code)||!valid(n.why))continue;
  p.review={code:n.code,why:n.why};
  if(typeof n.also==='string'&&/^[1-9]\d{0,9}$/.test(n.also)&&!blocked.has(n.also)&&valid(n.guide)){
   p.review.prior=n.also;p.review.label=n.guide;
  }
 }
 const c=ed.club,p=byId.get(c?.id);
 if(!p?.review||!valid(c.question)||!valid(c.discussion)||!/^\d{4}-W\d\d$/.test(c.week)||!['current','archive'].includes(c.context))return;
 weekly={...c,paper:p};
 if(!p.discuss)p.discuss=c.discussion;
}
function actionNote(p,compact=false){
 const r=p.review;
 if(!r)return '';
 return compact?`<button class="practiceHint" data-read="${p.id}">${practiceLabels[r.code]} ↗</button>`:
  `<div class="practiceBox"><strong>Practice changing?</strong> · ${practiceLabels[r.code]}<p lang="en">${esc(r.why)}</p></div>`;
}
function priorLink(p){
 const r=p.review;
 if(!r?.prior)return '';
 const local=byId.get(r.prior);
 return local?'<button class="textlink" data-read="'+local.id+'">'+esc(r.label)+' ↗</button>':
  link('https://pubmed.ncbi.nlm.nih.gov/'+r.prior+'/',esc(r.label)+' ↗');
}
function weeklyBlock(){
 const c=weekly,p=c.paper,earlier=priorLink(p);
 return `<article class="weekly">
 <div class="clubFlag">${icon('book')} Veckans journal club <span>${esc(c.week.replace('-W',' · v. '))}${c.context==='archive'?' · Ur arkivet':''}</span></div>
 <h2 lang="en">${esc(c.question)}</h2>
 <button class="weeklyTitle" data-read="${p.id}" lang="en">${title(p)} ↗</button>
 <div class="meta">${esc(p.journal)} · ${fmt(p.date)}</div>
 ${p.summary?'<p lang="en">'+esc(p.summary)+'</p>':''}
 ${actionNote(p)}
 <div class="prior">${earlier?'Tidigare riktlinje · '+earlier:'Ingen matchad riktlinje. Ta gärna med ert lokala PM.'}</div>
 <div class="debate"><strong>Diskutera tillsammans</strong><p lang="en">${esc(c.discussion)}</p></div>
 <div class="tools"><button class="link" data-agenda="${p.id}">Kopiera mötesunderlag</button>${primary(p)} ${freeLink(p)} ${bookmark(p,true)}</div>
 </article>`;
}
function agenda(){
 const c=weekly,p=c.paper;
 return ['Cybermed · '+c.week,c.question,[p.trial,p.title].filter(Boolean).join(' · '),p.journal+' · '+fmt(p.date),p.summary,
 'Practice changing? '+p.review.why,p.review.prior?p.review.label+' · https://pubmed.ncbi.nlm.nih.gov/'+p.review.prior+'/':'Ta med lokalt PM.',
 'Diskutera · '+c.discussion,sid(p),paperURL(p)].filter(Boolean).join('\n\n');
}
// No subscriber data is stored in the reader, archive, query string or browser storage.
const frequencies={daily:'Vardagar',weekly:'Varje vecka',monthly:'Månadsvis'};
let subView=null,subTimer;
function clearSubscription(){
 clearTimeout(subTimer);
 subView=null;
 const d=$('#dialog');
 if(d.className==='subscription'&&!d.open){d.innerHTML='';d.removeAttribute?.('aria-busy')}
}
function subButton(action,label,cls='textlink'){
 return '<button class="'+cls+'" type="button" data-sub="'+action+'">'+label+'</button>';
}
function subScreen(title,body,actions={},submit=null){
 opened='';
 $('#dialog').removeAttribute?.('aria-busy');
 clearTimeout(subTimer);
 subTimer=setTimeout(()=>{
  $('#dialog').close();
  clearSubscription();
 },15*60*1000);
 subView={actions,submit};
 modal(`<h2 tabindex="-1" id="modalTitle">${title}</h2>${body}
 <p class="subError" id="subError" tabindex="-1" role="alert"></p>`,'subscription');
 $('#modalTitle')?.focus?.({preventScroll:true});
}
function subMessage(title,body){
 subScreen(title,'<p>'+body+'</p><div class="toolbar"><button class="btn" data-act="close">Stäng</button></div>');
}
function subError(message){
 const el=$('#subError');
 el.textContent=message;
 el.focus?.();
}
function subscriptionClick(action){
 if(subView&&!subView.busy&&Object.hasOwn(subView.actions,action))return subView.actions[action]();
}
function submitSubscription(data){
 if(subView&&!subView.busy)return subView.submit?.(data);
}
const subErrors={
 invalid:'Kontrollera e-postadress och val.',
 rate:'Vänta en stund innan du försöker igen.',
 conflict:'Uppgifterna har ändrats. Öppna prenumerationen igen för att se aktuella val.',
 unavailable:'Det gick inte att slutföra. Försök igen om en stund.'
};
async function subRequest(action,values,onSuccess){
 const view=subView;
 if(!view||view.busy)return;
 const dialog=$('#dialog');
 view.busy=true;
 $('#subError').textContent='';
 const controls=$$('.subscription button:not(.exit),.subscription input,.subscription select');
 controls.forEach(el=>el.disabled=true);
 dialog.setAttribute?.('aria-busy','true');
 let result;
 try{
  const response=await fetch('./subscriptions.php',{
   method:'POST',mode:'same-origin',credentials:'same-origin',cache:'no-store',redirect:'error',
   referrerPolicy:'same-origin',headers:{'Content-Type':'application/json'},
   body:JSON.stringify({action,...values}),signal:AbortSignal.timeout?.(20000)
  });
  result=await response.json();
  if(!response.ok&&result?.ok)throw Error();
 }catch{result={error:'unavailable'}}
 if(subView!==view||!dialog.open)return;
 view.busy=false;
 controls.forEach(el=>el.disabled=false);
 dialog.removeAttribute?.('aria-busy');
 if(result?.ok===true)return onSuccess(result);
 const code=result?.error;
 if(code==='expired'){
  if(action.startsWith('admin_'))return adminLogin();
  if(action==='unsubscribe')return stopDialog(true);
  return subScreen('Länken gäller inte längre','<p>Beställ en ny länk för att se dina val eller börja om med en ny prenumeration.</p><div class="toolbar"><button class="btn" data-act="manage">Hantera prenumeration</button><button class="textlink" data-act="team">Prenumerera</button></div>');
 }
 subError(Object.hasOwn(subErrors,code)?subErrors[code]:subErrors.unavailable);
}
const emailField='<label class="subLabel">E-postadress<input class="field" type="email" name="email" maxlength="254" required autocomplete="email" autocapitalize="none" spellcheck="false"></label>';
function subPrivacy(){
 return '<p class="note teamNotice">Democrit använder din e-postadress och dina val för utskicken. Du kan avsluta när som helst. Då tar vi bort adressen och dina val. '+link('/integritet.html','Integritet')+'</p>';
}
function teamDialog(choices=profile){
 if(location.protocol!=='https:')return subMessage('Prenumerera på Cybermed',link(portalURL+'#team','Öppna prenumerationen på democrit.org ↗'));
 editSubscription({email:'',full:['weekly'],areas:[...choices],cadence:'weekly'},'request');
}
function stopDialog(expired=false){
 if(location.protocol!=='https:')return subMessage('Avsluta prenumeration',link(portalURL+'#avsluta','Avsluta på democrit.org ↗'));
 subScreen(expired?'Länken gäller inte längre':'Avsluta prenumeration',`<p>${expired?'Om du fortfarande får brev kan du begära en ny länk här.':'Ange din e-postadress så skickar vi en personlig länk för att avsluta alla utskick från Cybermed.'}</p>
 <form id="subscription">${emailField}
 <div class="toolbar"><button class="btn">Skicka avslutningslänk</button>
 <button class="textlink" type="button" data-act="team">Prenumerera igen</button></div></form>`,
 {},data=>subRequest('request_stop',{email:data.get('email').trim()},()=>subScreen('Kontrollera din inkorg',
 '<p>Om du prenumererar får du ett mejl. Öppna länken och välj <strong>Ja, avsluta</strong>.</p><div class="toolbar"><button class="btn" data-act="close">Stäng</button><button class="textlink" data-act="team">Prenumerera igen</button></div>')));
}
function stopped(){
 subScreen('Prenumerationen är avslutad','<p>Du får inga fler utskick från Cybermed.</p><div class="toolbar"><button class="btn" data-act="team">Prenumerera igen</button><button class="textlink" data-act="close">Stäng</button></div>');
}
function confirmMailStop(token){
 // Link previews and scanners may open the URL. Only a deliberate confirmation can unsubscribe.
 subScreen('Avsluta alla utskick från Cybermed?',`<p>Det gäller både hela Cybermed och dina ämnesbrev. Du kan prenumerera igen när du vill.</p>
 <div class="toolbar">${subButton('stopNow','Ja, avsluta','btn danger')}<button class="textlink" data-act="close">Avbryt</button></div>`,
 {stopNow:()=>subRequest('unsubscribe',{token},stopped)});
}
function manageDialog(){
 if(location.protocol!=='https:')return subMessage('Hantera prenumeration',link(portalURL+'#manage','Öppna på democrit.org ↗'));
 subScreen('Hantera eller avsluta',`<p>Vi skickar en personlig länk där du kan ändra ämnen, välja hur ofta du vill få brev eller avsluta alla utskick.</p>
 <form id="subscription">${emailField}
 <div class="toolbar"><button class="btn">Skicka länk</button><button class="textlink" type="button" data-act="team">Ny prenumeration</button></div></form>`,
 {},data=>subRequest('manage',{email:data.get('email').trim()},()=>subMessage('Kontrollera din inkorg','Om adressen har en prenumeration får du en länk för att hantera den.')));
}
function editSubscription(row,action,token=''){
 const {email,full,areas,cadence,revision}=row;
 const admin=action==='admin_save',fresh=action==='request',existing=!!email;
 const mode=areas.length?(full.length&&!fresh?'both':'topics'):'full';
 const options=[['full','Hela Cybermed'],['topics','Valda ämnen']];
 if(!fresh)options.push(['both','Båda']);
 const title=admin?(existing?'Redigera prenumeration':'Lägg till prenumerant'):fresh?'Prenumerera på Cybermed':'Din prenumeration';
 const form=`<form id="subscription" autocomplete="off">
 ${existing?'<strong class="subAddress">'+esc(email)+'</strong>':admin?emailField.replace('autocomplete="email"','autocomplete="off"'):emailField}
 <fieldset class="period"><legend>Vad vill ${admin?'prenumeranten':'du'} få?</legend>
 ${options.map(([key,label])=>`<label><input type="radio" name="edition" value="${key}" ${mode===key?'checked':''}>${label}</label>`).join('')}</fieldset>
 <div id="standardOptions" ${mode==='topics'?'hidden':''}>
 <fieldset class="period"><legend>Hur ofta?</legend>
 ${Object.entries(frequencies).map(([key,label])=>`<label><input type="checkbox" name="full" value="${key}" ${full.includes(key)?'checked':''}>${label}</label>`).join('')}</fieldset></div>
 <div id="topicOptions" ${mode==='full'?'hidden':''}>
 <fieldset class="period"><legend>Hur ofta?</legend>
 ${Object.entries(frequencies).map(([key,label])=>`<label><input type="radio" name="pace" value="${key}" ${cadence===key?'checked':''}>${key==='weekly'?'Varje fredag':label}</label>`).join('')}
 <p class="note">Ett samlat brev när det finns nya artiklar inom dina ämnen.</p></fieldset>
 ${tree(new Set(areas))}</div>
 ${admin?'<label class="check teamNotice"><input type="checkbox" required name="verified"> Jag har bekräftat adressen och prenumerantens önskemål.</label>':subPrivacy()}
 <div class="toolbar subControls"><button class="btn">${fresh?'Skicka bekräftelselänk':'Spara'}</button>
 ${existing?subButton('stop','Avsluta alla utskick','textlink danger'):''}
 ${admin?subButton('back','Tillbaka'):''}</div></form>`;
 subScreen(title,(fresh?'<p>Cybermed kommer på engelska.</p><div class="subLinks"><button class="textlink" data-act="manage">Ändra prenumeration</button><button class="textlink" data-act="avsluta">Avsluta prenumeration</button></div>':'')+form,
 {back:adminAccess,stop:()=>confirmStop(row,admin,token)},data=>{
  const selected=data.get('edition'),topics=selected!=='full',regular=selected!=='topics';
  const config={full:regular?data.getAll('full'):[],areas:topics?data.getAll('area'):[],cadence:topics?data.get('pace'):'weekly'};
  if(regular&&!config.full.length)return subError('Välj minst en utgåva av Cybermed.');
  if(topics&&!config.areas.length)return subError('Välj minst ett ämne.');
  if(admin&&data.get('verified')!=='on')return subError('Bekräfta först prenumerantens önskemål.');
  if(admin||fresh)config.email=email||data.get('email').trim();
  if(action==='save')config.token=token;
  if(!fresh)config.revision=revision;
  return subRequest(action,config,()=>{
   if(admin)return adminAccess('Prenumerationen är sparad.');
   if(fresh)return subMessage('Kontrollera din inkorg','Följ länken i mejlet för att bekräfta prenumerationen. Om du redan prenumererar får du i stället en länk för att ändra dina val.');
   subMessage('Dina val är sparade','De nya inställningarna gäller från nästa utskick.');
  });
 });
}
function confirmStop(row,admin,token){
 const values=admin?{email:row.email,revision:row.revision}:{token,revision:row.revision};
 subScreen('Avsluta alla utskick?',`<p>Alla prenumerationer på Cybermed för <strong class="subAddress">${esc(row.email)}</strong> avslutas direkt.</p>
 <div class="toolbar">${subButton('stopNow','Ja, avsluta','btn danger')}${subButton('back','Avbryt')}</div>`,
 {back:()=>editSubscription(row,admin?'admin_save':'save',token),
  stopNow:()=>subRequest(admin?'admin_stop':'stop',values,()=>admin?adminAccess('Prenumerationen är avslutad.'):stopped())});
}
function subscriptionRoute(hash){
 if(hash==='#manage')return manageDialog();
 if(hash==='#admin')return adminAccess();
 if(hash==='#avsluta')return stopDialog();
 const match=hash.match(/^#(manage|confirm|admin|avsluta)\/([a-f0-9]{64})$/);
 if(!match&&hash.startsWith('#avsluta/'))return stopDialog(true);
 if(!match||location.protocol!=='https:')return subMessage('Länken är ogiltig','Öppna hela länken från mejlet.');
 const [,purpose,token]=match;
 if(purpose==='avsluta')return confirmMailStop(token);
 if(purpose==='manage'){
  subScreen('Din prenumeration','<p>Hämtar dina val …</p>');
  return subRequest('open',{token},data=>editSubscription({...data.profile,revision:data.revision},'save',token));
 }
 if(purpose==='admin')return subScreen('Redaktion',subButton('login','Logga in','btn'),
  {login:()=>subRequest('admin_login',{token},()=>adminAccess())});
 subScreen('Bekräfta prenumerationen','<p>Du får ditt första brev vid nästa utskick som matchar dina val.</p><div class="toolbar">'+subButton('activate','Bekräfta prenumeration','btn')+'</div>',
 {activate:()=>subRequest('confirm',{token},()=>subMessage('Prenumerationen är aktiv','Du kan när som helst ändra dina val eller avsluta prenumerationen.'))});
}
function adminLogin(){
 subScreen('Redaktion','<p>En personlig inloggningslänk skickas till redaktionens registrerade e-postadress.</p><div class="toolbar">'+subButton('login','Skicka inloggningslänk','btn')+'</div>',
 {login:()=>subRequest('admin_request',{},()=>subMessage('Kontrollera inkorgen','Öppna länken i mejlet för att logga in.'))});
}
function adminAccess(message=''){
 if(location.protocol!=='https:')return subMessage('Redaktion',link(portalURL+'#admin','Öppna på democrit.org ↗'));
 subScreen('Prenumeranter','<p>Hämtar prenumerationer …</p>');
 return subRequest('admin_list',{},({profiles})=>{
  const actions={
   add:()=>editSubscription({email:'',full:['weekly'],areas:[],cadence:'weekly',revision:''},'admin_save'),
   logout:()=>subRequest('admin_logout',{},()=>subMessage('Utloggad','Du är nu utloggad.'))
  };
  const rows=profiles.map((row,index)=>{
   const key='edit'+index;
   actions[key]=()=>editSubscription(row,'admin_save');
   const labels=[];
   if(row.full.length)labels.push('Hela Cybermed · '+row.full.map(k=>frequencies[k]).join(', '));
   if(row.areas.length)labels.push(frequencies[row.cadence]+' · '+row.areas.map(k=>names[k]).join(', '));
   return `<li><button type="button" data-sub="${key}"><span><strong>${esc(row.email)}</strong>
   <span class="note">${labels.map(esc).join('<br>')}</span></span><span class="textlink">Ändra</span></button></li>`;
  }).join('');
  subScreen('Prenumeranter · '+profiles.length,`${message?'<p role="status">'+esc(message)+'</p>':''}
   <div class="toolbar">${subButton('add','Lägg till','btn')}${subButton('logout','Logga ut')}</div>
   <label class="subLabel">Sök på adress eller ämne<input type="search" class="field" id="subSearch" autocomplete="off" spellcheck="false"></label>
   <ul id="subList">${rows}</ul><p class="note" id="subEmpty" ${rows?'hidden':''}>Inga prenumeranter.</p>`,actions);
 });
}
function filterProfiles(value){
 const query=norm(value.trim());
 const rows=$$('#subList li');
 rows.forEach(el=>el.hidden=!norm(el.textContent).includes(query));
 $('#subEmpty').hidden=rows.some(el=>!el.hidden);
}

function assemble(){
 const notices=archive.papers.filter(p=>p.kind==='notice');
 const blocked=new Set([...(archive.blockedPmids||[]),...notices.flatMap(p=>[p.id,...(p.related||[])])]);
 const withdrawnDOI=new Set([...(archive.blockedDois||[]),...notices.map(p=>p.doi?.toLowerCase()).filter(Boolean)]);
 const picks=bundle.picks.filter(p=>!blocked.has(p.id)&&!withdrawnDOI.has(p.doi.toLowerCase())).map(p=>{
  const original=archive.papers.find(r=>r.id===p.id);
  return {...p,mentions:original?.mentions,added:p.added>original?.added?p.added:(original?.added||p.added),related:original?.related,free:p.free||original?.free||''};
 });
 const ids=new Set(picks.map(p=>p.id)),dois=new Set(picks.map(p=>p.doi.toLowerCase()).filter(Boolean));
 all=[...picks,...archive.papers.filter(p=>p.kind==='notice'||(!blocked.has(p.id)&&!withdrawnDOI.has(p.doi.toLowerCase())&&!ids.has(p.id)&&!dois.has(p.doi.toLowerCase())&&!(p.id==='43191192'&&ids.has('43191224'))))];
 byId=new Map(all.map(p=>[p.id,p]));prepareEditorial(blocked);
}
function applyArchive(a){
 if(a?.version!==1||!/^\d{4}-\d\d-\d\d$/.test(a.asOf)||a.asOf<archive.asOf||!Array.isArray(a.papers)||!a.papers.length||a.papers.length>60000)throw Error();
 const papers=a.papers.map(p=>{
  if(!/^[1-9]\d{0,9}$/.test(p.id)||typeof p.id!=='string'||typeof p.title!=='string'||!p.title||typeof p.journal!=='string'||!Object.hasOwn(kinds,p.kind)||!Array.isArray(p.areas)||!p.areas.every(v=>Object.hasOwn(names,v))||
     !/^\d{4}-\d\d-\d\d$/.test(p.added)||p.added>a.asOf||!/^(\d{4}(-\d\d-\d\d)?)?$/.test(p.date)||typeof p.doi!=='string'||(p.doi&&!/^10\.\d{4,9}\/[-a-z0-9._;()/+:]{1,190}$/i.test(p.doi))||(p.free&&!/^https:\/\/pmc\.ncbi\.nlm\.nih\.gov\/articles\/PMC[1-9]\d*\/$/.test(p.free))||
     (p.related&&(!Array.isArray(p.related)||p.related.some(id=>!/^\d+$/.test(id)))))throw Error();
  return {id:p.id,title:p.title,journal:p.journal,areas:p.areas,date:p.date,added:p.added,kind:p.kind,doi:p.doi,free:p.kind==='notice'?'':p.free,top:p.kind!=='notice'&&p.top===true,related:p.related,mentions:Array.isArray(p.mentions)?p.mentions.filter(x=>['CCR','SSAI','ESICM','TBL','EAST'].includes(x)):[]};
 });
 if(new Set(papers.map(p=>p.id)).size!==papers.length)throw Error();
 const {blockedPmids=[],blockedDois=[]}=a;
 if(!Array.isArray(blockedPmids)||!Array.isArray(blockedDois)||
    blockedPmids.some(id=>typeof id!=='string'||!/^[1-9]\d{0,9}$/.test(id))||
    blockedDois.some(doi=>typeof doi!=='string'||!/^10\.\d{4,9}\/[-a-z0-9._;()/+:]{1,190}$/i.test(doi)))throw Error();
 archive={version:1,asOf:a.asOf,papers,edition:a.edition,blockedPmids,blockedDois:blockedDois.map(d=>d.toLowerCase())}; featureKey='';focusIndex=0;assemble();render();
 if(opened&&$('#dialog').open){const current=resolveID(opened);if(current)openPaper(current.id,false);else{$('#dialog').close();clearPaper();notify('Publikationen har ändrats eller tagits bort.')}}
}
function bookmark(p,wide=false){
 const active=saved.has(p.id),label=active?'Sparad':'Spara';
 return `<button class="bare save ${active?'active':''}" data-save="${p.id}" aria-pressed="${active}" aria-label="${active?'Ta bort från sparade':'Spara artikel'}">${icon('bookmark')}${wide?label:''}</button>`;
}
function meta(p){return `<div class="meta"><span class="badge ${p.kind}">${kinds[p.kind]}</span> ${esc(p.journal)} <span class="dot"></span> ${p.date?.length===4?'Tryckår '+p.date+' · tillagd '+fmt(p.added):fmt(p.date)} ${p.free?'<span class="open">'+icon('open')+' Fri tillgång</span>':''}</div>`}
function tags(p){return `<div class="tags">${p.areas.slice(0,4).map(k=>`<button class="tag" data-area="${k}">${names[k]}</button>`).join('')}</div>`}
function primary(p){return link(sid(p),p.id.startsWith('WHO')?'WHO':'PubMed')+(p.doi?' '+link('https://doi.org/'+p.doi,'DOI'):'')}
function freeLink(p){return p.free?link(p.free,icon('open')+(['41869847','41869844'].includes(p.id)?'Rekommendationer':'Fri fulltext'),'link'):''}
function title(p){return (p.trial?esc(p.trial)+' · ':'')+esc(p.title)}
function entry(p){
 return `<article class="entry">${bookmark(p)}${meta(p)}<h3><button data-read="${p.id}" lang="en">${title(p)}</button></h3>
 ${p.summary?`<p lang="en">${esc(p.summary)}</p>`:''}${actionNote(p,true)}<div class="foot">${tags(p)}<div class="row">${primary(p)}${p.free?freeLink(p):''}</div></div></article>`;
}
function modal(markup,cls=''){
 let d=$('#dialog');d.className=cls;d.innerHTML=`<button class="bare exit" aria-label="Stäng" data-act="close">${icon('close')}</button>${markup}`;
 if(!d.open)d.showModal();d.scrollTop=0;
 if(cls!=='subscription')clearSubscription();
}
function article(p){
 if(!p)return;
 const pair=p.review?.prior===p.also?null:byId.get(p.also);
 modal(`<h2 id="modalTitle" lang="en">${title(p)}</h2>${meta(p)}
 ${p.summary?`<h3>Bottom line</h3><p lang="en">${esc(p.summary)}</p>`:'<p>Arkivpost från Cybermed. Läs sammanfattningen och kontrollera aktuell publikationsstatus i PubMed.</p>'}
 ${actionNote(p)}
 ${p.review?.prior?'<div class="prior">Tidigare riktlinje · '+priorLink(p)+'</div>':''}
 ${p.discuss?'<section class="discussion"><strong>Journal club</strong><p>'+esc(p.discuss)+'</p></section>':''}
 ${tags(p)}<div class="row">${p.free?freeLink(p):''} ${primary(p)}${!p.free&&p.kind!=='notice'&&/^\d+$/.test(p.id)?link('https://europepmc.org/article/MED/'+p.id,'Sök fulltext i Europe PMC'):''}${bookmark(p,true)}</div>
 <div class="tools"><button class="textlink" data-copy="${p.id}">Kopiera länk</button><button class="textlink" data-cite="${p.id}">Kopiera referens</button>${p.discuss?'<button class="textlink" data-club="'+p.id+'">Kopiera diskussionsfråga</button>':''}</div>
 ${pair?'<h3>Läs tillsammans med</h3><button data-read="'+pair.id+'" class="textlink" lang="en">'+title(pair)+' ↗</button>':''}
 ${p.refs?.length?`<h3>${p.id==='43191224'?'Samma riktlinje':'Också uppmärksammad av'}</h3><ul>${p.refs.map(([n,u])=>'<li>'+link(u,esc(n))+'</li>').join('')}</ul>`:''}
 ${p.mentions?.length?'<h3>Registrerad hos</h3>'+esc(p.mentions.join(' · ')):''}
 ${p.related?.length?`<h3>${p.kind==='notice'?'Berörda publikationer':'Samma titel i tidskriften'}</h3>${p.related.map(id=>link('https://pubmed.ncbi.nlm.nih.gov/'+id+'/','PMID '+esc(id))).join(' · ')}`:''}
 <div class="note">${p.id.startsWith('WHO')?'ISBN 9789240127418':'PMID '+p.id}${p.doi?' · DOI '+esc(p.doi):''}<br>${p.summary?(p.top?'Redaktionellt urval':'Ämnesfördjupning'):'Arkiverad'} ${fmt(p.summary?bundle.updated:p.added)}</div>`,'article');
}
/* COVER_ART */
let featureKey='';
function feature(p,covers){
 const c=coverEdition();
 const pos=covers.indexOf(p);
 const tip=(c?c.archived.includes(p.id):age(allDates(),p.added)>=31)?'Ur arkivet':'I fokus';
 return `<article class="hero" aria-label="Veckans urval">${coverArt(p,c?Math.floor(Date.parse(c.monday)/604800000)+pos:0)}<div class="heroBody">
 <div class="overline">${icon('star')} ${tip}${c?' <span class="dot"></span> <span class="stamp">'+coverWeek(c.monday)+'</span>':''}</div>
 <h2 lang="en">${esc(p.question||p.title)}</h2>${p.summary?'<p lang="en">'+esc(p.summary)+'</p>':''}
 <div class="meta">${p.trial?'<strong>'+esc(p.trial)+'</strong> · ':''}${esc(p.journal)} · ${fmt(p.date)} · ${kinds[p.kind]}</div>
 <div class="row">${weekly?.id===p.id?'<button class="link" data-short="club">Veckans journal club →</button>':'<button class="link" data-read="'+p.id+'">Läs artikeln →</button>'}${bookmark(p,true)}</div></div>
 ${covers.length>1?`<div class="coverNav"><button aria-label="Föregående utvalda artikel" data-turn="-1">←</button><span aria-live="polite">${pos+1} / ${covers.length}</span><button aria-label="Nästa utvalda artikel" data-turn="1">→</button></div>`:''}</article>`;
}
function navigation(){
 const club=tab==='club'&&page==='archive';
 const nav=`<button data-page="home" class="${page==='home'?'active':''}">Översikt</button>
 <button data-page="archive" class="${page==='archive'&&!club?'active':''}">Arkiv</button>
 <button data-short="club" class="${club?'active':''}">Journal club</button>`;
 $('#nav').innerHTML=nav;
 $('#mobnav').innerHTML='<button data-act="menu" aria-label="Stäng meny">'+icon('close')+'</button>'+nav+'<button data-page="saved">Sparat</button><button data-act="profile">Mitt urval</button>';
 $('#saves').innerHTML=icon('bookmark')+`<span>${[...saved].filter(id=>byId.has(id)).length||''}</span>`;
 $('#saves').classList.toggle('active',page==='saved');
 /* offline */$('#subscribe').innerHTML=icon('mail')+'Nyhetsbrev';/* end offline */$('#searchIcon').innerHTML=icon('search');$('#hamburger').innerHTML=icon('menu');
}
function overview(hero){
 const picks=all.filter(p=>p.top&&p!==hero).sort((a,b)=>b.added.localeCompare(a.added)||b.date.localeCompare(a.date)).slice(0,3);
 $('#content').innerHTML=`${picks.length?'<h2>Top picks</h2>':''}
 ${picks.map(p=>`<article class="entry">${bookmark(p)}${meta(p)}
 <h3 lang="en"><button data-read="${p.id}">${title(p)}</button></h3>
 ${p.summary?`<p lang="en">${esc(p.summary)}</p>`:''}</article>`).join('')}
 <button class="link more" data-short="top">Visa alla top picks →</button>`;
}
function filters(types){
 const active=[area&&names[area],onlyMine&&'Mitt urval',tab&&types[tab],weekOnly&&'Senaste veckan',freeOnly&&'Fri tillgång'].filter(Boolean);
 const options=(set,v)=>Object.entries(set).map(([k,t])=>`<option value="${k}" ${k===v?'selected':''}>${esc(t)}</option>`).join('');
 return `<details class="filters" ${$('#filters')?.open?'open':''} id="filters">
 <summary>${icon('profile')} ${active.join(' · ')||'Filtrera och sortera'} ${icon('down')}</summary>
 <div class="fields">
 <label>Ämne<select id="areaFilter">${options({'':'Alla ämnen'},area)}${groups.map(([label,ic,ks])=>`<optgroup label="${label}">${options(Object.fromEntries(ks.map(k=>[k,names[k]])),area)}</optgroup>`).join('')}</select></label>
 <label>Typ<select id="typeFilter">${options(types,tab)}</select></label>
 <label>Sortering<select id="sort">${options({recent:'Senast publicerat',added:'Senast tillagt',journal:'Tidskrift A–Ö'},order)}</select></label>
 </div><div class="toggles"><label><input type="checkbox" id="freeOnly" ${freeOnly?'checked':''}> Fri tillgång</label>
 ${onlyMine&&period.length?'':'<label><input type="checkbox" id="weekOnly" '+(weekOnly?'checked':'')+'> Tillagt senaste 7 dagarna</label>'}
 <button class="textlink" data-page="${page}">Rensa filter</button></div></details>`;
}
function match(p){
 if(area&&!p.areas.includes(area))return false;
 let q=norm($('#query').value.trim());if(!q)return true;
 return matchesQuery(p,q);
}
function render(){
 navigation();
 const query=$('#query').value.trim(),today=allDates();
 const mine=onlyMine?profileMatch(today):()=>true,dated=onlyMine&&period.length>0;
 const spotlight=page==='home'&&!area&&!query&&!onlyMine;
 document.body.classList.toggle('overview',spotlight);
 $('#searchBox').hidden=spotlight/* offline */||page==='mail'/* end offline */;
 $('#query').placeholder=page==='sources'?'Sök källa eller område':'Sök artikel, tidskrift, PMID eller DOI';
 $('#eyebrow').textContent=/* offline */page==='mail'?'OPIVA · HSH':/* end offline */(page==='sources'?'Källförteckning':(page==='home'&&!query?'Kliniskt urval · '+fmt(today):'Urval t.o.m. '+fmt(today)));
 $('#pageTitle').textContent=/* offline */page==='mail'?pages.mail:/* end offline */onlyMine?'Mitt urval':area?names[area]:page==='home'&&!query?'Klinisk översikt':query?'Sökresultat':pages[page];
 const covers=spotlight&&!tab&&!freeOnly?selectCovers():[];
 const hero=covers.length?covers[focusIndex%covers.length]:null;
 const marker=(hero?.id||'-')+':'+(hero&&saved.has(hero.id))+':'+[...profile,...period].join(',');
 if(spotlight&&!tab&&!freeOnly){
  if(marker!==featureKey){$('#feature').innerHTML=(hero?feature(hero,covers):'')+'<button class="textlink latest" data-short="week">Senaste veckan →</button>';featureKey=marker}
 }else if(featureKey||$('#feature').innerHTML){$('#feature').innerHTML='';featureKey=''}
 $('#footer').innerHTML=`<div>Cybermed · Arkiv till ${fmt(archive.asOf)}</div>
 <button class="textlink" data-act="manage">Ändra prenumeration</button><button class="textlink" data-act="avsluta">Avsluta prenumeration</button><button class="textlink" data-page="sources">Källor</button><button class="textlink" data-act="method">Så görs urvalet</button><button class="textlink" data-act="admin">Admin</button><button class="textlink" data-act="import">Läs in arkivfil</button><input type="file" id="file" accept=".json,application/json" hidden>`;
 if(spotlight)return overview(hero);
/* offline */ if(page==='mail')return mail();
/* end offline */ if(page==='sources'){
  let sources=bundle.sources.filter(p=>match(p)&&mine(p));
  $('#content').innerHTML=`<p>${sources.length} källor för riktlinjer, litteraturbevakning och fortbildning. Listan innehåller även källor som granskas manuellt.</p><div class="sourcegrid">${sources.map(p=>link(p.url,`${icon('book')}<strong>${esc(p.name)}</strong><span class="sub">${esc(p.desc)}</span>`,'source')).join('')}</div>${sources.length?'':empty()}`;return;
 }
 let pool=all.filter(p=>(page!=='saved'||saved.has(p.id))&&mine(p)&&match(p));

 if(freeOnly)pool=pool.filter(p=>p.free);
 if(weekOnly)pool=pool.filter(inWeek);
 if(tab)pool=pool.filter(p=>tab==='discussed'?discussed(p):tab==='club'?p.discuss:tab==='top'?p.top:tab==='guideline'?isGuide(p):p.kind===tab);
 const key=p=>order==='added'||p.date?.length!==10||p.date>today?p.added:p.date;
 pool.sort((a,b)=>order==='journal'?a.journal.localeCompare(b.journal):key(b).localeCompare(key(a))||Number(b.top)-Number(a.top));
 const tabs={'':'Alla',top:'Top picks',guideline:'Riktlinjer',rct:'RCT',review:'Översikter',discussed:'Omdiskuterat',club:'Journal club',notice:'Notiser'};
 if(tab==='club'&&!area&&!query&&!onlyMine)$('#pageTitle').textContent='Journal club';
 const showClub=tab==='club'&&weekly&&pool.includes(weekly.paper);
 let rows=pool.filter(p=>p!==hero&&(!showClub||p!==weekly.paper));
 $('#content').innerHTML=`<div class="archiveTools">
 ${filters(tabs)}
 <button class="textlink" data-act="profile">Mitt urval</button>
 <span class="sub" aria-live="polite">${pool.length} träffar</span></div>
 ${dated?`<div class="filterNote"><button class="textlink" data-act="profile">${periodLabel(period)} · Ändra</button> &nbsp; Tillagt ${fmt(periodStart(today,period))} – ${fmt(today)}</div>`:''}
 ${weekOnly?'<p class="filterNote">Tillagt under sju dagar t.o.m. '+fmt(today)+'. Publiceringsdatum kan vara äldre.</p>':''}
 ${tab==='discussed'?'<p class="note">Minst två olika redaktioner eller organisationer har länkat till samma arbete. Antalet omnämnanden säger inget om evidensstyrkan.</p><br>':''}
 ${showClub?weeklyBlock():''}
 ${rows.length?rows.slice(0,limit).map(entry).join(''):hero||showClub?'':empty()}
 ${rows.length>limit?`<button class="more link" data-act="more">Visa fler (${rows.length-limit} kvar)</button>`:''}`;
}
function empty(){return `<div class="box empty"><h2>${page==='saved'&&!saved.size?'Inga sparade artiklar än':'Inga träffar'}</h2><p>${page==='saved'&&!saved.size?'Använd bokmärket vid en artikel för att hitta den här.':'Prova ett annat sökord eller välj ett bredare område.'}</p><button class="link" data-page="archive">Visa hela arkivet</button></div>`}
function tree(selected){
 return `<div class="tree">${groups.map(([label,ic,keys])=>`<details ${keys.some(k=>selected.has(k))?'open':''}><summary>${icon(ic)} ${label} ${icon('down')}</summary><div>${keys.map(k=>`<label><input type="checkbox" name="area" value="${k}" ${selected.has(k)?'checked':''}>${names[k]}</label>`).join('')}</div></details>`).join('')}</div>`;
}
function selectProfile(){
 const [n,unit]=period.length?period:[3,'months'];
 modal(`<h2 id="modalTitle">Mitt urval</h2><p>Välj ett eller flera ansvarsområden. Lämna alla tomma för att se samtliga ämnen. Dina val sparas i den här webbläsaren.</p>
 <form id="personal">
 <fieldset class="period"><legend>Tidsperiod</legend>
 <label><input type="radio" name="range" id="allTime" ${!period.length?'checked':''}> Hela arkivet</label>
 <div class="range"><label><input type="radio" name="range" id="recentTime" ${period.length?'checked':''}> Senaste</label>
 <input class="field" aria-label="Antal" id="amount" type="number" inputmode="numeric" min="1" max="999" step="1" required value="${n}">
 <select class="field" id="unit" aria-label="Tidsenhet">${Object.entries(units).map(([v,labels])=>`<option value="${v}" ${unit===v?'selected':''}>${labels[n===1?0:1]}</option>`).join('')}</select></div>
 <div class="note" aria-live="polite" id="bounds"></div></fieldset>
 ${tree(profile)}<div class="toolbar"><button class="btn">Visa mitt urval</button><button type="button" class="textlink" data-act="reset">Rensa val</button><button type="button" class="textlink" data-act="team">Prenumerera</button><button type="button" class="textlink" data-page="mail">Nyhetsbrev</button></div></form>`);
 updatePeriod();
}
function updatePeriod(){
 const input=$('#amount'),recent=$('#recentTime'),unit=$('#unit');
 if(!recent.checked&&input.validity&&!input.validity.valid)input.value=3;
 const n=Number(input.value),range=periodValue([n,unit.value]);
 for(const opt of unit.options||[])opt.textContent=units[opt.value][n===1?0:1];
 $('#bounds').textContent=!recent.checked?'Alla datum till och med '+fmt(allDates()):
  range.length?'Tillagt i Cybermed '+fmt(periodStart(allDates(),range))+' – '+fmt(allDates()):'Ange ett heltal mellan 1 och 999.';
}
document.addEventListener('input',e=>{
 const id=e.target.id;
 if(id==='subSearch')filterProfiles(e.target.value);
 if(id==='amount'||id==='unit')$('#recentTime').checked=true;
 if(['amount','unit','allTime','recentTime'].includes(id))updatePeriod();
});
/* offline */function mail(){
 $('#content').innerHTML=`<section class="box"><h2>Ämnesspecifika utskick</h2>
 <p>Förbered en personlig läslista för varje kollega. Adresser finns endast i den här öppna fliken. Ingen e-post skickas och den ordinarie sändlistan ändras inte.</p>
 <p class="note">Använd enbart bekräftade önskemål. Avmarkera för att pausa ett utskick. En artikel som matchar flera områden visas bara en gång.</p>
 ${recipients.map((r,i)=>`<div class="address"><div><strong>${esc(r.email)}</strong><div class="note">${r.areas.map(k=>names[k]).join(' · ')}</div><label class="check"><input type="checkbox" data-enable="${i}" ${r.enabled?'checked':''}>${r.enabled?'Vald':'Pausad'}</label></div><div class="row"><button class="textlink" data-edit="${i}">Ändra</button><button class="textlink" data-preview="${i}">Förhandsvisa</button><button class="bare" data-remove="${i}">Ta bort</button></div></div>`).join('')}
 <div class="toolbar"><button class="btn" data-act="new">Lägg till mottagare</button><button class="textlink" data-act="loadconfig">Läs in lista</button>${recipients.length?'<button class="textlink" data-act="config">Visa konfiguration</button>':''}</div></section>
 <div class="box"><h2>Personlig läslista</h2><p>Visa dina egna ämnen direkt i arkivet utan att ange en e-postadress.</p><button class="link" data-act="profile">Välj områden</button></div>`;
}
const cadence={daily:'Dagligen',weekly:'Varje vecka',monthly:'Varje månad'};
function recipient(i){
 edit=i;let r=recipients[i]||{email:'',enabled:false,areas:[...profile],cadence:'weekly'};
 modal(`<h2 id="modalTitle">${i<0?'Ny mottagare':'Ändra mottagare'}</h2><form id="recipient" autocomplete="off">
 <label>E-postadress<input class="field" id="email" type="email" required maxlength="254" value="${esc(r.email)}"></label>
 <label>Intervall<span class="select"><select id="interval" aria-label="Intervall">${Object.entries(cadence).map(([k,v])=>`<option value="${k}" ${r.cadence===k?'selected':''}>${v}</option>`).join('')}</select>${icon('down')}</span></label>
 ${tree(new Set(r.areas))}<label class="check"><input type="checkbox" id="enabled" ${r.enabled?'checked':''}>Mottagaren vill ha utskick</label>
 <p class="note" id="err" role="alert"></p><div class="toolbar"><button class="btn">Spara i fliken</button><button type="button" data-act="close">Avbryt</button></div></form>`);
}
function preview(r){
 let end=archive.asOf,cutoff=new Date(end+'T00:00:00Z');
 cutoff.setUTCDate(cutoff.getUTCDate()-({daily:1,weekly:7,monthly:30}[r.cadence]-1));
 const start=cutoff.toISOString().slice(0,10);
 const fromDaily=new Set(archive.papers.map(p=>p.id));
 let pool=all.filter(p=>fromDaily.has(p.id)&&p.added>=start&&p.added<=end&&p.areas.some(k=>r.areas.includes(k))).sort((a,b)=>Number(b.kind==='notice')-Number(a.kind==='notice')||Number(b.top)-Number(a.top)||b.added.localeCompare(a.added)||b.date.localeCompare(a.date));
 let list=pool.slice(0,12);
 modal(`<h2 id="modalTitle">Cybermed · ${cadence[r.cadence]}</h2><p>${r.areas.map(k=>names[k]).join(' · ')}</p><p class="note">Förhandsvisning · ${fmt(start)} – ${fmt(end)} · ${r.enabled?'Vald':'Pausad'} · Inget skickas</p><br>${list.length?list.map(p=>`<article class="box">${meta(p)}<h3 lang="en">${title(p)}</h3><p lang="en">${esc(p.summary||'')}</p><div class="row">${primary(p)}${freeLink(p)}</div></article>`).join(''):'Inga nya artiklar för perioden. Inget utskick.'}`);
}
function config(input){
 modal(`<h2 id="modalTitle">${input?'Läs in lista':'Mottagarlista'}</h2><p>Privat konfiguration för ämnesurval. Klistra aldrig in SMTP-uppgifter eller API-nycklar. Listan försvinner när du stänger fliken.</p><form id="config"><textarea class="field" rows="9" spellcheck="false" aria-label="JSON" autocomplete="off" ${input?'required':'readonly'}>${input?'':esc(JSON.stringify({version:1,recipients},null,2))}</textarea><p id="err" role="alert"></p><button class="btn" type="submit">${input?'Läs in som pausade':'Markera text'}</button></form>`);
}
/* end offline */function visit(dest,keepRoute=false){
 clearPaper();
 if(!keepRoute&&location.protocol==='https:'&&location.hash)history.replaceState(null,'',location.pathname);
 if($('#filters'))$('#filters').open=false;
 order='recent';weekOnly=false;freeOnly=false;focusIndex=0;page=dest;area='';onlyMine=false;tab='';limit=16;$('#query').value='';if($('#dialog').open)$('#dialog').close();document.body.classList.remove('menu');render();window.scrollTo(0,0)}
document.addEventListener('submit',e=>{
 e.preventDefault();const f=e.target,data=new FormData(f),ks=data.getAll('area');
 if(f.id==='subscription')return submitSubscription(data);
 if(f.id==='personal'){
  const selected=periodValue([Number($('#amount').value),$('#unit').value]);
  if($('#recentTime').checked&&!selected.length){updatePeriod();return}
  period=$('#recentTime').checked?selected:[];
  profile=new Set(ks.filter(k=>Object.hasOwn(names,k)));
  const topicsSaved=persist('profile',profile),rangeSaved=persist('period',period);
  visit('archive');onlyMine=hasSelection();render();
  if(!topicsSaved||!rangeSaved)notify('Urvalet gäller bara den här fliken.');
  return;
 }
/* offline */ if(f.id==='recipient'){
  let email=$('#email').value.toLowerCase().trim();
  if(!ks.length||recipients.some((r,i)=>i!==edit&&r.email===email)){ $('#err').textContent=ks.length?'Adressen finns redan. Ändra den befintliga mottagaren.':'Välj minst ett ansvarsområde.';return }
  recipients[edit<0?recipients.length:edit]={email,areas:ks,cadence:$('#interval').value,enabled:$('#enabled').checked};
  $('#dialog').close();mail();return;
 }
 if(f.id==='config'){
  let a=f.querySelector('textarea');if(a.readOnly){a.select();return}
  try{
   let o=JSON.parse(a.value);if(o.version!==1||!Array.isArray(o.recipients)||!o.recipients.length||o.recipients.length>500)throw Error();
   let tmp=o.recipients.map(r=>{
    if(typeof r.email!=='string'||!/^[-a-z0-9._+]+@[-a-z0-9.]+\.[a-z]{2,}$/i.test(r.email)||!Object.hasOwn(cadence,r.cadence)||!Array.isArray(r.areas)||!r.areas.length||r.areas.some(k=>typeof k!=='string'||!Object.hasOwn(names,k)))throw Error();
    return {email:r.email.toLowerCase(),areas:[...new Set(r.areas)],cadence:r.cadence,enabled:false};
   });
   if(new Set(tmp.map(r=>r.email)).size!==tmp.length||tmp.some(r=>recipients.some(old=>old.email===r.email)))throw Error();
   recipients.push(...tmp);$('#dialog').close();mail();
  }catch{$('#err').textContent='Ogiltig lista eller dubblett. Inga ändringar gjordes.'}
 }/* end offline */
});

document.addEventListener('click',e=>{
 const b=e.target.closest('button,[data-act],[data-page]');if(!b)return;
 const d=b.dataset,k=d.act,dialog=$('#dialog');
 if(d.agenda&&weekly?.id===d.agenda){copyText(agenda(),b);return}
 if(k==='team'){const f=$('#personal');teamDialog(f&&dialog.open?new Set(new FormData(f).getAll('area')):profile);return}
 if(k==='manage')return manageDialog();
 if(k==='avsluta')return stopDialog();
 if(k==='admin')return adminAccess();
 if(d.sub)return subscriptionClick(d.sub);
 if(d.turn){
  const n=selectCovers().length;
  if(n){focusIndex=(focusIndex+Number(d.turn)+n)%n;render();$(d.turn==='1'?'[data-turn="1"]':'[data-turn="-1"]')?.focus?.({preventScroll:true})}
  return;
 }
 if(d.short){
  visit('archive');weekOnly=d.short==='week';onlyMine=d.short==='mine';
  tab=weekOnly||onlyMine?'':d.short;render();return;
 }
 if(d.copy||d.cite||d.club){
  const paper=byId.get(d.copy||d.cite||d.club);
  if(!paper)return;
  const cite=[paper.trial,paper.title,paper.journal,paper.date,paper.doi?'https://doi.org/'+paper.doi:sid(paper)].filter(Boolean).join(' · ');
  copyText(d.copy?paperURL(paper):d.club?paper.discuss+'\n'+cite+'\n'+paperURL(paper):cite,b);return;
 }
 if(d.page){e.preventDefault();visit(d.page);return}
 if(d.area!==undefined||k==='mine'){
  let prev=page;visit(['sources','saved'].includes(prev)?prev:'archive');area=d.area||'';onlyMine=k==='mine';render();return;
 }
 if(d.tab!==undefined){tab=d.tab;limit=16;render();return}
 if(d.read){openPaper(d.read);return}
 if(d.save){
  let id=d.save;if(saved.has(id))saved.delete(id);else saved.add(id);
  let ok=persist('saved',saved);render();if(dialog.open)article(byId.get(id));
  notify((saved.has(id)?'Artikeln är sparad':'Borttagen från sparade')+(ok?'':' · endast i fliken'));return;
 }
/* offline */ if(d.edit!==undefined)return recipient(Number(d.edit));
 if(d.remove!==undefined){recipients.splice(Number(d.remove),1);mail();return}
 if(d.preview!==undefined)return preview(recipients[Number(d.preview)]);
/* end offline */ if(k==='menu')document.body.classList.toggle('menu');
/* offline */ if(k==='new')recipient(-1);
 if(k==='config'||k==='loadconfig')config(k==='loadconfig');
/* end offline */ if(k==='profile'){document.body.classList.remove('menu');selectProfile()}
 if(k==='reset'){
  $$('#personal input[name=area]').forEach(el=>el.checked=false);
  $('#allTime').checked=true;$('#amount').value=3;$('#unit').value='months';updatePeriod();
 }
 if(k==='close'){clearPaper();dialog.close();clearSubscription()}
 if(k==='more'){limit+=24;render()}
 if(k==='method')modal(`<h2 id="modalTitle">Så görs urvalet</h2>
 <p>Cybermed är ett litteratururval från NewsAgent, Democrit. Webbplatsen är fristående från Region Halland.</p>
 <h3>Top picks</h3><p>Det redaktionella urvalet omfattar ${bundle.picks.filter(p=>p.top).length} top picks och ${bundle.picks.filter(p=>!p.top).length} fördjupning för enskilda områden. Riktlinjer, stora kliniska prövningar och relevanta översikter prioriteras. Flera oberoende kommentarer tyder på uppmärksamhet, inte på starkare evidens.</p>
 <h3>Veckans urval</h3><p>Varje måndag väljer vi upp till tre top picks. Huvudartikeln får vila i åtta veckor när det finns tillräckligt med material. Äldre arbeten märks ”Ur arkivet”. Nya artiklar dyker upp i litteraturarkivet under veckan.</p>
 <h3>Veckokontroll</h3><p>Varje måndag jämförs lagrade utgåvor med externa urval och litteratursökningar för de senaste 42 dagarna. Försenade publikationer och otillgängliga källor särredovisas. En möjlig lucka behöver granskas. ${link('https://github.com/Cyberlurch/NewsAgent2/actions/workflows/cybermed-coverage.yml','Öppna veckokontroller på GitHub ↗')}</p>
 <h3>Practice changing?</h3><p>En fråga att diskutera när ni ser över lokala rutiner. Läs alltid originalet och jämför med gällande riktlinjer. Veckans artikel på webben väljs från arkivet. Veckobrevet använder en artikel i den aktuella utgåvan.</p>
 <h3>Litteraturarkiv</h3><p>Arkivet omfattar ${archive.papers.length} poster från ordinarie Cybermed Daily till och med ${fmt(archive.asOf)}. Nyckelord i rubriken kopplar artiklar till ansvarsområden. Samma studie kan höra till flera grupper. Administrativa uppdrag och personnamn ingår inte.</p>
 <h3>Källor och fulltext</h3><p>Utgivningsdatum och arkivdatum kan skilja sig. Kontrollera originalartikeln för förbehåll och senare rättelser. Fri tillgång länkar till en öppen text eller till utgivarens rekommendationer. Saknas en direktlänk kan du söka i Europe PMC. Tillgången varierar. Inga artiklar kopieras hit.</p>
 <h3>Uppdatering</h3><p>Senaste inlästa arkiv är daterat ${fmt(archive.asOf)}. Läs in en ny arkivfil från NewsAgent vid behov. Sparade artiklar och ämnesval lagras lokalt, mottagarlistor endast i flikens minne.</p>`,'article');
/* offline */ if(k==='import')$('#file').click();/* end offline */
});
$('#query').addEventListener('input',()=>{limit=16;render()});
document.addEventListener('change',async e=>{
 const t=e.target;
 if(t.name==='edition'){
  $('#standardOptions').hidden=t.value==='topics';
  $('#topicOptions').hidden=t.value==='full';
  $('#subError').textContent='';
 }
 if(t.id==='weekOnly'||t.id==='freeOnly'){if(t.id==='weekOnly')weekOnly=t.checked;else freeOnly=t.checked;limit=16;render()}
 if(t.id==='areaFilter'){area=t.value;onlyMine=false}
 if(t.id==='typeFilter')tab=t.value;
 if(t.id==='sort')order=t.value;
 if(['areaFilter','typeFilter','sort'].includes(t.id)){limit=16;render();$('#'+t.id)?.focus?.({preventScroll:true})}
/* offline */ if(t.dataset.enable!==undefined){recipients[Number(t.dataset.enable)].enabled=t.checked;mail()}
 if(t.id==='file'&&t.files.length){
  try{if(t.files[0].size>25000000)throw Error();applyArchive(JSON.parse(await t.files[0].text()));notify('Arkiv inläst för den här fliken.')}
  catch{notify('Äldre eller ogiltig fil. Det befintliga arkivet används.')}
 }/* end offline */
});
document.addEventListener('keydown',e=>{if(e.key==='Escape')document.body.classList.remove('menu')});
assemble();render();followLink();
$('#dialog').addEventListener('close',()=>{if(!$('#dialog').open){clearPaper();clearSubscription()}});
window.addEventListener?.('hashchange',followLink);
window.addEventListener?.('pagehide',()=>{
 if($('#dialog').className==='subscription'){$('#dialog').close();clearSubscription()}
});
/* offline */
// Only the public metadata file beside this document can refresh the snapshot.
if(location.protocol==='https:'||location.protocol==='http:'){
 fetch('./archive.json',{cache:'no-store',redirect:'error',mode:'same-origin',credentials:'same-origin'}).then(async r=>{
  if(!r.ok||Number(r.headers.get('Content-Length'))>25000000)throw Error();
  let text=await r.text();if(text.length>25000000)throw Error();
  const data=JSON.parse(text);if(data.asOf>=archive.asOf)applyArchive(data);
 }).catch(()=>{notify('Visar medföljande arkiv från '+fmt(archive.asOf))});
}
/* end offline */
