"""Build the standalone, offline-only Cybermed team roster editor."""
from __future__ import annotations

import argparse
import ast
import base64
import hashlib
import json
from pathlib import Path
import re

ROOT = Path(__file__).resolve().parents[1]
OUTNAME = "Cybermed-Teamverwaltung.html"


def labels():
    # Read labels only, never executable reader code or a subscriptions file.
    source = (ROOT / "web/cybermed/app.js").read_text(encoding="utf-8")
    match = re.search(r"^const names=(\{[^\n]+\});$", source, re.M)
    raw = re.sub(r"([,{])([a-z]+):", r"\1'\2':", match[1])
    names = ast.literal_eval(raw)
    if not all(re.fullmatch(r"[a-z-]+", k) and re.fullmatch(r"[\w /-]+", v) for k, v in names.items()):
        raise ValueError("Invalid area labels")
    return names


def digest(value):
    return base64.b64encode(hashlib.sha256(value.encode()).digest()).decode()


def build(path):
    if path.is_symlink() or path.suffix != ".html" or path.resolve().is_relative_to(ROOT / "state"):
        raise ValueError("Choose a separate HTML output path")
    js = SCRIPT.replace("__LABELS__", json.dumps(labels(), ensure_ascii=False))
    policy = (f"default-src 'none'; script-src 'sha256-{digest(js)}'; style-src 'sha256-{digest(STYLE)}'; "
              "connect-src 'none'; form-action 'none'; base-uri 'none'; object-src 'none'; frame-src 'none'")
    html = TEMPLATE.replace("__POLICY__", policy).replace("__STYLE__", STYLE).replace("__SCRIPT__", js)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(html, encoding="utf-8", newline="\n")


TEMPLATE = """<!doctype html>
<html lang="sv"><head>
<meta charset="utf-8">
<meta http-equiv="Content-Security-Policy" content="__POLICY__">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="referrer" content="no-referrer">
<meta name="robots" content="noindex,nofollow">
<title>Cybermed · Teamutskick</title>
<style>__STYLE__</style>
</head><body>
<header><div class="bar wrap">
<div class="brand"><svg width="35" height="35" viewBox="0 0 42 42" aria-hidden="true"><rect width="42" height="42" rx="12" fill="#00756e"/><path d="M5 22h8l4-11 7 21 5-14 3 6h6" fill="none" stroke="#fff" stroke-width="2.7" stroke-linecap="round" stroke-linejoin="round"/></svg>Cybermed</div>
<span class="private">Privat administration</span>
<button id="open">Öppna lista</button><button id="backup">Spara krypterat</button>
<button class="primary" id="export">Till GitHub →</button></div></header>
<main class="wrap">
<section class="hero"><div><p class="kicker">Democrit &nbsp; / &nbsp; Nyhetsbrev</p><h1>Teamutskick</h1>
<p>En personlig läslista per mottagare. Flera ämnen, ett mejl.</p></div>
<div class="stats" aria-live="polite"><div><strong id="total">0</strong>Totalt</div><div><strong id="active">0</strong>Aktiva</div><div><strong id="paused">0</strong>Pausade</div></div></section>
<div class="notice"><b>Endast lokalt</b> Ingen e-post skickas här. Ändringar gäller först när du ersätter hela listan i GitHub.</div>
<noscript>Öppna filen i en webbläsare med JavaScript aktiverat.</noscript>
<section class="grid">
<div class="card roster"><div class="line"><h2>Mottagare</h2><button id="new">+ Lägg till</button></div>
<input type="search" id="find" placeholder="Sök på adress eller ämne" aria-label="Sök på adress eller ämne" autocomplete="off" spellcheck="false">
<div id="list"></div></div>
<div class="card" id="editPanel">
<div class="line"><h2 id="editorTitle">Ny mottagare</h2><button id="remove" class="danger" hidden>Ta bort</button></div>
<p class="small">Kontrollera samtycket med mottagaren innan du aktiverar utskicket.</p>
<form id="profile" autocomplete="off">
<label for="mail">E-postadress</label><input id="mail" type="email" required maxlength="254" placeholder="Ange mottagarens adress" spellcheck="false" autocapitalize="off" autocomplete="off">
<fieldset><legend>Frekvens</legend><div class="seg">
<label><input name="freq" type="radio" value="daily"><span>Vardagar</span></label>
<label><input name="freq" id="weekly" type="radio" value="weekly" checked><span>Fredagar</span></label>
<label><input name="freq" type="radio" value="monthly"><span>Månadsvis</span></label></div></fieldset>
<fieldset><legend>Ansvarsområden</legend><p class="small">Välj minst ett område. Samma artikel visas bara en gång.</p>
<div id="tree"></div></fieldset>
<div class="consent"><label><input id="confirmed" type="checkbox"> Mottagaren har bekräftat adress, ämnen och frekvens.</label>
<label><input id="enabled" type="checkbox" disabled> Aktivera utskick för den här mottagaren</label></div>
<p id="error" class="error" role="alert"></p>
<div class="line"><button class="primary" type="submit">Spara i listan</button><button type="button" id="cancel">Avbryt</button></div>
</form>
</div></section>
<footer><span id="state" aria-live="polite">Tom lista · Inget sparas automatiskt</span><button id="forget">Töm fliken</button></footer>
</main>
<dialog id="modal" aria-labelledby="modalHeading"><div class="line"><h2 id="modalHeading"></h2><button id="close" aria-label="Stäng">Stäng</button></div>
<div id="body"></div><p id="warning" class="error" role="alert"></p></dialog>
<div id="toast" role="status" hidden></div>
<script>__SCRIPT__</script>
</body></html>
"""

STYLE = """
*{box-sizing:border-box}html{font:100%/1.48 -apple-system,BlinkMacSystemFont,"Segoe UI",Arial,sans-serif;--ink:#103137;--slate:#506b70;--teal:#006d65;--pale:#e7f6f1;--line:#d6e5e3;background:#f4f8f7;color:var(--ink)}body,h1,h2,p{margin:0}
[hidden]{display:none!important}.wrap{max-width:1180px;width:92%;margin:auto}header{background:#fff;border-bottom:1px solid var(--line)}
.bar,.brand,.line,footer,.hero,.stats,.actions{display:flex;align-items:center;gap:.7rem;flex-wrap:wrap}
.bar{padding:1rem 0}.brand{font-weight:770;font-size:1.55rem;letter-spacing:-.05em;gap:.55rem}.private{color:var(--slate);font-size:.87rem;margin-right:auto;border-left:1px solid var(--line);padding-left:.8rem}
button,input,textarea,select{font:inherit;color:inherit}button{background:white;border:1px solid #bfd4d1;border-radius:9px;color:var(--teal);font-weight:630;cursor:pointer;padding:.6rem .9rem;font-size:.9rem}
button:hover{background:#f2fcf9;border-color:var(--teal)}button:disabled{opacity:.55;cursor:default}
.primary{color:white;background:var(--teal);border-color:var(--teal)}.primary:hover{color:white;background:#074b4e}.danger,.error{color:#943816}
:focus-visible{outline:3px solid #e8ad42;outline-offset:3px}input[type=radio],input[type=checkbox]{accent-color:var(--teal);margin:.14rem 0 0;width:1.08rem;height:1.08rem;flex-shrink:0}
input:not([type=checkbox],[type=radio]),textarea{width:100%;border:1px solid #bbcfcc;padding:.7rem .8rem;border-radius:9px;background:white;margin:.4rem 0 .85rem}
textarea{font: .84rem/1.4 ui-monospace,monospace;resize:vertical;min-height:8rem}
.hero,.line,footer{justify-content:space-between}.hero{background:radial-gradient(ellipse at 100% 110%,#107773,#074a4e 53%,#07373e);color:white;margin:1.55rem auto 1rem;padding:1.55rem 2rem;border-radius:17px}
h1{font:600 clamp(2rem,4vw,2.7rem)/1.2 Georgia,serif;letter-spacing:-.035em;margin:.32rem 0}.kicker{color:#b4eedc;font-weight:650;font-size:.75rem;letter-spacing:.13em;text-transform:uppercase}
.stats{gap:1.5rem;color:#c5eae2;font-size:.85rem}.stats strong{display:block;color:white;line-height:1.2;font-size:1.8rem;font-variant-numeric:tabular-nums}.stats>div{border-left:1px solid #ffffff50;padding-left:1.2rem}
.notice{color:#315c5e;font-size:.94rem;margin-bottom:1.35rem}.notice b,.badge{display:inline-block;background:var(--pale);color:var(--teal);font-size:.8rem;padding:.24rem .55rem;border-radius:6px;margin-right:.38rem}
.grid{display:grid;grid-template-columns:minmax(0, .94fr) minmax(0,1.12fr);gap:1.3rem;align-items:start}
.card,dialog{background:white;border:1px solid var(--line);border-radius:16px;padding:1.45rem;min-width:0;box-shadow:0 4px 14px #134b4205}
h2{font-size:1.28rem;letter-spacing:-.025em}.small,footer,small{font-size:.9rem;color:var(--slate)}.small{margin:.35rem 0 .8rem}
legend,label[for]{display:block;font-weight:650;font-size:.93rem;margin:.5rem 0 .08rem}fieldset{border:0;min-width:0;padding:0;margin:0 0 1rem}
legend{padding:0}.seg{display:flex;gap:.4rem;padding-top:.45rem}.seg label{display:flex;justify-content:center;align-items:center;flex-wrap:wrap;gap:.35rem;flex:1;background:#f2f7f6;color:#425b60;border:1px solid transparent;border-radius:9px;padding:.55rem .1rem;font-size:.9rem;cursor:pointer}
.seg label:has(input:checked){font-weight:650;color:var(--teal);border-color:#95cbbf;background:var(--pale)}.seg input{margin:0}
details{border:1px solid var(--line);border-radius:10px;margin-bottom:.4rem}summary{cursor:pointer;padding:.65rem .84rem;font-size:.95rem;font-weight:640}summary small{float:right}
.interests{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:.15rem .65rem;padding:0 .9rem .7rem}.interests label,.consent label{display:flex;gap:.55rem;align-items:flex-start;font-size:.9rem;line-height:1.4;padding:.32rem 0;cursor:pointer}
.consent{background:#f2faf7;border-radius:11px;padding:.6rem 1rem}.consent label:last-child{font-weight:650}
.error:not(:empty){margin:.85rem 0}.consent+.error+.line{margin-top:1rem}.roster input[type=search]{margin-top:1rem}
#list{max-height:68vh;overflow:auto;overflow-wrap:anywhere}.person{border-top:1px solid var(--line);padding:1rem 0}.person:last-child{padding-bottom:.1rem}
.person .line{justify-content:start;gap:.45rem;margin-top:.7rem}.person small{display:block;margin:.2rem 0}.person button{padding:.37rem .65rem}
.badge.wait{background:#fff2dd;color:#704717}.empty{padding:2rem .7rem;color:var(--slate);text-align:center}.empty b{display:block;font-size:1.12rem;color:var(--ink);margin-bottom:.55rem}
footer{margin:1rem 0 2.5rem}dialog{max-width:min(94vw,560px);max-height:92dvh;overflow:auto;color:var(--ink)}dialog::backdrop{background:#072e37a1}dialog .line{margin-bottom:1rem}dialog p{margin:.8rem 0}dialog li{margin:.45rem 0}code{overflow-wrap:anywhere;font-weight:bold}
a{color:var(--teal);text-underline-offset:.18rem}
#toast{position:fixed;bottom:1.5rem;left:50%;transform:translateX(-50%);background:var(--ink);color:white;max-width:90%;padding:.75rem 1rem;border-radius:12px;box-shadow:0 5px 16px #16373326}
@media(max-width:850px){.grid{grid-template-columns:1fr}.bar .brand{margin-right:auto}.private{margin:0}.bar{gap:.55rem}.roster #list{max-height:260px}}
@media(max-width:600px){.hero,.card,dialog{padding:1.12rem}.hero{margin-top:1rem}.stats{gap:1.2rem;margin-top:.4rem}.stats>div{padding-left:.6rem}.stats>div:first-child{padding-left:0;border-left:0}.stats strong{font-size:1.45rem}.interests{grid-template-columns:1fr}.bar .private{font-size:.75rem}.bar button{font-size:.82rem;padding:.5rem .55rem}.seg label{font-size:.8rem}.wrap{width:94%}#toast{width:90%}}
@media print{body{display:none}}
"""

SCRIPT = r"""
'use strict';
const names=__LABELS__;
const keys=Object.keys(names);
const groups=[['IVA / UVE',keys.slice(0,10)],['Operation',keys.slice(10,17)],['Klinikgemensamt',keys.slice(17)]];
const cadence={daily:'Vardagar',weekly:'Fredagar',monthly:'Månadsvis'};
const $=id=>document.getElementById(id);
const escapeText=value=>String(value).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
function exact(obj,fields){
 return !!obj&&typeof obj==='object'&&!Array.isArray(obj)&&Object.keys(obj).sort().join(' ')===fields&&Object.keys(obj).length===fields.split(' ').length;
}
function parse(text){
 // Detect repeated JSON object keys before the browser discards them.
 if(text.length>1000000)throw Error();
 const obj=JSON.parse(text),stack=[];
 for(const token of text.matchAll(/"(?:[^"\\]|\\.)*"\s*:?|[{}]/g)){
  const s=token[0];
  if(s==='{')stack.push(new Set());
  else if(s==='}')stack.pop();
  else if(s.endsWith(':')){
   const key=JSON.parse(s.slice(0,-1)),keys=stack.at(-1);
   if(keys.has(key))throw Error();
   keys.add(key);
   if(key==='version'&&!/^\s*2\s*[,}]/.test(text.slice(token.index+s.length)))throw Error();
  }
 }
 return obj;
}
function validate(obj){
 if(!exact(obj,'recipients version')||obj.version!==2||!Array.isArray(obj.recipients)||obj.recipients.length>500)throw Error();
 const seen=new Set();
 return obj.recipients.map(r=>{
  if(!exact(r,'areas cadence confirmed email enabled')||typeof r.email!=='string'||r.email.length>254||r.email.split('@')[0].length>64||
    !/^[a-zA-Z0-9_+%-]+(?:\.[a-zA-Z0-9_+%-]+)*@(?:[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?\.)+[a-zA-Z]{2,63}$/.test(r.email)||
    typeof r.cadence!=='string'||!Object.hasOwn(cadence,r.cadence)||typeof r.enabled!=='boolean'||typeof r.confirmed!=='boolean'||
    !Array.isArray(r.areas)||!r.areas.length||r.areas.some(k=>typeof k!=='string'||!Object.hasOwn(names,k)))throw Error();
  const email=r.email.toLowerCase();
  if(seen.has(email))throw Error();
  seen.add(email);
  return {email,cadence:r.cadence,areas:[...new Set(r.areas)],enabled:r.enabled&&r.confirmed,confirmed:r.confirmed};
 });
}
const loadConfig=s=>validate(parse(s));
const pack=list=>JSON.stringify({version:2,recipients:validate({version:2,recipients:list})});
const enc=new TextEncoder(),format='Cybermed-Team-AES-GCM-v1';
const b64=data=>btoa(Array.from(new Uint8Array(data),n=>String.fromCharCode(n)).join(''));
const bytes=data=>Uint8Array.from(atob(data),c=>c.charCodeAt(0));
async function keyFor(pass,salt){
 const material=await crypto.subtle.importKey('raw',enc.encode(pass),'PBKDF2',false,['deriveKey']);
 return crypto.subtle.deriveKey({name:'PBKDF2',salt,iterations:600000,hash:'SHA-256'},material,
  {name:'AES-GCM',length:256},false,['encrypt','decrypt']);
}
async function seal(list,pass){
 const salt=crypto.getRandomValues(new Uint8Array(16)),iv=crypto.getRandomValues(new Uint8Array(12));
 const key=await keyFor(pass,salt);
 const data=await crypto.subtle.encrypt({name:'AES-GCM',iv,additionalData:enc.encode(format)},key,enc.encode(pack(list)));
 return JSON.stringify({format,salt:b64(salt),iv:b64(iv),data:b64(data)});
}
async function unseal(text,pass){
 const f=parse(text);
 if(!exact(f,'data format iv salt')||f.format!==format||[f.salt,f.iv,f.data].some(x=>typeof x!=='string'))throw Error();
 const salt=bytes(f.salt),iv=bytes(f.iv);
 if(salt.length!==16||iv.length!==12)throw Error();
 const key=await keyFor(pass,salt);
 const data=await crypto.subtle.decrypt({name:'AES-GCM',iv,additionalData:enc.encode(format)},key,bytes(f.data));
 return loadConfig(new TextDecoder('utf-8',{fatal:true}).decode(data));
}
let roster=[],editing=-1,dirty=false,unsaved=false,timer;
function notify(msg){$('toast').textContent=msg;$('toast').hidden=false;clearTimeout(timer);timer=setTimeout(()=>$('toast').hidden=true,3600)}
function render(){
 const count=roster.filter(p=>p.enabled&&p.confirmed).length;
 $('total').textContent=roster.length;$('active').textContent=count;$('paused').textContent=roster.length-count;
 const q=$('find').value.trim().toLowerCase();
 $('list').innerHTML=roster.map((p,i)=>{
  const topics=p.areas.map(k=>names[k]).join(' · ');
  if(q&&!(p.email+' '+topics).toLowerCase().includes(q))return '';
  const status=p.enabled?'Aktiv':p.confirmed?'Pausad':'Ej bekräftad';
  return '<article class="person"><strong>'+escapeText(p.email)+'</strong><small>'+cadence[p.cadence]+' · '+escapeText(topics)+'</small>'+
   '<div class="line"><b class="badge '+(p.enabled?'':'wait')+'">'+status+'</b><button data-edit="'+i+'">Ändra</button>'+
   (p.confirmed?'<button data-toggle="'+i+'">'+(p.enabled?'Pausa':'Aktivera')+'</button>':'')+'</div></article>';
 }).join('')||(q?'<div class="empty">Inga träffar.</div>':'<div class="empty"><b>Börja med en mottagare</b>Fyll i formuläret eller öppna din krypterade arbetsfil. Den här fliken sparar inga uppgifter mellan besök.</div>');
 $('state').textContent=unsaved?'Ändringar i fliken · Spara en krypterad arbetsfil':roster.length?'Lokal arbetslista · Kontrollera att rätt version finns i GitHub':'Tom lista · Inget sparas automatiskt';
}
function recalc(){
 for(const d of $('tree').querySelectorAll('details'))d.querySelector('small').textContent=d.querySelectorAll('input:checked').length+' valda';
}
function reset(i=-1){
 editing=i;dirty=false;
 const p=roster[i]||{email:'',areas:[],cadence:'weekly',enabled:false,confirmed:false};
 $('editorTitle').textContent=i<0?'Ny mottagare':'Ändra mottagare';
 $('mail').value=p.email;$('error').textContent='';$('remove').hidden=i<0;
 for(const el of document.querySelectorAll('input[name=freq]'))el.checked=el.value===p.cadence;
 $('tree').innerHTML=groups.map(([name,ids],ix)=>'<details '+(ids.some(k=>p.areas.includes(k))||(!p.areas.length&&!ix)?'open':'')+
  '><summary>'+name+'<small></small></summary><div class="interests">'+ids.map(k=>'<label><input type="checkbox" value="'+k+'" '+(p.areas.includes(k)?'checked':'')+'>'+names[k]+'</label>').join('')+'</div></details>').join('');
 $('confirmed').checked=p.confirmed;$('enabled').disabled=!p.confirmed;$('enabled').checked=p.enabled;recalc();
}
function edit(i=-1){
 if(dirty&&!confirm('Vill du lämna formuläret utan att spara?'))return;
 reset(i);$('mail').focus();
}
function changed(){unsaved=true;$('find').value='';reset();render();notify('Listan i fliken är uppdaterad.')}
function modal(title,body){
 $('modalHeading').textContent=title;$('body').innerHTML=body;$('warning').textContent='';$('modal').showModal();
}
function cleanup(){
 $('body').replaceChildren();$('warning').textContent='';
}
function ensureSaved(){if(!dirty)return true;notify('Spara mottagaren i listan eller välj Avbryt först.');return false}
function hide(){if($('modal').open)$('modal').close();cleanup()}
function load(list,plain){
 if((roster.length||unsaved)&&!confirm('Ersätta hela listan i fliken med '+list.length+' mottagare?'))return;
 roster=list;unsaved=plain;$('find').value='';reset();render();hide();notify('Listan är inläst. Inget har skickats.');
}
function openList(){
 if(!ensureSaved())return;
 modal('Öppna lista','<p>Välj din krypterade arbetsfil eller en befintlig JSON-fil i version 2.</p>'+
  '<label for="file">Arbetsfil</label><input type="file" id="file" accept=".cybermed,.json">'+
  '<label for="pass">Lösenord för krypterad fil</label><input id="pass" type="password" autocomplete="off">'+
  '<details><summary>Klistra in JSON i stället</summary><textarea id="paste" aria-label="JSON version 2" autocomplete="off" spellcheck="false"></textarea></details>'+
  '<p class="small">Öppna bara en betrodd lista. Kontrollera aktiva mottagare före publicering.</p><button class="primary" id="read">Läs in</button>');
 $('read').onclick=async function(){
  const file=$('file').files[0],pasted=$('paste').value.trim(),pass=$('pass').value;
  if((!!file===!!pasted)||file?.size>1000000){$('warning').textContent='Välj en fil på högst 1 MB eller klistra in JSON.';return}
  this.disabled=true;$('pass').value='';
  try{
   const text=file?await file.text():pasted,plain=!parse(text).format;
   const list=plain?loadConfig(text):await unseal(text,pass);
   if(this.isConnected)load(list,plain);
  }catch{if(this.isConnected)$('warning').textContent='Kontrollera filen, lösenordet och formatet. Inga ändringar gjordes.'}
  finally{this.disabled=false}
 };
}
function saveList(){
 if(!ensureSaved())return;
 if(!globalThis.crypto?.subtle){notify('Kryptering saknas i den här webbläsaren. Öppna filen i en modern webbläsare.');return}
 modal('Spara krypterat','<p>Spara arbetsfilen på en skyddad plats. Välj ett unikt lösenord med minst 12 tecken. Ett glömt lösenord kan inte återställas.</p>'+
  '<label for="pass">Nytt lösenord</label><input type="password" id="pass" autocomplete="new-password">'+
  '<label for="again">Upprepa lösenordet</label><input type="password" id="again" autocomplete="new-password">'+
  '<button class="primary" id="download">Hämta krypterad arbetsfil</button>');
 $('download').onclick=async function(){
  const pass=$('pass').value;
  if(pass.trim().length<12||pass!==$('again').value){$('warning').textContent='Ange samma lösenord med minst 12 tecken i båda fälten.';return}
  this.disabled=true;$('pass').value='';$('again').value='';
  try{
   const text=await seal(roster,pass);
   if(!this.isConnected)return;
   const a=document.createElement('a'),url=URL.createObjectURL(new Blob([text],{type:'application/octet-stream'}));
   a.href=url;a.download='Cybermed-'+new Date().toISOString().slice(0,10)+'.cybermed';
   document.body.append(a);a.click();a.remove();setTimeout(()=>URL.revokeObjectURL(url),20000);
   unsaved=false;render();hide();notify('Kontrollera nedladdningen innan du stänger fliken.');
  }catch{if(this.isConnected)$('warning').textContent='Kunde inte spara arbetsfilen. Listan finns kvar i fliken.'}
  finally{this.disabled=false}
 };
}
function publish(){
 if(!ensureSaved())return;
 const text=pack(roster),n=roster.filter(p=>p.enabled).length;
 if(enc.encode(text).length>49152){notify('Listan ryms inte i en GitHub-hemlighet. Ingen export gjordes.');return}
 modal('Uppdatera GitHub','<p><b>'+n+' aktiva av '+roster.length+' mottagare.</b> '+(roster.length?'Hela den tidigare listan ersätts.':'En tom lista stoppar alla teamutskick.')+'</p>'+
 '<ol><li>Spara först din krypterade arbetsfil.</li><li>Öppna <a href="https://github.com/Cyberlurch/NewsAgent2/settings/secrets/actions" rel="noopener noreferrer" target="_blank">GitHub Actions secrets ↗</a>. Välj eller skapa <code>TEAM_SUBSCRIPTIONS_JSON</code>.</li>'+
 '<li>Kopiera den fullständiga listan. Klistra bara in den i fältet för hemligheten och spara där.</li></ol>'+
 '<p class="small">Listan kopieras i klartext. Töm urklipp och eventuell urklippshistorik efteråt. GitHub visar inte det sparade innehållet igen.</p>'+
 '<div class="actions"><button id="copy" class="primary">Kopiera JSON</button><button id="show">Visa JSON</button></div>'+
 '<textarea id="json" readonly hidden aria-label="Export i klartext" autocomplete="off" spellcheck="false"></textarea>');
 const reveal=()=>{$('json').value=text;$('json').hidden=false;$('json').select();$('show').textContent='Dölj JSON'};
 $('show').onclick=()=>{if($('json').hidden)reveal();else{$('json').value='';$('json').hidden=true;$('show').textContent='Visa JSON'}};
 $('copy').onclick=async function(){
  try{await navigator.clipboard.writeText(text);if(this.isConnected)this.textContent='Kopierad'}
  catch{if(this.isConnected){reveal();$('warning').textContent='Kopiera den markerade texten manuellt.'}}
 };
}
function forget(){
 roster=[];unsaved=false;$('find').value='';reset();render();hide();
}
function init(){
 reset();render();
 $('profile').oninput=e=>{
  dirty=true;$('error').textContent='';
  if(e.target!==$('confirmed')&&e.target!==$('enabled')){
   if($('confirmed').checked)$('error').textContent='Bekräfta de ändrade uppgifterna på nytt.';
   $('confirmed').checked=false;
  }
  $('enabled').disabled=!$('confirmed').checked;
  if($('enabled').disabled)$('enabled').checked=false;
  recalc();
 };
 $('profile').onsubmit=e=>{
  e.preventDefault();
  const row={email:$('mail').value.trim().toLowerCase(),areas:[...$('tree').querySelectorAll('input:checked')].map(i=>i.value),
   cadence:document.querySelector('input[name=freq]:checked').value,confirmed:$('confirmed').checked,enabled:$('enabled').checked};
  if(!row.areas.length){$('error').textContent='Välj minst ett ansvarsområde.';return}
  if(roster.some((r,i)=>i!==editing&&r.email===row.email)){$('error').textContent='Adressen finns redan. Ändra den befintliga mottagaren.';return}
  const next=roster.slice();next[editing<0?roster.length:editing]=row;
  try{roster=validate({version:2,recipients:next});changed()}
  catch{$('error').textContent='Kontrollera adressen. Listan får innehålla högst 500 mottagare.'}
 };
 $('find').oninput=render;
 $('list').onclick=e=>{
  const b=e.target.closest('button');if(!b)return;
  if(b.dataset.edit!==undefined){edit(+b.dataset.edit);return}
  if(!ensureSaved())return;
  const r=roster[+b.dataset.toggle];
  if(!r?.confirmed||(!r.enabled&&!confirm('Aktivera utskicket enligt mottagarens bekräftade val?')))return;
  r.enabled=!r.enabled;changed();
 };
 $('remove').onclick=()=>{if(editing>=0&&confirm('Ta bort mottagaren ur den lokala listan?')){roster.splice(editing,1);changed()}};
 $('new').onclick=()=>edit();$('cancel').onclick=()=>reset();
 $('open').onclick=openList;$('backup').onclick=saveList;$('export').onclick=publish;
 $('forget').onclick=()=>{if(confirm('Rensa alla uppgifter i fliken? Arbetsfilen och GitHub påverkas inte.'))forget()};
 $('close').onclick=hide;$('modal').onclose=()=>{if(!$('modal').open)cleanup()};
 window.addEventListener('beforeunload',e=>{if(unsaved||dirty){e.preventDefault();e.returnValue=true}});
 window.addEventListener('pagehide',forget);
}
init();
"""
if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--output", type=Path, required=True)
    build(cli.parse_args().output)
