// An engraved plate for each topic. Paper metadata only selects a fixed motif.
function coverArt(p,issue=0){
 // Vary the plate and inks between issues even when the subject recurs.
 const variant=Math.abs(issue)%4;
 const text=[p.trial,p.title].join(' ').toLowerCase(),areas=new Set(p.areas||[]);
 const topic=p.art==='influenza'||/\binfluenza|oseltamivir/.test(text)?'virus':
  /\b(icraki|kidney|renal|crrt|ckrt|dialys|hemofilt|haemofilt|aki)\w*/.test(text)?'filter':
  /\b(fissh|pitstop|cardiac arrest|resuscitat|ha?emodynamic|shock|cardiovascular|vasopressor|catheter|ecmo|extracorporeal membrane)\w*/.test(text)?'pulse':
  /\b(sepsis|septic|infection|antibiotic|bacter|antimicrobial)\w*/.test(text)?'microbes':
  /\b(ana?esthe|isoflurane|ketamine|perioperative|propofol|intubation)\w*/.test(text)?'mask':
  /\b(ventilat|respiratory|respiration|ards|peep|hypox|dyspn|lung|oxygen)\w*/.test(text)?'lungs':
  /\b(neuro|brain|deliri|stroke|cerebr|seizure|eeg)\w*/.test(text)?'neurons':
  [['renal','filter'],['resp','lungs'],['circ','pulse'],['infection','microbes'],['cns','neurons'],
   ['general-op','mask'],['access','pulse'],['nora','mask']].find(([key])=>areas.has(key))?.[1]||'evidence';
 const [teal,ice,gold]=[['#49c9bc','#acffe2','#ffd581'],['#4dbcdc','#b6f0ff','#ffe19d'],
  ['#45d6bd','#c7ffd7','#f9b779'],['#6cd1db','#cbffef','#efca77']][variant];
 const lit='#e1fff0',ink='#012f39';
 const id=k=>'cm-'+topic+'-'+k,url=k=>'url(#'+id(k)+')',glass=url('glass'),core=url('core'),halo=url('halo');
 const n=x=>Math.round(x*10)/10;
 const repeat=(len,f)=>Array.from({length:len},(_,i)=>f(i)).join('');
 const group=(t,body,a=1)=>`<g transform="${t}" opacity="${a}">${body}</g>`;
 const path=(d,c=ice,w=1,a=1,f='none')=>`<path d="${d}" stroke="${c}" stroke-width="${w}" opacity="${a}" fill="${f}"/>`;
 const ball=(x,y,r,f=ice,a=1)=>`<circle cx="${n(x)}" cy="${n(y)}" r="${n(r)}" fill="${f}" opacity="${a}"/>`;
 const ring=(r,c=teal,w=.7,a=1)=>`<circle r="${r}" fill="none" stroke="${c}" stroke-width="${w}" opacity="${a}"/>`;
 const glow=(x,y,r=2,c=gold)=>ball(x,y,r*6,halo,.7)+ball(x,y,r,c);
 const wire=(d,c=ice,w=1.6)=>path(d,c,7*w,.06)+path(d,c,w*3,.14)+path(d,c,w,.92);
 const channel=(d,c=teal,w=10)=>path(d,ink,w+3,.8)+path(d,c,w,.68)+path(d,ink,w*.58,.64)+path(d,lit,.7,.87);
 const defs=`<defs>
 <radialGradient id="${id('halo')}"><stop stop-color="#aeffde" stop-opacity=".85"/><stop offset="1" stop-color="#38d7d2" stop-opacity="0"/></radialGradient>
 <radialGradient id="${id('core')}" cx=".34" cy=".27" r=".72"><stop stop-color="#94f1cd"/><stop offset=".26" stop-color="#35b6ab"/><stop offset=".7" stop-color="#086470"/><stop offset=".94" stop-color="#00353f"/><stop offset="1" stop-color="#359091"/></radialGradient>
 <linearGradient id="${id('glass')}"><stop stop-color="#135a63"/><stop offset=".14" stop-color="#89e8da"/><stop offset=".25" stop-color="#3fb0a9"/><stop offset=".67" stop-color="#0b575f"/><stop offset=".9" stop-color="#052e39"/><stop offset="1" stop-color="#2aa8aa"/></linearGradient>
 <pattern id="${id('dots')}" width="14" height="14" patternUnits="userSpaceOnUse"><circle cx="3" cy="3" r=".8" fill="#abf2e3" opacity=".29"/></pattern>
 </defs>`;
 const plate=ball(0,0,162,halo,.19)+ring(150,ice,.65,.22)+ring(146,teal,.6,.35)+
  `<circle r="132" stroke="${ice}" stroke-width="1" stroke-dasharray="1 6" opacity=".42"/>`+
  repeat(12,i=>group('rotate('+i*30+')',path('M0 -146v-8',i%3?teal:gold,1,.75)))+
  path('M-128 78A150 150 0 0 1 -115 -96M69 -133A150 150 0 0 1 124 -84',gold,1,.65)+
  glow(69,-133,2)+glow(-127,79,2);
 // Bronchial and dendritic trees with tapering, offset bifurcations.
 function twig(x,y,angle,len,w,depth,bend){
  const u=n(x+len*Math.cos(angle)),v=n(y+len*Math.sin(angle));
  const l=n(x+len*.5*Math.cos(angle+bend)),m=n(y+len*.5*Math.sin(angle+bend));
  return path(`M${x} ${y} Q${l} ${m} ${u} ${v}`,ice,n(w),.82)+
   (depth?twig(u,v,angle-.49,len*.74,w*.69,depth-1,bend*.87)+twig(u,v,angle+.56,len*.65,w*.7,depth-1,-bend):
    ball(u,v,w+.55,w<.46?ice:gold,.85));
 }
 function lungs(){
  const outline='M-14 -64C-19 -95 -49 -91 -66 -71C-100 -31 -116 45 -101 85C-92 105 -54 83 -29 84Q-9 85 -11 54C-12 8 -6 -20 -14 -64Z';
  let s=channel('M0 -113V-23',teal,17)+repeat(13,i=>path('M-8 '+(-108+i*6)+'q8 4 16 0',ice,1.3,.73));
  for(const sign of [-1,1]){
   const shape=sign===1?outline:outline.replace('-29 84Q-9 85 -11 54C-12 8 -6 -20','-29 84C-44 66 -64 42 -35 15C-10 -1 -9 -27');
   s+=group('scale('+sign+' 1)',path(shape,ice,1.3,.86,core)+
    repeat(8,i=>group(`translate(${-i*1.1} ${i*.6}) scale(${1-i*.035})`,path(shape,ice,.55,.23)))+
    path('M0 -24Q-30 6 -51 39',ink,13,.4)+wire('M0 -24Q-30 6 -51 39',ice,5)+
    twig(-25,5,-2.14,31,3,3,.32)+twig(-32,14,-2.85,26,2,3,-.24)+
    twig(-39,24,3.04,23,2,3,.24)+twig(-49,36,2.1,19,2,3,.3)+
    glow(-25,5,2)+glow(-41,26,2)+path('M-48 -78Q-82 -62 -95 3',lit,2,.48));
  }
  return s+glow(0,-24,3);
 }
 function virus(){
  function particle(t,alpha){
   const amount=alpha===1?150:31,rays=alpha===1?35:18;
   const spikes=repeat(rays,i=>group('rotate('+n(i*360/rays)+')',path('M0 -84v-'+(15+i%3),ice,2,.8)+
    ball(0,-101,alpha===1?3.9:6,i%5?ice:gold)+(alpha===1?ball(3,-98,2.7,teal)+ball(-3,-98,2.7,lit):'')));
   return group(t,spikes+ball(0,0,89,core)+ring(89,ice,1,.9)+ring(85,ink,2,.65)+
    repeat(amount,i=>{
     let r=83*Math.sqrt((i+.5)/amount),x=Math.sin(i*2.4)*r,y=Math.cos(i*2.4)*r;
     return ball(x,y,4-r/34,ink,.42)+ball(x-.8,y-1,2.9-r/42,i%13?ice:gold,.74);
    })+repeat(alpha===1?23:0,i=>group('rotate('+n(i*137.5)+') translate(0 -'+(12+i*3)+')',path('M0 0v-9',lit,1.5,.75)+ball(0,-10,2.4,i%4?lit:gold)))+
    path('M-80 -25A84 84 0 0 1 -21 -81',lit,2.3,.72),alpha);
  }
  return particle('translate(124 -108) scale(.43)',.44)+particle('translate(-113 108) scale(.36)',.65)+
   group('rotate(-27)',`<ellipse rx="159" ry="48" stroke="${ice}" opacity=".4"/>`)+particle('scale(1.02)',1)+
   group('rotate(-27)',path('M-159 0A159 48 0 0 0 159 0',gold,.95,.8)+glow(91,39,3));
 }
 function microbes(){
  function cell(t,a){
   return group(t,repeat(15,i=>group(`translate(${i*7-49}) scale(1 ${i%2?-1:1})`,path('M0 -25q-7 -9 2 -19t-2 -15',ice,.7,.66)))+
    repeat(4,i=>path('M-65 '+(i*9-10)+'q-21 '+(22-i*6)+' -30 4t-36 -6',teal,1.6,.81))+
    `<rect x="-68" y="-30" width="136" height="60" rx="30" fill="${core}" stroke="${ice}" stroke-width="1.3"/>`+
    path('M-60 2Q-61 -24 -34 -24H39Q59 -23 61 -3',lit,1.5,.75)+
    repeat(43,i=>ball(Math.sin(i*2.4)*51,Math.cos(i*1.47)*17,1+i%3*.38,i%7?ice:gold,.67))+
    wire('M-45 3q8 -20 16 0t16 0t16 0t16 0t16 0t16 0',gold,1.4),a);
  }
  return cell('translate(73 -83) rotate(34) scale(.6)',.65)+cell('translate(45 80) rotate(20) scale(.77)',.81)+
   cell('translate(-17 -18) rotate(-39) scale(1.14)',1);
 }
 function pulse(){
  const line='M-144 10H-111q11 -21 22 0h19l7 14L-51 -67L-37 47L-27 10H-7C9 10 5 -19 25 -17S40 10 60 10H83q9 -17 18 0h11l6 9L125 -33L133 32L140 10H154';
  return repeat(22,i=>path(`M-155 ${24+i*3}C-66 ${127+i} -11 ${95-i*11} 50 ${-84+i}S126 ${i*10-80} 177 ${i*7-42}`,teal,.75,.49))+
   repeat(10,i=>group('rotate('+(i*4-18)+')',`<ellipse rx="102" ry="${93-i*4}" stroke="${ice}" opacity=".25" stroke-width=".75"/>`))+
   ball(0,0,105,halo,.23)+wire(line,gold,2.4)+path(line,lit,.8,.9)+glow(-51,-67,3.8)+glow(25,-17,2.4);
 }
 function filter(){
  const top='M0 -91V-116Q0 -129 20 -129H52Q83 -129 83 -91V6';
  const lines=channel(top,gold)+group('rotate(180)',channel(top))+
   channel('M-35 -56H-80Q-101 -56 -101 -32V22')+channel('M35 54H76Q98 54 98 82V126',gold,8);
  const cap=`<rect x="-35" y="-88" width="70" height="19" rx="5" fill="${glass}" stroke="${ice}"/>`+
   path('M-31 -88L-10 -103H10L31 -88Z',ice,.7,.95,glass)+path('M-35 -79H35',gold,3,.95);
  return group('rotate(17)',lines+glow(83,5,3)+glow(-101,22,3)+glow(-83,-6,3)+glow(98,126,3)+
   path('M-32 -70H32V70H-32Z',ice,1.4,.95,glass)+
   repeat(19,i=>path(`M${i*3-27} -70v140`,i%3?ice:gold,1,i%4?.64:.32))+
   repeat(10,i=>path(`M-31 ${i*13-63}q31 10 62 0`,lit,.7,.62))+
   repeat(20,i=>ball(((i*19)%56)-28,((i*37)%120)-60,1.5,gold))+
   path('M-34 -55H-47M34 54H47',ice,13,.77)+cap+group('rotate(180)',cap)+
   path('M-26 -80v161',lit,3.1,.64)+path('M22 -68V68',ink,7,.28));
 }
 function neurons(){
  function node(t,a){
   return group(t,repeat(8,i=>group('rotate('+(i*45-9)+')',
    twig(0,0,.03,44+i%3*7,4.2,4,.46)+path('M9 -14Q22 4 48 8Q18 7 11 15Z','none',0,.66,teal)))+
    ball(0,0,46,halo)+ball(0,0,20,core)+ring(19,ice,1.4,.8)+ball(1,2,10,ink,.72)+glow(-1,0,5),a);
  }
  return node('translate(80 -95) rotate(19) scale(.55)',.6)+node('translate(-102 88) scale(.46)',.5)+node('rotate(-18)',1);
 }
 function mask(){
  const outline='M0 -109C-43 -109 -64 -28 -77 14C-94 75 -19 85 0 85S94 75 77 14C64 -28 43 -109 0 -109Z';
  const tube='M0 16V84C0 136 101 129 111 78Q116 52 114 -4';
  return group('rotate(-17)',path(outline,ice,2,.86,glass)+
   repeat(7,i=>group('scale('+(1-i*.03).toFixed(2)+')',path(outline,lit,1.5,.31)))+
   group('scale(.8)',path(outline,ice,1.2,.92,ink))+path('M-53 34Q-56 4 -14 -65',ice,4,.4)+
   path('M-68 1Q-34 -117 2 -96',lit,3,.68)+
   channel(tube,teal,26)+`<path d="${tube}" stroke="${ice}" stroke-width="24" stroke-linecap="butt" stroke-dasharray="2 4" opacity=".74"/>`+
   group('translate(0 11)',ball(0,0,34,glass)+ring(34,ice)+ring(27,gold,3)+ball(0,0,21,core)+ring(14,ice)+glow(0,0,3)));
 }
 function evidence(){
  return group('rotate(-13)',repeat(2,i=>group('scale('+(i?1:-1)+' 1)',repeat(17,j=>path(
   `M0 ${-35-j*2}Q42 ${-78-j*3} 104 ${-42-j*3}V${90-j*2}Q55 ${57-j*3} 0 ${94-j*2}Z`,ice,.8,.29,j===16?glass:ink))+
   repeat(6,j=>path(`M12 ${-52+j*15}q32 -24 74 -11`,j===2?gold:ice,1.7,.77))))+
   wire('M0 -68V62',gold)+glow(0,-68,3));
 }
 const subject={virus,lungs,microbes,pulse,filter,neurons,mask,evidence}[topic]();
 return `<svg xmlns="http://www.w3.org/2000/svg" class="illustration" data-theme="${topic}" viewBox="0 0 420 340" preserveAspectRatio="xMidYMid meet" aria-hidden="true" fill="none" stroke-linecap="round" stroke-linejoin="round">${defs}<rect width="420" height="340" fill="${url('dots')}"/>${group('translate(256 165)',group('rotate('+(variant*23)+')',plate)+subject)}</svg>`;
}

