"use strict";

const $ = selector => document.querySelector(selector);
const fa = n => new Intl.NumberFormat("fa-IR", {maximumFractionDigits: 2}).format(n);
const levels = {abstract:"چکیده", metadata:"مشخصات", full_text:"متن کامل"};
const languages = {fa:"فارسی",en:"انگلیسی"};
const typeLabels = {article:"مقاله",book:"کتاب",paper:"مقالهٔ پژوهشی",news:"خبر"};
const label = (map, key) => Object.hasOwn(map,key) ? map[key] : key;
const modal = $("#reader");
const historyStack = [];
let state = null, pending = 0, pageCursor = null, readerStack = [], reading = 0, onlineAvailable = false, recordGapsAvailable = false;

function element(tag,text,cls) {
  const el=document.createElement(tag);
  if(text!==undefined) el.textContent=text;
  if(cls) el.className=cls;
  return el;
}
function mixed(tag,text,cls) {
  const el=element(tag,text,cls);
  el.dir="auto";
  return el;
}
function button(text,callback,cls) {
  const el=element("button",text,cls);
  el.type="button";
  el.onclick=callback;
  return el;
}
async function request(path,data) {
  const response=await fetch(path,data ? {
    method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify(data)
  }: {});
  if(!response.ok) throw new Error(String(response.status));
  return response.json();
}
function metadata(doc) {
  const line=element("div",undefined,"meta");
  const urlVal=doc.source_url||doc.url;
  line.append(mixed("bdi",urlVal?new URL(urlVal).hostname:"—"),element("span",label(languages,doc.lang)),element("span",levels[doc.content_level]||doc.content_level||"مشخصات"));
  if(doc.origin_mode==="live") line.append(element("span","آنلاین","live-badge"));
  if(doc.fetched_at) line.append(element("span","دریافت "+new Date(doc.fetched_at).toLocaleDateString("fa-IR")));
  return line;
}
async function browse() {
  try {
    const data=await request("/v1/explore");
    onlineAvailable=Boolean(data.online_available);
    recordGapsAvailable=Boolean(data.record_gaps_available);
    const consentEl=$("#consent"), gapEl=$("#queue-gap");
    consentEl.disabled=!onlineAvailable;
    consentEl.checked=false;
    gapEl.disabled=!recordGapsAvailable;
    gapEl.checked=false;
    if(!onlineAvailable) consentEl.parentElement.title="سرویس بیرونی توسط مدیر سرور فعال نشده است.";
    if(!recordGapsAvailable) gapEl.parentElement.title="ثبت موضوع در صف توسط مدیر سرور فعال نشده است.";
    $("#status").textContent=fa(data.count)+" سند محلی"+(onlineAvailable?" · آنلاین آماده":"");
    $("#status").classList.add("ready");
    for(const kind of data.kinds) $("#kind").add(new Option(label(typeLabels,kind),kind));
    if(data.examples.length) $("#examples").append(element("span","برای نمونه"));
    for(const title of data.examples) $("#examples").append(button(title,()=>start(title)));
    $(".browse").hidden=!data.topics.length;
    for(const {topic,total} of data.topics){
      const choice=button("",()=>start("",topic),"topic");
      choice.append(mixed("strong",topic),element("small",fa(total)+" سند"));
      $("#topics").append(choice);
    }
  } catch {
    $("#status").textContent="آرشیو در دسترس نیست";
  }
}
function start(query,topic=null) {
  if(modal.open) modal.close();
  navigate({query,topic,language:$("#lang").value,kind:$("#kind").value,offline:$("#offline").checked,mode:$("#mode").value,consent:$("#consent").checked,queueGap:$("#queue-gap").checked,cursor:null});
}
function card(doc) {
  const hit=element("div",undefined,"hit");
  if(doc.origin_mode==="live" || !doc.id){
    const link=element("a",doc.title,"title");
    link.href=doc.url||doc.source_url;
    link.target="_blank";
    link.rel="noreferrer";
    link.dir="auto";
    hit.append(metadata(doc),link);
  } else {
    const title=button(doc.title,()=>read(doc.id),"title");
    title.dir="auto";
    hit.append(metadata(doc),title);
  }
  if(doc.snippet) hit.append(mixed("p",doc.snippet));
  return hit;
}
function renderResult(data,op) {
  if(op!==pending) return;
  const report=$("#report"),list=$("#list"),pages=$(".pager");
  list.replaceChildren();
  pages.replaceChildren();
  pageCursor=data.next_cursor;
  report.replaceChildren(element("span",state.topic?"موضوع ":"نتایج برای "),mixed("bdi",state.topic||state.query),element("span"," · "+fa(data.timing_ms.total)+" میلی‌ثانیه"));
  if(data.phase==="local" && state.mode==="auto" && state.consent && onlineAvailable){
    const st=element("span"," · بررسی تکمیل آنلاین…");
    st.id="stream-pending";
    report.append(st);
  }
  if(data.gap_queued){
    report.append(element("p","این موضوع با مجوز شما برای تکمیل بعدی آرشیو در صف ثبت شد."));
  }
  if(data.degraded && data.degraded.length){
    const notes={"online-disabled":"سرویس بیرونی توسط مدیر سرور غیرفعال است.","consent-required":"برای جست‌وجوی بیرونی، تیک رضایت لازم است.","no-providers-configured":"ارائه‌دهندهٔ آنلاینی پیکربندی نشده است."};
    const msg=data.degraded.map(d=>notes[d]||d).join(" · ");
    report.append(element("p","وضعیت مکمل: "+msg));
  }
  if(data.retrievers && data.retrievers.includes("fts5-partial")){
    report.append(element("p","نتیجه‌ای با همهٔ واژه‌ها پیدا نشد. این نتایج با بخشی از پرسش شما مرتبط‌اند."));
    report.append(button("فقط با همهٔ واژه‌ها",()=>navigate({...state,strict:true,cursor:null}),"tag"));
  }
  const shownUrls=new Set(data.items.map(d=>d.source_url||d.url).filter(Boolean));
  const extraLive=(data.live_items||[]).filter(d=>{const u=d.url||d.source_url;return u && !shownUrls.has(u)});
  if(!data.items.length && !extraLive.length){
    if(state.strict) pages.append(button("نمایش نتایج نزدیک",()=>navigate({...state,strict:false,cursor:null})));
    list.append(element("h2","نتیجه‌ای پیدا نشد."),element("p","عبارت کوتاه‌تری وارد کن یا فیلترها را بردار."));
    if(state.language||state.kind||state.offline) pages.append(button("برداشتن فیلترها",()=>navigate({...state,language:"",kind:"",offline:false,cursor:null})));
  }
  for(const doc of data.items) list.append(card(doc));
  if(extraLive.length){
    const box=element("section",undefined,"live-supplement");
    box.id="live-supplement";
    box.append(element("h2","نتایج مکمل آنلاین"));
    box.append(element("small","این نتایج موقت هستند و ترتیب یا صفحه‌بندی محلی را تغییر نمی‌دهند."));
    for(const doc of extraLive) box.append(card(doc));
    list.append(box);
  }
  if(pageCursor) pages.append(button("صفحهٔ بعد ←",()=>navigate({...state,cursor:pageCursor})));
  if(data.truncated) pages.append(element("small","۱۰۰ نتیجهٔ اول نمایش داده شد. جست‌وجو را دقیق‌تر کن."));
  const suggestions=$("#suggestions");
  suggestions.replaceChildren();
  const rel=data.related||[];
  $("aside").hidden=!rel.length;
  for(const s of rel){
    const b=button("",()=>start("",s.label));
    b.append(mixed("bdi",s.label),element("small",fa(s.evidence_ids.length)+" سند"));
    b.title="تعداد نتایج این صفحه با برچسب مشترک";
    suggestions.append(b);
  }
}
async function streamOrchestrate(body,op) {
  const response=await fetch("/v1/search/stream",{
    method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify(body)
  });
  if(!response.ok) throw new Error(String(response.status));
  const reader=response.body.getReader();
  const decoder=new TextDecoder();
  let buf="";
  try {
    while(true){
      const {value,done}=await reader.read();
      if(done) break;
      buf+=decoder.decode(value,{stream:true});
      const parts=buf.split("\n\n");
      buf=parts.pop()||"";
      for(const block of parts){
        if(op!==pending) return;
        const lines=block.split("\n");
        let ev="message",payload="";
        for(const ln of lines){
          if(ln.startsWith("event:")) ev=ln.slice(6).trim();
          else if(ln.startsWith("data:")) payload+=ln.slice(5).trim();
        }
        if(!payload) continue;
        if(ev==="error") throw new Error("stream-error");
        renderResult(JSON.parse(payload),op);
      }
    }
  } finally {
    if(op===pending){
      const st=$("#stream-pending");
      if(st) st.remove();
    }
  }
}
async function navigate(next,save=true) {
  if(state && save) historyStack.push(state);
  state={mode:"local",consent:false,queueGap:false,...next};
  const op=++pending;
  const body={
    query:state.query, mode:state.mode, consent:Boolean(state.consent), queue_gap:Boolean(state.queueGap),
    allow_partial:!state.strict, languages:state.language?[state.language]:[],
    filters:{topic:state.topic,type:state.kind||null,available_offline:state.offline},
    cursor:state.cursor
  };
  $("#lang").value=state.language;
  $("#kind").value=state.kind;
  $("#offline").checked=state.offline;
  $("#mode").value=state.mode;
  $("#consent").checked=Boolean(state.consent);
  $("#queue-gap").checked=Boolean(state.queueGap);
  $("#q").value=state.query;
  $("#q").placeholder=state.topic?"جست‌وجوی جدید…":"نام، موضوع یا عنوان مقاله…";
  document.body.classList.add("searching");
  $("#results").hidden=false;
  $("aside").hidden=true;
  const report=$("#report"),list=$("#list"),pages=$(".pager");
  list.replaceChildren();
  pages.replaceChildren();
  report.textContent="در حال جست‌وجو…";
  window.scrollTo(0,0);
  try {
    if(state.mode!=="local" && !state.cursor){
      await streamOrchestrate(body,op);
    } else {
      const data=await request("/v1/search/orchestrate",body);
      renderResult(data,op);
    }
  } catch(error) {
    if(op!==pending) return;
    report.textContent=({"422":"عبارت یا فیلتر نامعتبر است. گیومه‌ها و تعداد واژه‌ها را بررسی کن.","409":"نمایه تغییر کرده. از صفحهٔ اول شروع کن."})[error.message] || "جست‌وجوی محلی در دسترس نیست.";
    if(error.message!=="422") pages.append(button("تلاش دوباره",()=>navigate({...state,cursor:null},false)));
  }
}

function openPanel() {
  const content=$("#article");
  content.replaceChildren();
  $("#previous").hidden=readerStack.length<2;
  if(!modal.open) modal.showModal();
  modal.scrollTop=0;
  return content;
}
function heading(text) {
  const h=mixed("h2",text);
  h.id="heading";
  return h;
}
async function read(id,remember=true) {
  if(!modal.open) readerStack=[];
  if(remember) readerStack.push(id);
  const op=++reading;
  const panel=openPanel();
  panel.append(heading("در حال خواندن…"));
  try {
    const doc=await request("/v1/documents/"+id);
    if(op!==reading) return;
    panel.replaceChildren(heading(doc.title),metadata(doc));
    if(!doc.fetched_at) panel.append(element("small","تاریخ دریافت ثبت نشده است."));
    if(doc.type==="book" && doc.aliases.length) panel.append(mixed("p",doc.aliases.join(" · ")));
    panel.append(mixed("p",doc.text||"فقط مشخصات این سند ذخیره شده است."));
    for(const tag of doc.topics) panel.append(button(tag,()=>start("",tag),"tag"));
    panel.append(mixed("small",doc.license));
    if(doc.license.includes("CC BY-SA 4.0")){
      const license=element("a","مجوز CC BY-SA 4.0");
      license.href="https://creativecommons.org/licenses/by-sa/4.0/";
      license.target="_blank";license.rel="noreferrer";
      panel.append(license);
    }
    const source=element("a","مشاهدهٔ منبع اصلی در اینترنت ↗","source");
    source.target="_blank";source.rel="noreferrer";source.href=doc.source_url;
    panel.append(source);
    panel.append(element("small","دسترسی به صفحهٔ اصلی بررسی نشده است. اگر پیوند باز نشد، نسخهٔ محلی اینجا در دسترس می‌ماند."));
  } catch {
    if(op===reading) panel.replaceChildren(heading("این سند دیگر در دسترس نیست."));
    return;
  }
  try {
    const group=await request("/v1/documents/"+id+"/related");
    if(op!==reading || !group.items.length) return;
    panel.append(element("h3","مطالب هم‌موضوع"));
    for(const doc of group.items) {
      const row=button("",()=>read(doc.id),"similar");
      row.append(mixed("bdi",doc.title),mixed("small",doc.shared_topics.join("، ")));
      panel.append(row);
    }
  } catch {
    if(op===reading) panel.append(element("small","پیشنهادها فعلاً در دسترس نیستند."));
  }
}
$("#search").onsubmit=e=>{e.preventDefault();const query=$("#q").value.trim();if(query)start(query)};
for(const filter of ["#mode","#lang","#kind","#offline","#consent","#queue-gap"]) $(filter).onchange=()=>{if(state)start(state.query,state.topic)};
$("#back").onclick=()=>{
  if(historyStack.length) return navigate(historyStack.pop(),false);
  ++pending;state=null;
  document.body.classList.remove("searching");
  $("#results").hidden=true;
  $("#q").value="";$("#q").placeholder="نام، موضوع یا عنوان مقاله…";
  $("#mode").value="local";$("#lang").value="";$("#kind").value="";$("#offline").checked=false;$("#consent").checked=false;$("#queue-gap").checked=false;
  $("#q").focus();
};
$("#previous").onclick=()=>{readerStack.pop();read(readerStack.at(-1),false)};
$("#close").onclick=()=>modal.close();
modal.onclose=()=>{++reading;readerStack=[]};
$("#help").onclick=()=>{
  const panel=openPanel();
  panel.append(heading("راهنمای جست‌وجو"));
  for(const text of [
    "حالت پیش‌فرض «فقط محلی» است و هیچ عبارتی را از سرور خارج نمی‌کند. برای حالت‌های خودکار، آنلاین و ترکیبی هم فعال‌سازی مدیر سرور و هم تیک رضایت همین جست‌وجو لازم است.",
    "ثبت موضوع‌های ناکافی برای تکمیل بعدی آرشیو (expand) مجوز جداگانه دارد و تنها با فعال‌سازی مدیر سرور و انتخاب تیک «ثبت موضوع برای تکمیل بعدی» در حالت غیرمحلی انجام می‌شود.",
    "فیلتر «متن ذخیره‌شده» فقط سندهایی را برمی‌گرداند که متنشان واقعاً در آرشیو محلی ذخیره شده است. نتایج صرفاً آنلاین برچسب «آنلاین» دارند و در صورت داشتن مجوز ذخیره هرگز متن کامل قبلی آرشیو را بازنویسی نمی‌کنند.",
    "آخر پرسش علامت سؤال بگذار. اگر همهٔ واژه‌ها با هم پیدا نشدند، نتایج نزدیک را با برچسب جدا می‌بینی.",
    "برای عبارت دقیق از گیومه استفاده کن، مثلاً «مریم میرزاخانی». نام‌های معادل ثبت‌شده می‌توانند نتیجه را به زبان دیگری هم پیدا کنند.",
    "برای دیدن چکیده یا متن موجود، عنوان هر نتیجه را انتخاب کن. سندهای هم‌موضوع برچسب مشترک دارند. این برچسب به‌تنهایی دلیل همکاری دو نفر نیست.",
    "پرسش حداکثر ۱۶ واژهٔ مؤثر دارد. با فیلتر زبان و نوع سند، نتایج را محدود کن.",
  ]) panel.append(element("p",text));
};
browse();
