"use strict";

const $ = selector => document.querySelector(selector);
const fa = n => new Intl.NumberFormat("fa-IR", {maximumFractionDigits: 2}).format(n);
const levels = {abstract:"چکیده", metadata:"مشخصات", full_text:"متن کامل"};
const languages = {fa:"فارسی",en:"انگلیسی"};
const typeLabels = {article:"مقاله",book:"کتاب",paper:"مقالهٔ پژوهشی",news:"خبر"};
const label = (map, key) => Object.hasOwn(map,key) ? map[key] : key;
const modal = $("#reader");
const historyStack = [];
let state = null, pending = 0, pageCursor = null, readerStack = [], reading = 0;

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
  line.append(mixed("bdi",new URL(doc.source_url).hostname),element("span",label(languages,doc.lang)),element("span",levels[doc.content_level]));
  if(doc.fetched_at) line.append(element("span","دریافت "+new Date(doc.fetched_at).toLocaleDateString("fa-IR")));
  return line;
}
async function browse() {
  try {
    const data=await request("/v1/explore");
    $("#status").textContent=fa(data.count)+" سند محلی";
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
  navigate({query,topic,language:$("#lang").value,kind:$("#kind").value,offline:$("#offline").checked,cursor:null});
}
function card(doc) {
  const hit=element("div",undefined,"hit");
  const title=button(doc.title,()=>read(doc.id),"title");
  title.dir="auto";
  hit.append(metadata(doc),title);
  if(doc.snippet) hit.append(mixed("p",doc.snippet));
  return hit;
}
async function navigate(next,save=true) {
  if(state && save) historyStack.push(state);
  state=next;
  const op=++pending;
  const body={
    query:state.query, allow_partial:!state.strict, languages:state.language?[state.language]:[],
    filters:{topic:state.topic,type:state.kind||null,available_offline:state.offline},
    cursor:state.cursor
  };
  $("#lang").value=state.language;
  $("#kind").value=state.kind;
  $("#offline").checked=state.offline;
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
    const data=await request("/v1/search",body);
    if(op!==pending) return;
    pageCursor=data.next_cursor;
    report.replaceChildren(element("span",state.topic?"موضوع ":"نتایج برای "),mixed("bdi",state.topic||state.query),element("span"," · "+fa(data.timing_ms.total)+" میلی‌ثانیه"));
    if(data.retrievers.includes("fts5-partial")){
      report.append(element("p","نتیجه‌ای با همهٔ واژه‌ها پیدا نشد. این نتایج با بخشی از پرسش شما مرتبط‌اند."));
      report.append(button("فقط با همهٔ واژه‌ها",()=>navigate({...state,strict:true,cursor:null}),"tag"));
    }
    if(!data.items.length){
      if(state.strict) pages.append(button("نمایش نتایج نزدیک",()=>navigate({...state,strict:false,cursor:null})));
      list.append(element("h2","در آرشیو محلی نتیجه‌ای پیدا نشد."),element("p","عبارت کوتاه‌تری وارد کن یا فیلترها را بردار."));
      if(state.language||state.kind||state.offline) pages.append(button("برداشتن فیلترها",()=>navigate({...state,language:"",kind:"",offline:false,cursor:null})));
    }
    for(const doc of data.items) list.append(card(doc));
    if(pageCursor) pages.append(button("صفحهٔ بعد ←",()=>navigate({...state,cursor:pageCursor})));
    if(data.truncated) pages.append(element("small","۱۰۰ نتیجهٔ اول نمایش داده شد. جست‌وجو را دقیق‌تر کن."));
    const suggestions=$("#suggestions");
    suggestions.replaceChildren();
    $("aside").hidden=!data.related.length;
    for(const s of data.related){
      const b=button("",()=>start("",s.label));
      b.append(mixed("bdi",s.label),element("small",fa(s.evidence_ids.length)+" سند"));
      b.title="تعداد نتایج این صفحه با برچسب مشترک";
      suggestions.append(b);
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
for(const filter of ["#lang","#kind","#offline"]) $(filter).onchange=()=>start(state.query,state.topic);
$("#back").onclick=()=>{
  if(historyStack.length) return navigate(historyStack.pop(),false);
  ++pending;state=null;
  document.body.classList.remove("searching");
  $("#results").hidden=true;
  $("#q").value="";$("#q").placeholder="نام، موضوع یا عنوان مقاله…";
  $("#lang").value="";$("#kind").value="";$("#offline").checked=false;
  $("#q").focus();
};
$("#previous").onclick=()=>{readerStack.pop();read(readerStack.at(-1),false)};
$("#close").onclick=()=>modal.close();
modal.onclose=()=>{++reading;readerStack=[]};
$("#help").onclick=()=>{
  const panel=openPanel();
  panel.append(heading("راهنمای جست‌وجو"));
  for(const text of [
    "جست‌وجو فقط بین سندهای ذخیره‌شده انجام می‌شود. در زمان قطع اینترنت باید به میزبان آرشیو دسترسی داشته باشی.",
    "آخر پرسش علامت سؤال بگذار. اگر همهٔ واژه‌ها با هم پیدا نشدند، نتایج نزدیک را با برچسب جدا می‌بینی.",
    "برای عبارت دقیق از گیومه استفاده کن، مثلاً «مریم میرزاخانی». نام‌های معادل ثبت‌شده می‌توانند نتیجه را به زبان دیگری هم پیدا کنند.",
    "برای دیدن چکیده یا متن موجود، عنوان هر نتیجه را انتخاب کن. سندهای هم‌موضوع برچسب مشترک دارند. این برچسب به‌تنهایی دلیل همکاری دو نفر نیست.",
    "پرسش حداکثر ۱۶ واژهٔ مؤثر دارد. با فیلتر زبان و نوع سند، نتایج را محدود کن.",
  ]) panel.append(element("p",text));
};
browse();
