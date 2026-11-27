import {test} from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';
import {validateLists} from '../list-data.js';
const real = JSON.parse(fs.readFileSync('lists.json','utf8').replace(/^\uFEFF/,''));
test('real list and affiliate link preserved',()=>{assert.equal(validateLists(real)[0].url,'https://joylink.io/amazon/OxJsiWC');});
test('reject unsafe links and accept optional local covers',()=>{for(const url of ['javascript:alert(1)','https://amazon.com.evil.test/list','http://amazon.com/list']) assert.throws(()=>validateLists([{title:'x',url}])); assert.equal(validateLists([{title:'x',url:real[0].url,image:'/cover.jpg'}])[0].image,'/cover.jpg');});
class Element { constructor(){this.children=[];this.listeners={};this.hidden=false;} append(...nodes){this.children.push(...nodes);} replaceChildren(){this.children=[];} addEventListener(name,fn){this.listeners[name]=fn;} setAttribute(){} }
async function run(data, fail=false) {
 const nodes = Object.fromEntries(['#list-grid','#status','#more','#count','#sentinel'].map(k=>[k,new Element()]));
 let callback; const context={validateLists,document:{querySelector:k=>nodes[k],createElement:()=>new Element()},window:{IntersectionObserver:true},IntersectionObserver:class{constructor(cb){callback=cb;}observe(){}disconnect(){}},fetch:async()=>({ok:!fail,json:async()=>data})};
 vm.runInNewContext(fs.readFileSync('lists.js','utf8').replace(/^\uFEFF/,'').replace(/^import[^\n]*\n/,''),context); await new Promise(resolve=>setImmediate(resolve));
 return {nodes,scroll:()=>callback([{isIntersecting:true}])};
}
test('infinite scrolling adds all lists once and stops',async()=>{const {nodes,scroll}=await run(Array.from({length:23},(_,i)=>({...real[0],title:`Fixture ${i}`}))); assert.equal(nodes['#list-grid'].children.length,9); scroll(); assert.equal(nodes['#list-grid'].children.length,18); scroll(); scroll(); assert.equal(nodes['#list-grid'].children.length,23); assert.equal(nodes['#more'].hidden,true);});
test('empty, failed load, image fallback and safe title rendering',async()=>{const empty=await run([]);assert.match(empty.nodes['#status'].textContent,/on the way/);const failed=await run([],true); assert.equal(failed.nodes['#more'].textContent,'Try again');const {nodes}=await run([{...real[0],title:'<script>bad</script>'}]);const card=nodes['#list-grid'].children[0];assert.equal(card.children[0].href,real[0].url);assert.equal(card.children[0].target,'_blank');assert.equal(card.children[0].rel,'sponsored noopener noreferrer');card.children[0].children[0].listeners.error();assert.equal(card.children[0].children[0].src,'/list-cover.svg');assert.equal(card.children[1].children[1].textContent,'<script>bad</script>');assert.equal(card.children[1].children[2].rel,'sponsored noopener noreferrer');});
