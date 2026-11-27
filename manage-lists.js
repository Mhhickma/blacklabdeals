import { validateLists } from './list-data.js';
const rows = document.querySelector('#rows'), message = document.querySelector('#message');
let items = [], dirty = false, ready = false;
function render(focusIndex) {
  rows.replaceChildren();
  items.forEach((item, i) => {
    const row = document.createElement('article');
    const heading = document.createElement('h2'); heading.textContent = `List ${i + 1}`; row.append(heading);
    for (const [key, title] of [['title','List title'],['url','Amazon list or share URL'],['image','Cover image URL or path (optional)']]) {
      const label = document.createElement('label'); label.textContent = title;
      const input = document.createElement('input'); input.value = item[key] || ''; input.required = key !== 'image'; input.type = key === 'url' ? 'url' : 'text';
      input.addEventListener('input', () => { item[key] = input.value; dirty = true; }); label.append(input); row.append(label);
    }
    const actions = document.createElement('div'); actions.className = 'actions';
    for (const [label, action, disabled] of [
      ['Move up', () => { [items[i-1],items[i]] = [items[i],items[i-1]]; render(i-1); }, i === 0],
      ['Move down', () => { [items[i+1],items[i]] = [items[i],items[i+1]]; render(i+1); }, i === items.length-1],
      ['Remove', () => { items.splice(i,1); render(Math.min(i,items.length-1)); }, false]
    ]) { const button = document.createElement('button'); button.type = 'button'; button.className = 'button secondary'; button.textContent = label; button.disabled = disabled; button.setAttribute('aria-label', `${label}: ${item.title || `list ${i+1}`}`); button.onclick = () => { dirty = true; action(); }; actions.append(button); }
    row.append(actions); rows.append(row);
  });
  if (focusIndex >= 0) rows.children[focusIndex]?.querySelector('input')?.focus();
}
try { const response = await fetch('/lists.json', {cache:'no-store'}); if (!response.ok) throw new Error(); items = validateLists(await response.json()); ready = true; render(); message.textContent = 'Ready to edit. Downloading does not publish changes.'; }
catch { message.textContent = 'Could not load existing lists. Reload this page before editing.'; }
document.querySelector('#add').onclick = () => { if (!ready) return; items.push({title:'',url:'',image:''}); dirty = true; render(items.length-1); };
document.querySelector('#editor').onsubmit = event => {
  event.preventDefault(); if (!ready) return;
  try {
    const data = validateLists(items), url = URL.createObjectURL(new Blob([JSON.stringify(data,null,2)+'\n'], {type:'application/json'}));
    const link = document.createElement('a'); link.href = url; link.download = 'lists.json'; link.click(); setTimeout(() => URL.revokeObjectURL(url),1000); dirty = false;
    message.textContent = 'Downloaded. Upload lists.json to GitHub and commit to main to publish.';
  } catch(error) { message.textContent = error.message; }
};
window.addEventListener('beforeunload', event => { if (dirty) { event.preventDefault(); event.returnValue = ''; } });
