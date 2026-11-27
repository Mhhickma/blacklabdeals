import { validateLists } from './list-data.js';
const grid = document.querySelector('#list-grid'), status = document.querySelector('#status'), more = document.querySelector('#more');
let lists = [], shown = 0, observer;
function append() {
  const next = lists.slice(shown, shown + 9);
  for (const list of next) {
    const card = document.createElement('article'); card.className = 'card';
    const img = document.createElement('img'); img.src = list.image || '/list-cover.svg'; img.alt = ''; img.loading = 'lazy'; img.width = 640; img.height = 480;
    img.addEventListener('error', () => { img.src = '/list-cover.svg'; }, { once: true });
    const body = document.createElement('div'); body.className = 'card-body';
    const label = document.createElement('p'); label.className = 'eyebrow'; label.textContent = 'THE AMAZON COLLECTION';
    const title = document.createElement('h3'); title.textContent = list.title;
    const link = document.createElement('a'); link.href = list.url; link.textContent = 'Open list on Amazon'; link.target = '_blank'; link.rel = 'sponsored noopener noreferrer'; link.setAttribute('aria-label', `Open ${list.title} on Amazon (new tab)`);
    const imageLink = document.createElement('a'); imageLink.className = 'card-image-link'; imageLink.href = list.url; imageLink.target = '_blank'; imageLink.rel = 'sponsored noopener noreferrer'; imageLink.setAttribute('aria-label', `Open ${list.title} on Amazon (new tab)`); imageLink.append(img);
    body.append(label, title, link); card.append(imageLink, body); grid.append(card);
  }
  shown += next.length; more.hidden = shown >= lists.length;
  status.textContent = lists.length === 0 ? 'New collections are on the way. Check back soon.' : shown === lists.length ? 'You’re all caught up. More good finds to come.' : `Showing ${shown} of ${lists.length} lists`;
  if (more.hidden) observer?.disconnect();
}
async function load() {
  status.textContent = 'Loading our lists…'; more.hidden = true;
  try {
    const response = await fetch('/lists.json', { cache: 'no-store' });
    if (!response.ok) throw new Error('Could not load lists');
    lists = validateLists(await response.json());
    document.querySelector('#count').textContent = `${lists.length} ${lists.length === 1 ? 'list' : 'lists'}`;
    grid.replaceChildren(); shown = 0; append();
    if ('IntersectionObserver' in window && shown < lists.length) {
      observer = new IntersectionObserver(entries => { if (entries.some(entry => entry.isIntersecting)) append(); }, { rootMargin: '300px' });
      observer.observe(document.querySelector('#sentinel'));
    }
  } catch { status.textContent = 'We couldn’t load the lists. Please try again.'; more.textContent = 'Try again'; more.hidden = false; }
}
more.addEventListener('click', () => { if (more.textContent === 'Try again') { more.textContent = 'Load more lists'; load(); } else append(); });
load();
