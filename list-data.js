export function validateLists(data) {
  if (!Array.isArray(data)) throw new Error('The list file must contain an array.');
  return data.map((item, index) => {
    if (!item || typeof item.title !== 'string' || !item.title.trim()) throw new Error(`List ${index + 1} needs a title.`);
    const url = new URL(item.url);
    if (url.protocol !== 'https:' || url.username || url.password || !/^(www\.)?(amazon\.com|amzn\.to|a\.co|joylink\.io)$/.test(url.hostname)) throw new Error(`List ${index + 1} needs an HTTPS Amazon or supported share link.`);
    const image = typeof item.image === 'string' ? item.image.trim() : '';
    if (image && !(image.startsWith('/') && !image.startsWith('//')) && new URL(image).protocol !== 'https:') throw new Error(`List ${index + 1} needs an HTTPS or local image path.`);
    return { title: item.title.trim(), url: url.href, image };
  });
}
