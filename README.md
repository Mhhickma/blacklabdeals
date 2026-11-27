# Black Lab Deals

A responsive, buildless Amazon-list directory. Production: https://blacklabdeals.com

## Manage lists
Open https://blacklabdeals.com/manage-lists.html. Add/edit titles, links and optional cover images; use Move up/Move down or Remove. Download lists.json, upload it to the repository root on GitHub, and commit to main. GitHub permissions protect publication; the editor itself only produces a file. Vercel Git deployment is enabled for future commits.

Alternatively edit lists.json directly. Array order is display order. Keep Amazon affiliate/share URLs intact. The supplied Joylink resolves to the BF Deals Below $26 list; its title was read from the Amazon page. No product data is stored.

## Images
Amazon's documented Creators API exposes product catalog operations and product images, not a supported list-cover endpoint: https://affiliate-program.amazon.com/creatorsapi/docs/
The supplied list exposes an og:image preview, but visual inspection confirmed it is the creator profile photo, not a list cover. The actual custom list cover was subsequently found in the storefront list tile markup and is now used as a remote image. It does not automatically sync if you replace the cover on Amazon. Amazon metadata is not a guaranteed list cover API or an ongoing sync; images may change or be blocked. Upload an owned image to the repository and enter /filename.jpg for a stable cover; a blank or failed image uses list-cover.svg. No scraping service or Amazon credentials are required.

## Behavior and hosting
Nine lists render at a time. IntersectionObserver appends more near the end; Load more is also available. Stops after all real lists; never repeats or invents content. One supplied list currently exists. External links preserve supplied URLs, open a new tab, and use sponsored/noopener/noreferrer. Failed loads expose retry; empty collections have an empty state.

Vercel project: dealdrop (prj_AlAaCERAqbh8eJvWOFKDnbQd65s7), team mhhickmas-projects. blacklabdeals.com is a verified production domain. Legacy browsing routes redirect to sections of the single page. Existing static deployment approach is preserved.

## Local checks
Run `node --test tests/*.test.mjs`. Preview with `python -m http.server 4173`.
