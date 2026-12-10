# skylerkaufman.com

Apex hub that routes to project subdomains:

- [health.skylerkaufman.com](https://health.skylerkaufman.com/)
- [travel.skylerkaufman.com](https://travel.skylerkaufman.com/)
- [books.skylerkaufman.com](https://books.skylerkaufman.com/)

`volleyball.skylerkaufman.com` remains deployed and reachable by direct URL / legacy redirects, but is intentionally unlisted from the landing page for now.

`career.skylerkaufman.com` (repo `skykauf/skyler-career`) is built but not linked until Vercel deploy + domain are live.

Deployed as Vercel project **skylerkaufman-hub** (`www` + apex → www).

Legacy volleyball paths (`/volley-chat/`, `/fivb-explorer/`, `/math-meteor/`, `/api/*`, etc.) permanently redirect to the volleyball subdomain via `vercel.json`.

Volleyball app source lives in [`skykauf/volleyball`](https://github.com/skykauf/volleyball).
