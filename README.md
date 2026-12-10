# skylerkaufman.com

Apex hub that routes to project subdomains:

- [skyler-volleyball.skylerkaufman.com](https://skyler-volleyball.skylerkaufman.com/) — achievements & results
- [health.skylerkaufman.com](https://health.skylerkaufman.com/)
- [travel.skylerkaufman.com](https://travel.skylerkaufman.com/)
- [books.skylerkaufman.com](https://books.skylerkaufman.com/)
- [career.skylerkaufman.com](https://career.skylerkaufman.com/)

Analytics tools at `volleyball.skylerkaufman.com` remain deployed and reachable by direct URL / legacy redirects, but stay intentionally unlisted from the landing page.

Deployed as Vercel project **skylerkaufman-hub** (`www` + apex → www).

Legacy volleyball paths (`/volley-chat/`, `/fivb-explorer/`, `/math-meteor/`, `/api/*`, etc.) permanently redirect to the volleyball subdomain via `vercel.json`.

Volleyball app source lives in [`skykauf/volleyball`](https://github.com/skykauf/volleyball).
