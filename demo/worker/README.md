# Redirect worker

connect-bidi-web.kmcd.dev used to serve the demo site and the Eliza service from this Worker. The repository is archived, so the Worker now answers every request, on any path, with a permanent redirect to [sudorandom/connect-wt](https://github.com/sudorandom/connect-wt).

```sh
npm install
npm run dev      # local: http://localhost:8787
npm run deploy   # deploy to your Cloudflare account
```

Production deploys come from Workers Builds in the Cloudflare dashboard, which watches `main` with `demo/worker` as the root directory, `npm run build` as the build command, and `npx wrangler deploy` as the deploy command. Nothing in `.github/workflows/` touches Cloudflare.
