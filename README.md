# PhoneBridge High-Speed Relay Server (Render + STUN/TURN)

## Deploy on Render from GitHub
1. Push this repository to GitHub (via AI Studio **Settings -> Push to GitHub**, or upload the `server/` folder to your own GitHub repo).
2. Open [Render Dashboard](https://dashboard.render.com) -> **New +** -> **Web Service**.
3. Select your GitHub repository and configure:
   - **Root Directory**: `server`
   - **Runtime**: `Node`
   - **Build Command**: `npm install`
   - **Start Command**: `npm start`
   - **Instance Type**: `Free`
4. Optional Environment Variables (for your STUN / TURN servers):
   - `STUN_URL`: `stun:your-stun-server:3478` (default `stun:stun.l.google.com:19302`)
   - `TURN_URL`: `turn:your-turn-server:3478`
   - `TURN_USERNAME`: your TURN username
   - `TURN_CREDENTIAL`: your TURN password
5. After deploy finishes, copy your Render URL and change `https://` to `wss://` (e.g. `wss://phonebridge-relay.onrender.com`).
6. Open **PhoneBridge -> Permissions Setup -> Fast Server & STUN/TURN** on both Phone A and Phone B, paste the `wss://...` URL, and tap **Connect Server**.
