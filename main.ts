// notes-sync relay (Deno Deploy edition)
// VLESS-over-WebSocket entry that dials an upstream HTTPS proxy via TLS + CONNECT.
const UUID = (Deno.env.get("VLESS_UUID") || "").replace(/-/g, "").toLowerCase();
const WS_PATH = Deno.env.get("WS_PATH") || "/ws";
const UR_API_KEY = Deno.env.get("UR_API_KEY") || "";

let upstream: { host: string; port: number; auth: string } | null = null;

async function refreshUpstream() {
  try {
    const res = await fetch("https://api.bringyour.com/network/proxies", {
      headers: { Authorization: `Bearer ${UR_API_KEY}` },
    });
    if (!res.ok) return;
    const data = await res.json();
    const clients = data?.proxies?.clients || data?.clients || [];
    for (const c of clients) {
      const url = c?.proxy_client?.https_proxy_url;
      if (!url) continue;
      const u = new URL(url);
      upstream = {
        host: u.hostname,
        port: Number(u.port) || 443,
        auth: u.username
          ? btoa(`${decodeURIComponent(u.username)}:${decodeURIComponent(u.password)}`)
          : "",
      };
      return;
    }
  } catch (_) { /* keep previous upstream */ }
}
await refreshUpstream();
setInterval(refreshUpstream, 5 * 60 * 1000);

function uuidMatches(buf: Uint8Array): boolean {
  if (!UUID || buf.length < 17) return false;
  let hex = "";
  for (let i = 1; i < 17; i++) hex += buf[i].toString(16).padStart(2, "0");
  return hex === UUID;
}

async function handleWs(ws: WebSocket) {
  let stage: "header" | "dialing" | "pipe" = "header";
  let buffer = new Uint8Array(0);
  const queued: Uint8Array[] = [];
  let remote: Deno.TlsConn | null = null;
  let writer: WritableStreamDefaultWriter<Uint8Array> | null = null;

  const concat = (a: Uint8Array, b: Uint8Array) => {
    const out = new Uint8Array(a.length + b.length);
    out.set(a); out.set(b, a.length);
    return out;
  };

  ws.onmessage = async (ev) => {
    const data = new Uint8Array(ev.data as ArrayBuffer);
    if (stage === "pipe") { writer?.write(data).catch(() => {}); return; }
    if (stage === "dialing") { queued.push(data); return; }

    buffer = concat(buffer, data);
    if (buffer.length < 24) return;
    if (!uuidMatches(buffer)) { ws.close(); return; }
    const addonLen = buffer[17];
    const cmdOff = 18 + addonLen;
    if (buffer.length < cmdOff + 4) return;
    const cmd = buffer[cmdOff];
    if (cmd !== 1) { ws.close(); return; }
    const port = (buffer[cmdOff + 1] << 8) | buffer[cmdOff + 2];
    const addrType = buffer[cmdOff + 3];
    let host = "";
    let headerLen = 0;
    if (addrType === 1) {
      if (buffer.length < cmdOff + 8) return;
      host = [...buffer.subarray(cmdOff + 4, cmdOff + 8)].join(".");
      headerLen = cmdOff + 8;
    } else if (addrType === 2) {
      const len = buffer[cmdOff + 4];
      if (buffer.length < cmdOff + 5 + len) return;
      host = new TextDecoder().decode(buffer.subarray(cmdOff + 5, cmdOff + 5 + len));
      headerLen = cmdOff + 5 + len;
    } else if (addrType === 3) {
      if (buffer.length < cmdOff + 20) return;
      const parts: string[] = [];
      for (let i = 0; i < 16; i += 2) {
        parts.push(((buffer[cmdOff + 4 + i] << 8) | buffer[cmdOff + 5 + i]).toString(16));
      }
      host = parts.join(":");
      headerLen = cmdOff + 20;
    } else { ws.close(); return; }

    const payload = buffer.subarray(headerLen);
    stage = "dialing";
    if (!upstream) await refreshUpstream();
    if (!upstream) { ws.close(); return; }

    try {
      remote = await Deno.connectTls({ hostname: upstream.host, port: upstream.port });
      const target = host.includes(":") ? `[${host}]:${port}` : `${host}:${port}`;
      let req = `CONNECT ${target} HTTP/1.1\r\nHost: ${target}\r\n`;
      if (upstream.auth) req += `Proxy-Authorization: Basic ${upstream.auth}\r\n`;
      req += "\r\n";
      writer = remote.writable.getWriter();
      await writer.write(new TextEncoder().encode(req));

      const reader = remote.readable.getReader();
      let resp = new Uint8Array(0);
      let rest = new Uint8Array(0);
      while (true) {
        const { value, done } = await reader.read();
        if (done) throw new Error("upstream closed");
        resp = concat(resp, value);
        const text = new TextDecoder().decode(resp);
        const idx = text.indexOf("\r\n\r\n");
        if (idx !== -1) {
          if (!/^HTTP\/1\.[01] 200/.test(text)) throw new Error("connect rejected");
          rest = resp.subarray(idx + 4);
          break;
        }
        if (resp.length > 16384) throw new Error("bad connect response");
      }

      ws.send(new Uint8Array([0, 0]));
      if (rest.length) ws.send(rest);
      stage = "pipe";
      if (payload.length) await writer.write(payload);
      for (const chunk of queued) await writer.write(chunk);
      queued.length = 0;

      (async () => {
        try {
          while (true) {
            const { value, done } = await reader.read();
            if (done) break;
            if (ws.readyState === WebSocket.OPEN) ws.send(value);
          }
        } catch (_) { /* closed */ }
        try { ws.close(); } catch (_) {}
      })();
    } catch (_) {
      try { ws.close(); } catch (_) {}
    }
  };
  ws.onclose = () => { try { remote?.close(); } catch (_) {} };
}

Deno.serve((req) => {
  const url = new URL(req.url);
  if (url.pathname === WS_PATH && req.headers.get("upgrade") === "websocket") {
    const { socket, response } = Deno.upgradeWebSocket(req);
    socket.binaryType = "arraybuffer";
    handleWs(socket);
    return response;
  }
  return new Response("notes-sync is running.", {
    headers: { "content-type": "text/plain" },
  });
});
